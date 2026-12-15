/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import static org.opensearch.timeseries.util.PluginIndexSearchCheck.refusedPart;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.lucene.search.join.ScoreMode;
import org.opensearch.common.geo.ShapeRelation;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.ParseField;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.AbstractQueryBuilder;
import org.opensearch.index.query.GeoShapeQueryBuilder;
import org.opensearch.index.query.InnerHitBuilder;
import org.opensearch.index.query.MoreLikeThisQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.indices.TermsLookup;
import org.opensearch.script.Script;
import org.opensearch.search.SearchExtBuilder;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.PipelineAggregatorBuilders;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.builder.PointInTimeBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.slice.SliceBuilder;
import org.opensearch.search.sort.NestedSortBuilder;
import org.opensearch.search.sort.ScriptSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.search.suggest.SuggestBuilder;
import org.opensearch.search.suggest.SuggestBuilders;
import org.opensearch.test.OpenSearchTestCase;

public class PluginIndexSearchCheckTests extends OpenSearchTestCase {

    private static final NamedXContentRegistry REGISTRY = new NamedXContentRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedXContents()
    );
    private static final String LOOKUP = "terms query with a lookup";

    private static SearchSourceBuilder parse(String json) throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(REGISTRY, null, json)) {
            return SearchSourceBuilder.fromXContent(parser);
        }
    }

    /** One refused source and the part that the check names for it. */
    private record Refusal(String what, String expected, SearchSourceBuilder source) {
    }

    private static void assertRefusals(List<Refusal> refusals, int written) {
        assertEquals("every written case is in the list", written, refusals.size());
        assertEquals("case names are unique", written, refusals.stream().map(Refusal::what).distinct().count());
        for (Refusal refusal : refusals) {
            assertEquals(refusal.what(), refusal.expected(), refusedPart(refusal.source()).orElse("accepted"));
        }
    }

    private static SearchSourceBuilder query(QueryBuilder query) {
        return new SearchSourceBuilder().query(query);
    }

    private static QueryBuilder lookup(String field) {
        return QueryBuilders.termsLookupQuery(field, new TermsLookup("other", "1", "ids"));
    }

    private static Script script() {
        return new Script("1");
    }

    /** The detector and forecaster list pages of OpenSearch Dashboards send this shape. */
    public void testTheDashboardsConfigListSearchIsAccepted() throws IOException {
        SearchSourceBuilder source = parse(
            "{\"from\":0,\"size\":1000,\"query\":{\"bool\":{\"must\":[{\"query_string\":{\"default_field\":\"name\",\"query\":\"*a*\"}}],"
                + "\"filter\":[{\"terms\":{\"indices\":[\"logs\"]}},{\"exists\":{\"field\":\"name\"}}]}},"
                + "\"sort\":[{\"name.keyword\":{\"order\":\"asc\"}}],\"_source\":{\"excludes\":[\"ui_metadata\"]}}"
        ).seqNoAndPrimaryTerm(true).version(true);
        assertTrue(refusedPart(source).isEmpty());
    }

    /** The result charts and the daily insights page send aggregations, nested parts, collapse and top hits. */
    public void testTheDashboardsResultSearchesAreAccepted() throws IOException {
        SearchSourceBuilder charts = parse(
            "{\"size\":0,\"query\":{\"bool\":{\"filter\":[{\"range\":{\"execution_end_time\":{\"gte\":1,\"lte\":2}}},"
                + "{\"term\":{\"detector_id\":\"d\"}},{\"nested\":{\"path\":\"entity\",\"query\":{\"match_phrase\":{\"entity.value\":\"x\"}}}}]}},"
                + "\"aggs\":{\"by_entity\":{\"nested\":{\"path\":\"entity\"},\"aggs\":{\"values\":{\"terms\":{\"field\":\"entity.value\"},"
                + "\"aggs\":{\"back\":{\"reverse_nested\":{},\"aggs\":{\"max_grade\":{\"max\":{\"field\":\"anomaly_grade\"}},"
                + "\"total\":{\"sum\":{\"field\":\"anomaly_grade\"}},\"count\":{\"value_count\":{\"field\":\"anomaly_grade\"}},"
                + "\"latest\":{\"top_hits\":{\"size\":1,\"sort\":[{\"execution_end_time\":{\"order\":\"desc\"}}]}}}},"
                + "\"page\":{\"bucket_sort\":{\"size\":10}}}}}},"
                + "\"by_time\":{\"date_histogram\":{\"field\":\"execution_end_time\",\"fixed_interval\":\"1h\"},"
                + "\"aggs\":{\"avg_grade\":{\"avg\":{\"field\":\"anomaly_grade\"}},\"min_grade\":{\"min\":{\"field\":\"anomaly_grade\"}}}},"
                + "\"by_grade\":{\"filters\":{\"filters\":{\"high\":{\"range\":{\"anomaly_grade\":{\"gt\":0.7}}},"
                + "\"any\":{\"wildcard\":{\"detector_id\":\"*\"}}}}},"
                + "\"one\":{\"filter\":{\"prefix\":{\"detector_id\":\"d\"}}}}}"
        );
        assertTrue(refusedPart(charts).isEmpty());

        SearchSourceBuilder insights = parse(
            "{\"size\":5,\"query\":{\"terms\":{\"model_id\":[\"m1\",\"m2\"]}},\"_source\":[\"model_id\",\"entity\"],"
                + "\"collapse\":{\"field\":\"model_id\"},\"track_total_hits\":true}"
        );
        assertTrue(refusedPart(insights).isEmpty());
    }

    /** The detector list, forecaster list, task and custom result index searches of OpenSearch Dashboards. */
    public void testMoreDashboardsSearchesAreAccepted() throws IOException {
        List<String> sources = List
            .of(
                // Detector list over the results, with aggregations.
                "{\"size\":0,\"query\":{\"bool\":{\"must\":[{\"terms\":{\"detector_id\":[\"a\",\"b\"]}},"
                    + "{\"range\":{\"anomaly_grade\":{\"gt\":0}}}],\"must_not\":{\"exists\":{\"field\":\"task_id\"}}}},"
                    + "\"aggs\":{\"unique_detectors\":{\"terms\":{\"field\":\"detector_id\",\"size\":20,"
                    + "\"order\":{\"total_anomalies_in_24hr\":\"desc\"}},\"aggs\":{\"total_anomalies_in_24hr\":{\"filter\":"
                    + "{\"range\":{\"data_start_time\":{\"gte\":\"now-24h\",\"lte\":\"now\"}}}},"
                    + "\"latest_anomaly_time\":{\"max\":{\"field\":\"data_start_time\"}}}}}}",
                // Forecaster list.
                "{\"from\":0,\"size\":1000,\"query\":{\"bool\":{\"must\":[{\"match_all\":{}}]}},"
                    + "\"sort\":[{\"name.keyword\":{\"order\":\"asc\"}}]}",
                // Task search.
                "{\"query\":{\"bool\":{\"filter\":[{\"term\":{\"detector_id\":\"d\"}},{\"term\":{\"is_latest\":true}},"
                    + "{\"terms\":{\"task_type\":[\"HISTORICAL_HC_DETECTOR\"]}}]}},\"sort\":{\"execution_start_time\":"
                    + "{\"order\":\"desc\"}},\"size\":1}",
                // Results of one detector in a custom result index, with paging.
                "{\"size\":30,\"from\":0,\"query\":{\"bool\":{\"filter\":[{\"term\":{\"detector_id\":\"d\"}},"
                    + "{\"range\":{\"anomaly_grade\":{\"gt\":0}}}]}},\"sort\":[{\"data_start_time\":{\"order\":\"desc\"}}],"
                    + "\"track_total_hits\":true}"
            );
        for (String source : sources) {
            assertEquals(source, "accepted", refusedPart(parse(source)).orElse("accepted"));
        }
    }

    public void testAnEmptyOrMissingSourceIsAccepted() {
        assertTrue(refusedPart(null).isEmpty());
        assertTrue(refusedPart(new SearchSourceBuilder()).isEmpty());
    }

    /** Each of these reads documents outside the searched index, or is a query type that this check does not review. */
    public void testQueriesThatReadOtherDocumentsAreRefused() throws IOException {
        List<Refusal> refusals = List
            .of(
                new Refusal("terms lookup", LOOKUP, query(lookup("detector_id"))),
                new Refusal(
                    "more_like_this in bool filter",
                    "query [more_like_this]",
                    query(
                        QueryBuilders
                            .boolQuery()
                            .filter(
                                QueryBuilders
                                    .moreLikeThisQuery(
                                        null,
                                        new MoreLikeThisQueryBuilder.Item[] { new MoreLikeThisQueryBuilder.Item("other", "1") }
                                    )
                            )
                    )
                ),
                new Refusal("wrapper", "query [wrapper]", query(new WrapperQueryBuilder("{\"match_all\":{}}"))),
                new Refusal(
                    "wrapper in bool should",
                    "query [wrapper]",
                    query(QueryBuilders.boolQuery().should(new WrapperQueryBuilder("{\"match_all\":{}}")))
                ),
                new Refusal("terms lookup in bool must_not", LOOKUP, query(QueryBuilders.boolQuery().mustNot(lookup("detector_id")))),
                new Refusal("terms lookup in bool must", LOOKUP, query(QueryBuilders.boolQuery().must(lookup("detector_id")))),
                new Refusal("terms lookup in dis_max", LOOKUP, query(QueryBuilders.disMaxQuery().add(lookup("detector_id")))),
                new Refusal(
                    "terms lookup in boosting negative",
                    LOOKUP,
                    query(QueryBuilders.boostingQuery(QueryBuilders.matchAllQuery(), lookup("detector_id")))
                ),
                new Refusal(
                    "indexed geo_shape in constant_score",
                    "query [geo_shape]",
                    query(
                        QueryBuilders
                            .constantScoreQuery(
                                new GeoShapeQueryBuilder("shape", "1").indexedShapeIndex("other").relation(ShapeRelation.INTERSECTS)
                            )
                    )
                ),
                new Refusal("script query", "query [script]", query(QueryBuilders.scriptQuery(script()))),
                new Refusal(
                    "function_score",
                    "query [function_score]",
                    query(QueryBuilders.functionScoreQuery(QueryBuilders.matchAllQuery()))
                ),
                new Refusal(
                    "terms lookup in nested",
                    LOOKUP,
                    query(QueryBuilders.nestedQuery("entity", lookup("entity.value"), ScoreMode.None))
                ),
                new Refusal(
                    "nested inner_hits",
                    "nested query with inner_hits",
                    query(
                        QueryBuilders
                            .nestedQuery("entity", QueryBuilders.matchAllQuery(), ScoreMode.None)
                            .innerHit(new InnerHitBuilder().setHighlightBuilder(new HighlightBuilder()))
                    )
                ),
                new Refusal("terms lookup in post_filter", LOOKUP, new SearchSourceBuilder().postFilter(lookup("detector_id"))),
                new Refusal("percolate", "query [percolate]", query(new NamedLeafQuery("percolate"))),
                new Refusal("has_child", "query [has_child]", query(new NamedLeafQuery("has_child"))),
                new Refusal("regexp", "query [regexp]", query(QueryBuilders.regexpQuery("detector_id", "a.*")))
            );
        assertRefusals(refusals, 17);
    }

    /** A query, script or highlighter inside an aggregation, a sort or collapse is checked like the top-level query. */
    public void testPartsInsideAggregationsSortsAndCollapseAreChecked() {
        List<Refusal> refusals = List
            .of(
                new Refusal(
                    "filter aggregation",
                    LOOKUP,
                    new SearchSourceBuilder().aggregation(AggregationBuilders.filter("f", lookup("detector_id")))
                ),
                new Refusal(
                    "filters aggregation",
                    LOOKUP,
                    new SearchSourceBuilder()
                        .aggregation(AggregationBuilders.filters("f", new FiltersAggregator.KeyedFilter("k", lookup("detector_id"))))
                ),
                new Refusal(
                    "sub-aggregation",
                    LOOKUP,
                    new SearchSourceBuilder()
                        .aggregation(
                            AggregationBuilders
                                .terms("t")
                                .field("detector_id")
                                .subAggregation(AggregationBuilders.filter("f", lookup("detector_id")))
                        )
                ),
                new Refusal(
                    "significant_terms",
                    "aggregation [significant_terms]",
                    new SearchSourceBuilder().aggregation(AggregationBuilders.significantTerms("s").field("detector_id"))
                ),
                new Refusal(
                    "pipeline aggregation other than bucket_sort",
                    "pipeline aggregation [max_bucket]",
                    new SearchSourceBuilder()
                        .aggregation(AggregationBuilders.terms("t").field("detector_id"))
                        .aggregation(PipelineAggregatorBuilders.maxBucket("m", "t>_count"))
                ),
                new Refusal(
                    "sub pipeline aggregation",
                    "pipeline aggregation [bucket_script]",
                    new SearchSourceBuilder()
                        .aggregation(
                            AggregationBuilders
                                .terms("t")
                                .field("detector_id")
                                .subAggregation(PipelineAggregatorBuilders.bucketScript("s", Map.of("c", "_count"), script()))
                        )
                ),
                new Refusal(
                    "terms aggregation script",
                    "script in aggregation [terms]",
                    new SearchSourceBuilder().aggregation(AggregationBuilders.terms("t").script(script()))
                ),
                new Refusal(
                    "max aggregation script",
                    "script in aggregation [max]",
                    new SearchSourceBuilder().aggregation(AggregationBuilders.max("m").script(script()))
                ),
                new Refusal(
                    "avg aggregation script",
                    "script in aggregation [avg]",
                    new SearchSourceBuilder().aggregation(AggregationBuilders.avg("a").script(script()))
                ),
                new Refusal(
                    "date_histogram script",
                    "script in aggregation [date_histogram]",
                    new SearchSourceBuilder()
                        .aggregation(AggregationBuilders.dateHistogram("d").script(script()).fixedInterval(DateHistogramInterval.HOUR))
                ),
                new Refusal(
                    "composite",
                    "aggregation [composite]",
                    new SearchSourceBuilder()
                        .aggregation(AggregationBuilders.composite("c", List.of(new TermsValuesSourceBuilder("t").script(script()))))
                ),
                new Refusal(
                    "top_hits highlighter",
                    "top_hits with a highlighter",
                    new SearchSourceBuilder()
                        .aggregation(
                            AggregationBuilders.topHits("h").highlighter(new HighlightBuilder().highlightQuery(lookup("detector_id")))
                        )
                ),
                new Refusal(
                    "top_hits script_fields",
                    "top_hits with script_fields",
                    new SearchSourceBuilder().aggregation(AggregationBuilders.topHits("h").scriptField("s", script()))
                ),
                new Refusal(
                    "top_hits nested sort",
                    "sort [field_sort]",
                    new SearchSourceBuilder()
                        .aggregation(
                            AggregationBuilders
                                .topHits("h")
                                .sort(
                                    SortBuilders
                                        .fieldSort("entity.value")
                                        .setNestedSort(new NestedSortBuilder("entity").setFilter(lookup("entity.value")))
                                )
                        )
                ),
                new Refusal(
                    "top_hits script sort",
                    "sort [_script]",
                    new SearchSourceBuilder()
                        .aggregation(
                            AggregationBuilders
                                .topHits("h")
                                .sort(SortBuilders.scriptSort(script(), ScriptSortBuilder.ScriptSortType.NUMBER))
                        )
                ),
                new Refusal(
                    "nested sort filter",
                    "sort [field_sort]",
                    new SearchSourceBuilder()
                        .sort(
                            SortBuilders
                                .fieldSort("entity.value")
                                .order(SortOrder.ASC)
                                .setNestedSort(new NestedSortBuilder("entity").setFilter(lookup("entity.value")))
                        )
                ),
                new Refusal(
                    "script sort",
                    "sort [_script]",
                    new SearchSourceBuilder().sort(SortBuilders.scriptSort(script(), ScriptSortBuilder.ScriptSortType.NUMBER))
                ),
                new Refusal(
                    "geo distance sort",
                    "sort [_geo_distance]",
                    new SearchSourceBuilder().sort(SortBuilders.geoDistanceSort("location", 0, 0))
                ),
                new Refusal(
                    "collapse inner_hits highlight",
                    "collapse with inner_hits",
                    new SearchSourceBuilder()
                        .collapse(
                            new CollapseBuilder("model_id")
                                .setInnerHits(
                                    new InnerHitBuilder("i").setHighlightBuilder(new HighlightBuilder().highlightQuery(lookup("model_id")))
                                )
                        )
                ),
                new Refusal(
                    "collapse inner_hits script_fields",
                    "collapse with inner_hits",
                    new SearchSourceBuilder()
                        .collapse(
                            new CollapseBuilder("model_id")
                                .setInnerHits(
                                    new InnerHitBuilder("i")
                                        .setScriptFields(Set.of(new SearchSourceBuilder.ScriptField("s", script(), false)))
                                )
                        )
                ),
                new Refusal(
                    "collapse inner_hits script sort",
                    "collapse with inner_hits",
                    new SearchSourceBuilder()
                        .collapse(
                            new CollapseBuilder("model_id")
                                .setInnerHits(
                                    new InnerHitBuilder("i")
                                        .setSorts(List.of(SortBuilders.scriptSort(script(), ScriptSortBuilder.ScriptSortType.NUMBER)))
                                )
                        )
                ),
                new Refusal(
                    "collapse inner_hits nested collapse",
                    "collapse with inner_hits",
                    new SearchSourceBuilder()
                        .collapse(
                            new CollapseBuilder("model_id")
                                .setInnerHits(new InnerHitBuilder("i").setInnerCollapse(new CollapseBuilder("entity")))
                        )
                )
            );
        assertRefusals(refusals, 22);
    }

    /** Top-level parts outside the allowlist, including an inline search pipeline, are refused by name. */
    public void testSourceFieldsOutsideTheAllowlistAreRefused() throws IOException {
        List<Refusal> refusals = List
            .of(
                new Refusal(
                    "search_pipeline",
                    "source field [search_pipeline]",
                    parse(
                        "{\"query\":{\"match_all\":{}},\"search_pipeline\":{\"request_processors\":[{\"filter_query\":{\"query\":{\"match_all\":{}}}}]}}"
                    )
                ),
                new Refusal("script_fields", "source field [script_fields]", new SearchSourceBuilder().scriptField("s", script())),
                new Refusal("highlight", "source field [highlight]", new SearchSourceBuilder().highlighter(new HighlightBuilder())),
                new Refusal("stats", "source field [stats]", new SearchSourceBuilder().stats(List.of("group"))),
                new Refusal(
                    "rescore",
                    "source field [rescore]",
                    new SearchSourceBuilder().addRescorer(new QueryRescorerBuilder(QueryBuilders.matchAllQuery()))
                ),
                new Refusal(
                    "suggest",
                    "source field [suggest]",
                    new SearchSourceBuilder()
                        .suggest(new SuggestBuilder().addSuggestion("s", SuggestBuilders.termSuggestion("detector_id")))
                ),
                new Refusal("pit", "source field [pit]", new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder("id"))),
                new Refusal("slice", "source field [slice]", new SearchSourceBuilder().slice(new SliceBuilder(0, 2))),
                new Refusal("ext", "source field [ext]", new SearchSourceBuilder().ext(List.of(new NamedExt()))),
                new Refusal("indices_boost", "source field [indices_boost]", new SearchSourceBuilder().indexBoost("a", 2f)),
                new Refusal("profile", "source field [profile]", new SearchSourceBuilder().profile(true)),
                new Refusal("derived", "source field [derived]", new SearchSourceBuilder().derivedField("d", "keyword", script()))
            );
        assertRefusals(refusals, 12);
    }

    /**
     * Pins the keys that the search source declares, and that each accepted key is walked or inert. The check reads the
     * serialized source, so an option added by a core upgrade fails here and is reviewed for whether {@code toXContent}
     * writes it.
     */
    public void testTheSourceKeysAreTheReviewedOnes() throws IllegalAccessException {
        Set<String> keys = new TreeSet<>();
        for (java.lang.reflect.Field field : SearchSourceBuilder.class.getFields()) {
            if (java.lang.reflect.Modifier.isStatic(field.getModifiers()) && field.getType() == ParseField.class) {
                keys.add(((ParseField) field.get(null)).getPreferredName());
            }
        }
        assertEquals(
            new TreeSet<>(
                List
                    .of(
                        "_source",
                        "aggregations",
                        "aggs",
                        "collapse",
                        "derived",
                        "docvalue_fields",
                        "explain",
                        "ext",
                        "fields",
                        "from",
                        "highlight",
                        "ignore_failure",
                        "include_named_queries_score",
                        "indices_boost",
                        "min_score",
                        "pit",
                        "post_filter",
                        "profile",
                        "query",
                        "rescore",
                        "script",
                        "script_fields",
                        "search_after",
                        "search_pipeline",
                        "seq_no_primary_term",
                        "size",
                        "slice",
                        "sort",
                        "stats",
                        "stored_fields",
                        "suggest",
                        "terminate_after",
                        "timeout",
                        "track_scores",
                        "track_total_hits",
                        "verbose_pipeline",
                        "version"
                    )
            ),
            keys
        );
        assertTrue(keys.containsAll(PluginIndexSearchCheck.ACCEPTED_FIELDS));
        for (String key : PluginIndexSearchCheck.ACCEPTED_FIELDS) {
            assertTrue(key, PluginIndexSearchCheck.WALKED_KEYS.contains(key) ^ PluginIndexSearchCheck.INERT_KEYS.contains(key));
        }
    }

    /** A query that carries only a name, so a refusal by name is shown without the module that registers the query. */
    private static final class NamedLeafQuery extends AbstractQueryBuilder<NamedLeafQuery> {
        private final String name;

        NamedLeafQuery(String name) {
            this.name = name;
        }

        @Override
        public String getWriteableName() {
            return name;
        }

        @Override
        protected void doWriteTo(StreamOutput out) {}

        @Override
        protected void doXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(name).endObject();
        }

        @Override
        protected org.apache.lucene.search.Query doToQuery(QueryShardContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean doEquals(NamedLeafQuery other) {
            return name.equals(other.name);
        }

        @Override
        protected int doHashCode() {
            return name.hashCode();
        }
    }

    /** A search extension, so that the source writes the ext key. */
    private static final class NamedExt extends SearchExtBuilder {
        @Override
        public String getWriteableName() {
            return "named";
        }

        @Override
        public void writeTo(StreamOutput out) {}

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject("named").endObject();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof NamedExt;
        }

        @Override
        public int hashCode() {
            return 1;
        }
    }
}
