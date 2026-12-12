/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import static org.opensearch.timeseries.util.PluginIndexSearchCheck.refusedPart;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.opensearch.common.geo.ShapeRelation;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.ParseField;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.GeoShapeQueryBuilder;
import org.opensearch.index.query.MoreLikeThisQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.indices.TermsLookup;
import org.opensearch.script.Script;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.search.sort.NestedSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

public class PluginIndexSearchCheckTests extends OpenSearchTestCase {

    private static final NamedXContentRegistry REGISTRY = new NamedXContentRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedXContents()
    );

    private static SearchSourceBuilder parse(String json) throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(REGISTRY, null, json)) {
            return SearchSourceBuilder.fromXContent(parser);
        }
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

    public void testAnEmptyOrMissingSourceIsAccepted() {
        assertTrue(refusedPart(null).isEmpty());
        assertTrue(refusedPart(new SearchSourceBuilder()).isEmpty());
    }

    /** Each of these reads documents outside the searched index, or runs code that this check cannot review. */
    public void testQueriesThatReadOtherDocumentsAreRefused() {
        Map<String, SearchSourceBuilder> refused = new LinkedHashMap<>();
        refused
            .put(
                "terms query with a lookup",
                new SearchSourceBuilder().query(QueryBuilders.termsLookupQuery("detector_id", new TermsLookup("other", "1", "ids")))
            );
        refused
            .put(
                "query [more_like_this]",
                new SearchSourceBuilder()
                    .query(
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
            );
        refused.put("query [wrapper]", new SearchSourceBuilder().query(new WrapperQueryBuilder("{\"match_all\":{}}")));
        refused
            .put(
                "query [geo_shape]",
                new SearchSourceBuilder()
                    .query(
                        QueryBuilders
                            .constantScoreQuery(
                                new GeoShapeQueryBuilder("shape", "1").indexedShapeIndex("other").relation(ShapeRelation.INTERSECTS)
                            )
                    )
            );
        refused.put("query [script]", new SearchSourceBuilder().query(QueryBuilders.scriptQuery(new Script("true"))));
        refused
            .put(
                "terms query with a lookup",
                new SearchSourceBuilder()
                    .query(
                        QueryBuilders
                            .nestedQuery(
                                "entity",
                                QueryBuilders.termsLookupQuery("entity.value", new TermsLookup("other", "1", "v")),
                                org.apache.lucene.search.join.ScoreMode.None
                            )
                    )
            );
        refused
            .put(
                "terms query with a lookup",
                new SearchSourceBuilder().postFilter(QueryBuilders.termsLookupQuery("detector_id", new TermsLookup("other", "1", "ids")))
            );
        refused.forEach((part, source) -> assertEquals(part, part, refusedPart(source).orElse("accepted")));
    }

    /** A query inside an aggregation or a sort is checked the same way as the top-level query. */
    public void testQueriesInsideAggregationsAndSortsAreChecked() {
        TermsLookup lookup = new TermsLookup("other", "1", "ids");
        assertEquals(
            "terms query with a lookup",
            refusedPart(
                new SearchSourceBuilder()
                    .aggregation(AggregationBuilders.filter("f", QueryBuilders.termsLookupQuery("detector_id", lookup)))
            ).orElseThrow()
        );
        assertEquals(
            "terms query with a lookup",
            refusedPart(
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .filters("f", new FiltersAggregator.KeyedFilter("k", QueryBuilders.termsLookupQuery("detector_id", lookup)))
                    )
            ).orElseThrow()
        );
        assertEquals(
            "terms query with a lookup",
            refusedPart(
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .terms("t")
                            .field("detector_id")
                            .subAggregation(AggregationBuilders.filter("f", QueryBuilders.termsLookupQuery("detector_id", lookup)))
                    )
            ).orElseThrow()
        );
        assertEquals(
            "aggregation [significant_terms]",
            refusedPart(new SearchSourceBuilder().aggregation(AggregationBuilders.significantTerms("s").field("detector_id"))).orElseThrow()
        );
        assertEquals(
            "top_hits with a highlighter",
            refusedPart(
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .topHits("h")
                            .highlighter(new HighlightBuilder().highlightQuery(QueryBuilders.termsLookupQuery("detector_id", lookup)))
                    )
            ).orElseThrow()
        );
        assertEquals(
            "sort [field_sort]",
            refusedPart(
                new SearchSourceBuilder()
                    .sort(
                        SortBuilders
                            .fieldSort("entity.value")
                            .order(SortOrder.ASC)
                            .setNestedSort(
                                new NestedSortBuilder("entity").setFilter(QueryBuilders.termsLookupQuery("entity.value", lookup))
                            )
                    )
            ).orElseThrow()
        );
    }

    /** Top-level parts outside the allowlist, including an inline search pipeline, are refused by name. */
    public void testSourceFieldsOutsideTheAllowlistAreRefused() throws IOException {
        assertEquals(
            "source field [search_pipeline]",
            refusedPart(
                parse(
                    "{\"query\":{\"match_all\":{}},\"search_pipeline\":{\"request_processors\":[{\"filter_query\":{\"query\":{\"match_all\":{}}}}]}}"
                )
            ).orElseThrow()
        );
        assertEquals(
            "source field [script_fields]",
            refusedPart(new SearchSourceBuilder().scriptField("s", new Script("1"))).orElseThrow()
        );
        assertEquals("source field [highlight]", refusedPart(new SearchSourceBuilder().highlighter(new HighlightBuilder())).orElseThrow());
        assertEquals("source field [stats]", refusedPart(new SearchSourceBuilder().stats(List.of("group"))).orElseThrow());
    }

    /**
     * Pins the keys that the search source declares. The check reads the serialized source, so an option added by a
     * core upgrade fails here and is reviewed for whether {@code toXContent} writes it.
     */
    public void testTheSourceKeysAreTheReviewedOnes() throws IllegalAccessException {
        java.util.Set<String> keys = new java.util.TreeSet<>();
        for (java.lang.reflect.Field field : SearchSourceBuilder.class.getFields()) {
            if (java.lang.reflect.Modifier.isStatic(field.getModifiers()) && field.getType() == ParseField.class) {
                keys.add(((ParseField) field.get(null)).getPreferredName());
            }
        }
        assertEquals(
            new java.util.TreeSet<>(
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
    }
}
