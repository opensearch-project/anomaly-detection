/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.BoostingQueryBuilder;
import org.opensearch.index.query.ConstantScoreQueryBuilder;
import org.opensearch.index.query.DisMaxQueryBuilder;
import org.opensearch.index.query.ExistsQueryBuilder;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.MatchPhrasePrefixQueryBuilder;
import org.opensearch.index.query.MatchPhraseQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.MultiMatchQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.PrefixQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.index.query.SimpleQueryStringBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.PipelineAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FilterAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregationBuilder;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.nested.NestedAggregationBuilder;
import org.opensearch.search.aggregations.bucket.nested.ReverseNestedAggregationBuilder;
import org.opensearch.search.aggregations.bucket.range.DateRangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.AvgAggregationBuilder;
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.opensearch.search.aggregations.metrics.MinAggregationBuilder;
import org.opensearch.search.aggregations.metrics.StatsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.ValueCountAggregationBuilder;
import org.opensearch.search.aggregations.pipeline.BucketSortPipelineAggregationBuilder;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilder;

/**
 * Checks a search source that a caller supplies before it runs on this plugin's own system indices, and names the first
 * part it refuses. Only reviewed parts are accepted: top-level keys are walked ({@link #WALKED_KEYS}) or hold no query,
 * script or pipeline ({@link #INERT_KEYS}), and queries and aggregations are matched by exact class, so a subclass that
 * another plugin registers is refused. Request-level options are checked by the caller of this class.
 */
public final class PluginIndexSearchCheck {

    /** Top-level keys whose parts the check walks. */
    static final Set<String> WALKED_KEYS = Set.of("query", "post_filter", "sort", "aggregations", "collapse");

    /** Top-level keys that hold no query, script or pipeline. */
    static final Set<String> INERT_KEYS = Set
        .of(
            "from",
            "size",
            "_source",
            "docvalue_fields",
            "stored_fields",
            "track_total_hits",
            "track_scores",
            "min_score",
            "terminate_after",
            "timeout",
            "explain",
            "version",
            "seq_no_primary_term",
            "search_after"
        );

    /** Top-level keys that are accepted, as the source writes them. */
    static final Set<String> ACCEPTED_FIELDS = Stream
        .concat(WALKED_KEYS.stream(), INERT_KEYS.stream())
        .collect(Collectors.toUnmodifiableSet());

    /** Queries without child queries. A terms query is accepted only without a lookup. */
    private static final Set<Class<? extends QueryBuilder>> LEAF_QUERIES = Set
        .of(
            MatchAllQueryBuilder.class,
            MatchNoneQueryBuilder.class,
            MatchQueryBuilder.class,
            MatchPhraseQueryBuilder.class,
            MatchPhrasePrefixQueryBuilder.class,
            MultiMatchQueryBuilder.class,
            TermQueryBuilder.class,
            TermsQueryBuilder.class,
            RangeQueryBuilder.class,
            ExistsQueryBuilder.class,
            IdsQueryBuilder.class,
            PrefixQueryBuilder.class,
            WildcardQueryBuilder.class,
            QueryStringQueryBuilder.class,
            SimpleQueryStringBuilder.class
        );

    /** Aggregations that carry no query. Those with a values source are accepted only without a script. */
    private static final Set<Class<? extends AggregationBuilder>> PLAIN_AGGREGATIONS = Set
        .of(
            TermsAggregationBuilder.class,
            DateHistogramAggregationBuilder.class,
            HistogramAggregationBuilder.class,
            RangeAggregationBuilder.class,
            DateRangeAggregationBuilder.class,
            NestedAggregationBuilder.class,
            ReverseNestedAggregationBuilder.class,
            MaxAggregationBuilder.class,
            MinAggregationBuilder.class,
            AvgAggregationBuilder.class,
            SumAggregationBuilder.class,
            ValueCountAggregationBuilder.class,
            CardinalityAggregationBuilder.class,
            StatsAggregationBuilder.class
        );

    /** The accepted fields as a sorted, comma-separated list, for messages. */
    public static final String ACCEPTED_FIELDS_TEXT = String.join(", ", new TreeSet<>(ACCEPTED_FIELDS));

    private PluginIndexSearchCheck() {}

    /**
     * Checks a search source against the allowlist.
     *
     * @param source the caller's search source; null is accepted
     * @return the name of the first refused part, or empty when the whole source is accepted
     */
    public static Optional<String> refusedPart(SearchSourceBuilder source) {
        if (source == null) {
            return Optional.empty();
        }
        return refusedField(source)
            .or(() -> refusedSorts(source.sorts()))
            .or(() -> refusedQuery(source.query()))
            .or(() -> refusedQuery(source.postFilter()))
            .or(() -> refusedCollapse(source.collapse()))
            .or(
                () -> firstRefusedAggregation(
                    source.aggregations(),
                    PluginIndexSearchCheck::refusedAggregation,
                    pipeline -> pipeline.getClass() == BucketSortPipelineAggregationBuilder.class
                        ? Optional.empty()
                        : Optional.of("pipeline aggregation [" + pipeline.getType() + "]")
                )
            );
    }

    /**
     * Walks aggregations and their sub-aggregations, and returns the first refusal. At each level the pipeline
     * aggregations are checked first, then each aggregation before its sub-aggregations.
     *
     * @param aggregations the aggregations of a source; null means none
     * @param aggregationCheck names the refused part of one aggregation, or returns empty
     * @param pipelineCheck names the refused part of one pipeline aggregation, or returns empty
     * @return the first refusal, or empty
     */
    public static Optional<String> firstRefusedAggregation(
        AggregatorFactories.Builder aggregations,
        Function<AggregationBuilder, Optional<String>> aggregationCheck,
        Function<PipelineAggregationBuilder, Optional<String>> pipelineCheck
    ) {
        return aggregations == null
            ? Optional.empty()
            : firstRefusedAggregation(
                aggregations.getAggregatorFactories(),
                aggregations.getPipelineAggregatorFactories(),
                aggregationCheck,
                pipelineCheck
            );
    }

    private static Optional<String> firstRefusedAggregation(
        Collection<AggregationBuilder> aggregations,
        Collection<PipelineAggregationBuilder> pipelines,
        Function<AggregationBuilder, Optional<String>> aggregationCheck,
        Function<PipelineAggregationBuilder, Optional<String>> pipelineCheck
    ) {
        for (PipelineAggregationBuilder pipeline : pipelines) {
            Optional<String> refused = pipelineCheck.apply(pipeline);
            if (refused.isPresent()) {
                return refused;
            }
        }
        for (AggregationBuilder aggregation : aggregations) {
            Optional<String> refused = aggregationCheck
                .apply(aggregation)
                .or(
                    () -> firstRefusedAggregation(
                        aggregation.getSubAggregations(),
                        aggregation.getPipelineAggregations(),
                        aggregationCheck,
                        pipelineCheck
                    )
                );
            if (refused.isPresent()) {
                return refused;
            }
        }
        return Optional.empty();
    }

    /**
     * Names the first top-level field outside the allowlist, in source order. The source is read back from its own
     * XContent, which writes every part that is set, so a field added to the source later is refused until it is
     * reviewed here.
     */
    private static Optional<String> refusedField(SearchSourceBuilder source) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            source.toXContent(builder, ToXContent.EMPTY_PARAMS);
            try (
                XContentParser parser = MediaTypeRegistry.JSON
                    .xContent()
                    .createParser(
                        NamedXContentRegistry.EMPTY,
                        DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                        BytesReference.bytes(builder).streamInput()
                    )
            ) {
                parser.nextToken();
                while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
                    String field = parser.currentName();
                    if (ACCEPTED_FIELDS.contains(field) == false) {
                        return Optional.of("source field [" + field + "]");
                    }
                    parser.nextToken();
                    parser.skipChildren();
                }
            }
        } catch (IOException | RuntimeException e) {
            return Optional.of("a source that cannot be read back");
        }
        return Optional.empty();
    }

    private static Optional<String> refusedCollapse(CollapseBuilder collapse) {
        // Inner hits carry their own sorts, highlighters, script fields and collapse.
        return collapse == null || collapse.getInnerHits() == null || collapse.getInnerHits().isEmpty()
            ? Optional.empty()
            : Optional.of("collapse with inner_hits");
    }

    private static Optional<String> refusedSorts(List<SortBuilder<?>> sorts) {
        if (sorts != null) {
            for (SortBuilder<?> sort : sorts) {
                if (isAcceptedSort(sort) == false) {
                    return Optional.of("sort [" + sort.getWriteableName() + "]");
                }
            }
        }
        return Optional.empty();
    }

    @SuppressWarnings("deprecation")
    private static boolean isAcceptedSort(SortBuilder<?> sort) {
        if (sort.getClass() == ScoreSortBuilder.class) {
            return true;
        }
        if (sort.getClass() != FieldSortBuilder.class) {
            return false;
        }
        FieldSortBuilder fieldSort = (FieldSortBuilder) sort;
        // A nested sort carries its own filter query.
        return fieldSort.getNestedSort() == null && fieldSort.getNestedFilter() == null && fieldSort.getNestedPath() == null;
    }

    private static Optional<String> refusedQuery(QueryBuilder query) {
        if (query == null) {
            return Optional.empty();
        }
        Class<?> type = query.getClass();
        if (type == BoolQueryBuilder.class) {
            BoolQueryBuilder bool = (BoolQueryBuilder) query;
            return firstRefused(Stream.of(bool.must(), bool.should(), bool.mustNot(), bool.filter()).flatMap(Collection::stream));
        }
        if (type == ConstantScoreQueryBuilder.class) {
            return refusedQuery(((ConstantScoreQueryBuilder) query).innerQuery());
        }
        if (type == DisMaxQueryBuilder.class) {
            return firstRefused(((DisMaxQueryBuilder) query).innerQueries().stream());
        }
        if (type == BoostingQueryBuilder.class) {
            BoostingQueryBuilder boosting = (BoostingQueryBuilder) query;
            return firstRefused(Stream.of(boosting.positiveQuery(), boosting.negativeQuery()));
        }
        if (type == NestedQueryBuilder.class) {
            NestedQueryBuilder nested = (NestedQueryBuilder) query;
            return nested.innerHit() == null ? refusedQuery(nested.query()) : Optional.of("nested query with inner_hits");
        }
        if (LEAF_QUERIES.contains(type) == false) {
            return Optional.of("query [" + query.getName() + "]");
        }
        if (type == TermsQueryBuilder.class && ((TermsQueryBuilder) query).termsLookup() != null) {
            return Optional.of("terms query with a lookup");
        }
        return Optional.empty();
    }

    /** Checks the queries in order and stops at the first refusal. */
    private static Optional<String> firstRefused(Stream<QueryBuilder> queries) {
        return queries.map(PluginIndexSearchCheck::refusedQuery).flatMap(Optional::stream).findFirst();
    }

    private static Optional<String> refusedAggregation(AggregationBuilder aggregation) {
        Class<?> type = aggregation.getClass();
        if (PLAIN_AGGREGATIONS.contains(type)) {
            return aggregation instanceof ValuesSourceAggregationBuilder<?> valuesSource && valuesSource.script() != null
                ? Optional.of("script in aggregation [" + aggregation.getType() + "]")
                : Optional.empty();
        }
        if (type == FilterAggregationBuilder.class) {
            return refusedQuery(((FilterAggregationBuilder) aggregation).getFilter());
        }
        if (type == FiltersAggregationBuilder.class) {
            return firstRefused(((FiltersAggregationBuilder) aggregation).filters().stream().map(FiltersAggregator.KeyedFilter::filter));
        }
        if (type == TopHitsAggregationBuilder.class) {
            TopHitsAggregationBuilder topHits = (TopHitsAggregationBuilder) aggregation;
            if (topHits.highlighter() != null) {
                return Optional.of("top_hits with a highlighter");
            }
            if (topHits.scriptFields() != null && topHits.scriptFields().isEmpty() == false) {
                return Optional.of("top_hits with script_fields");
            }
            return refusedSorts(topHits.sorts());
        }
        return Optional.of("aggregation [" + aggregation.getType() + "]");
    }
}
