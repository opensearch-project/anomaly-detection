/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.BoolQueryBuilder;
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
import org.opensearch.index.query.RegexpQueryBuilder;
import org.opensearch.index.query.SimpleQueryStringBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.index.query.WildcardQueryBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.PipelineAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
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
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilder;

/**
 * Accepts only the parts of a search source that the search APIs of this plugin need on its own system indices, and
 * names the first part it refuses. Those searches run with the plugin's permissions, so an allowlist keeps queries
 * that read other documents, plugin queries and search pipelines from running with them.
 */
public final class PluginIndexSearchCheck {

    /** Top-level source fields that are accepted, as the source writes them. */
    static final Set<String> ACCEPTED_FIELDS = Set
        .of(
            "query",
            "post_filter",
            "from",
            "size",
            "sort",
            "search_after",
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
            "aggregations",
            "collapse"
        );

    /** Queries without child queries. Matched by exact class, so a subclass from another plugin is not accepted. */
    private static final Set<Class<? extends QueryBuilder>> LEAF_QUERIES = Set
        .of(
            MatchAllQueryBuilder.class,
            MatchNoneQueryBuilder.class,
            MatchQueryBuilder.class,
            MatchPhraseQueryBuilder.class,
            MatchPhrasePrefixQueryBuilder.class,
            MultiMatchQueryBuilder.class,
            TermQueryBuilder.class,
            RangeQueryBuilder.class,
            ExistsQueryBuilder.class,
            IdsQueryBuilder.class,
            PrefixQueryBuilder.class,
            WildcardQueryBuilder.class,
            RegexpQueryBuilder.class,
            QueryStringQueryBuilder.class,
            SimpleQueryStringBuilder.class
        );

    /** Aggregations that carry no query. Matched by exact class. */
    private static final Set<Class<? extends AggregationBuilder>> PLAIN_AGGREGATIONS = Set
        .of(
            TermsAggregationBuilder.class,
            DateHistogramAggregationBuilder.class,
            HistogramAggregationBuilder.class,
            RangeAggregationBuilder.class,
            DateRangeAggregationBuilder.class,
            CompositeAggregationBuilder.class,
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
        Optional<String> refused = refusedField(source);
        if (refused.isEmpty()) {
            refused = refusedSorts(source.sorts());
        }
        if (refused.isEmpty() && source.query() != null) {
            refused = refusedQuery(source.query());
        }
        if (refused.isEmpty() && source.postFilter() != null) {
            refused = refusedQuery(source.postFilter());
        }
        if (refused.isEmpty() && source.aggregations() != null) {
            refused = refusedAggregations(
                source.aggregations().getAggregatorFactories(),
                source.aggregations().getPipelineAggregatorFactories()
            );
        }
        return refused;
    }

    /**
     * Names the first top-level field outside the allowlist. The source is read back from its own XContent, which
     * writes every part that is set, so a field added to the source later is refused until it is reviewed here.
     */
    private static Optional<String> refusedField(SearchSourceBuilder source) {
        Map<String, Object> fields;
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            source.toXContent(builder, ToXContent.EMPTY_PARAMS);
            fields = XContentHelper.convertToMap(BytesReference.bytes(builder), false, MediaTypeRegistry.JSON).v2();
        } catch (IOException | RuntimeException e) {
            return Optional.of("a source that cannot be read back");
        }
        return new TreeSet<>(fields.keySet())
            .stream()
            .filter(field -> ACCEPTED_FIELDS.contains(field) == false)
            .findFirst()
            .map(field -> "source field [" + field + "]");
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

    private static boolean isAcceptedSort(SortBuilder<?> sort) {
        if (sort.getClass() == ScoreSortBuilder.class) {
            return true;
        }
        if (sort.getClass() != FieldSortBuilder.class) {
            return false;
        }
        FieldSortBuilder fieldSort = (FieldSortBuilder) sort;
        // A nested sort carries its own filter query.
        @SuppressWarnings("deprecation")
        boolean hasNestedFilter = fieldSort.getNestedFilter() != null || fieldSort.getNestedPath() != null;
        return fieldSort.getNestedSort() == null && hasNestedFilter == false;
    }

    private static Optional<String> refusedQuery(QueryBuilder query) {
        Class<?> type = query.getClass();
        if (LEAF_QUERIES.contains(type)) {
            return Optional.empty();
        }
        if (type == TermsQueryBuilder.class) {
            return ((TermsQueryBuilder) query).termsLookup() == null ? Optional.empty() : Optional.of("terms query with a lookup");
        }
        if (type == BoolQueryBuilder.class) {
            BoolQueryBuilder bool = (BoolQueryBuilder) query;
            return firstRefusedQuery(List.of(bool.must(), bool.should(), bool.mustNot(), bool.filter()));
        }
        if (type == ConstantScoreQueryBuilder.class) {
            return refusedQuery(((ConstantScoreQueryBuilder) query).innerQuery());
        }
        if (type == DisMaxQueryBuilder.class) {
            return firstRefusedQuery(List.of(((DisMaxQueryBuilder) query).innerQueries()));
        }
        if (type == NestedQueryBuilder.class) {
            return refusedQuery(((NestedQueryBuilder) query).query());
        }
        return Optional.of("query [" + query.getName() + "]");
    }

    private static Optional<String> firstRefusedQuery(List<List<QueryBuilder>> clauseLists) {
        for (List<QueryBuilder> clauses : clauseLists) {
            for (QueryBuilder clause : clauses) {
                Optional<String> refused = refusedQuery(clause);
                if (refused.isPresent()) {
                    return refused;
                }
            }
        }
        return Optional.empty();
    }

    private static Optional<String> refusedAggregations(
        Collection<AggregationBuilder> aggregations,
        Collection<PipelineAggregationBuilder> pipelineAggregations
    ) {
        for (PipelineAggregationBuilder pipeline : pipelineAggregations) {
            if (pipeline.getClass() != BucketSortPipelineAggregationBuilder.class) {
                return Optional.of("aggregation [" + pipeline.getType() + "]");
            }
        }
        for (AggregationBuilder aggregation : aggregations) {
            Optional<String> refused = refusedAggregation(aggregation);
            if (refused.isEmpty()) {
                refused = refusedAggregations(aggregation.getSubAggregations(), aggregation.getPipelineAggregations());
            }
            if (refused.isPresent()) {
                return refused;
            }
        }
        return Optional.empty();
    }

    private static Optional<String> refusedAggregation(AggregationBuilder aggregation) {
        Class<?> type = aggregation.getClass();
        if (PLAIN_AGGREGATIONS.contains(type)) {
            return Optional.empty();
        }
        if (type == FilterAggregationBuilder.class) {
            return refusedQuery(((FilterAggregationBuilder) aggregation).getFilter());
        }
        if (type == FiltersAggregationBuilder.class) {
            for (FiltersAggregator.KeyedFilter filter : ((FiltersAggregationBuilder) aggregation).filters()) {
                Optional<String> refused = refusedQuery(filter.filter());
                if (refused.isPresent()) {
                    return refused;
                }
            }
            return Optional.empty();
        }
        if (type == TopHitsAggregationBuilder.class) {
            TopHitsAggregationBuilder topHits = (TopHitsAggregationBuilder) aggregation;
            // A highlighter can carry its own query.
            return topHits.highlighter() == null ? refusedSorts(topHits.sorts()) : Optional.of("top_hits with a highlighter");
        }
        return Optional.of("aggregation [" + aggregation.getType() + "]");
    }
}
