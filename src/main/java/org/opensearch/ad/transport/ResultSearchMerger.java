/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.transport;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.lucene.search.TotalHits;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.PipelineAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortOrder;

/**
 * Merges the responses of one search source run on two groups of result indices into the response that one search of
 * both groups returns. Each group is searched for the first {@code from + size} hits; the merge sorts the hits as the
 * source sorts them, keeps the requested page, adds the totals and reduces the aggregations.
 * <p>
 * Each group has already done its final reduction, so the merge supports only aggregations that give the same result
 * when they are reduced again: metric aggregations, and bucket aggregations with a {@code min_doc_count} of at most 1,
 * such as a terms aggregation on the detector id with max sub-aggregations. {@link #refusedAggregation} names the
 * other shapes. A terms aggregation keeps the top {@code size} buckets of each group, so the count of a key near that
 * cut can be lower than one search of both groups gives, as with the buckets of one shard.
 */
final class ResultSearchMerger {

    private ResultSearchMerger() {}

    /**
     * Makes the source for one group: the same source, for the first {@code from + size} hits.
     *
     * @param source the caller's source; null means the defaults
     * @return a copy of the source for one group
     */
    static SearchSourceBuilder groupSource(SearchSourceBuilder source) {
        SearchSourceBuilder group = source == null ? new SearchSourceBuilder() : source.shallowCopy();
        return group.from(0).size(from(source) + size(source));
    }

    /**
     * Names the first aggregation of the source that the merge cannot reduce again: a pipeline aggregation, or a
     * terms, histogram or date histogram aggregation with a {@code min_doc_count} above 1.
     *
     * @param source the caller's source; null means the defaults
     * @return the refused aggregation, or empty when the merge supports every aggregation
     */
    static Optional<String> refusedAggregation(SearchSourceBuilder source) {
        if (source == null || source.aggregations() == null) {
            return Optional.empty();
        }
        return refusedAggregation(source.aggregations().getAggregatorFactories(), source.aggregations().getPipelineAggregatorFactories());
    }

    private static Optional<String> refusedAggregation(
        Collection<AggregationBuilder> aggregations,
        Collection<PipelineAggregationBuilder> pipelines
    ) {
        if (pipelines.isEmpty() == false) {
            return Optional.of("pipeline aggregation [" + pipelines.iterator().next().getName() + "]");
        }
        for (AggregationBuilder aggregation : aggregations) {
            if (minDocCount(aggregation) > 1) {
                return Optional.of("min_doc_count of aggregation [" + aggregation.getName() + "]");
            }
            Optional<String> refused = refusedAggregation(aggregation.getSubAggregations(), aggregation.getPipelineAggregations());
            if (refused.isPresent()) {
                return refused;
            }
        }
        return Optional.empty();
    }

    private static long minDocCount(AggregationBuilder aggregation) {
        if (aggregation instanceof TermsAggregationBuilder terms) {
            return terms.minDocCount();
        }
        if (aggregation instanceof HistogramAggregationBuilder histogram) {
            return histogram.minDocCount();
        }
        if (aggregation instanceof DateHistogramAggregationBuilder dateHistogram) {
            return dateHistogram.minDocCount();
        }
        return 0;
    }

    /**
     * Merges the responses of the two groups.
     *
     * @param source the caller's source; null means the defaults
     * @param first response of the first group
     * @param second response of the second group
     * @param reduceContext builder of the context that reduces the aggregations of both groups
     * @return the merged response
     */
    static SearchResponse merge(
        SearchSourceBuilder source,
        SearchResponse first,
        SearchResponse second,
        InternalAggregation.ReduceContextBuilder reduceContext
    ) {
        SearchHits firstHits = first.getHits();
        SearchHits secondHits = second.getHits();
        List<SearchHit> hits = new ArrayList<>(Arrays.asList(firstHits.getHits()));
        hits.addAll(Arrays.asList(secondHits.getHits()));
        hits.sort(hitOrder(source));
        int from = from(source);
        SearchHit[] page = hits.stream().skip(from).limit(size(source)).toArray(SearchHit[]::new);
        SearchHits merged = new SearchHits(
            page,
            totalHits(firstHits.getTotalHits(), secondHits.getTotalHits()),
            maxScore(firstHits.getMaxScore(), secondHits.getMaxScore()),
            firstHits.getSortFields() != null ? firstHits.getSortFields() : secondHits.getSortFields(),
            null,
            null
        );

        InternalAggregations aggregations = aggregations(first, second, reduceContext);
        InternalSearchResponse internal = new InternalSearchResponse(
            merged,
            aggregations,
            null,
            null,
            first.isTimedOut() || second.isTimedOut(),
            terminatedEarly(first.isTerminatedEarly(), second.isTerminatedEarly()),
            first.getNumReducePhases() + second.getNumReducePhases()
        );
        ShardSearchFailure[] failures = Stream
            .concat(Arrays.stream(first.getShardFailures()), Arrays.stream(second.getShardFailures()))
            .toArray(ShardSearchFailure[]::new);
        return new SearchResponse(
            internal,
            null,
            first.getTotalShards() + second.getTotalShards(),
            first.getSuccessfulShards() + second.getSuccessfulShards(),
            first.getSkippedShards() + second.getSkippedShards(),
            first.getTook().millis() + second.getTook().millis(),
            failures,
            SearchResponse.Clusters.EMPTY
        );
    }

    /**
     * Makes the response of a group that has no results. It has no total, so the merged total is the other group's.
     *
     * @return a response without hits, total, aggregations or shards
     */
    static SearchResponse emptyResponse() {
        return new SearchResponse(
            InternalSearchResponse.empty(false),
            null,
            0,
            0,
            0,
            0,
            ShardSearchFailure.EMPTY_ARRAY,
            SearchResponse.Clusters.EMPTY
        );
    }

    private static int from(SearchSourceBuilder source) {
        return source == null || source.from() < 0 ? 0 : source.from();
    }

    private static int size(SearchSourceBuilder source) {
        return source == null || source.size() < 0 ? SearchService.DEFAULT_SIZE : source.size();
    }

    /** Orders hits by the source's field sorts, or by score when the source sorts by score or does not sort. */
    private static Comparator<SearchHit> hitOrder(SearchSourceBuilder source) {
        List<SortBuilder<?>> sorts = source == null || source.sorts() == null ? List.of() : source.sorts();
        if (sorts.isEmpty()) {
            return byScore();
        }
        Comparator<SearchHit> order = null;
        for (int i = 0; i < sorts.size(); i++) {
            SortBuilder<?> sort = sorts.get(i);
            Comparator<SearchHit> next;
            if (sort instanceof ScoreSortBuilder) {
                next = sort.order() == SortOrder.ASC ? byScore().reversed() : byScore();
            } else if (sort instanceof FieldSortBuilder) {
                int position = i;
                int direction = sort.order() == SortOrder.DESC ? -1 : 1;
                next = (a, b) -> compareSortValues(sortValue(a, position), sortValue(b, position), direction);
            } else {
                throw new IllegalArgumentException("Cannot merge results sorted by [" + sort.getWriteableName() + "]");
            }
            order = order == null ? next : order.thenComparing(next);
        }
        return order;
    }

    private static Comparator<SearchHit> byScore() {
        return (a, b) -> Float.compare(scoreOf(b), scoreOf(a));
    }

    private static float scoreOf(SearchHit hit) {
        return Float.isNaN(hit.getScore()) ? Float.NEGATIVE_INFINITY : hit.getScore();
    }

    private static Object sortValue(SearchHit hit, int position) {
        Object[] values = hit.getSortValues();
        return values != null && position < values.length ? values[position] : null;
    }

    /** Compares sort values of one sort in the given direction; a missing value sorts last in both directions. */
    private static int compareSortValues(Object a, Object b, int direction) {
        if (a == null || b == null) {
            return a == null ? (b == null ? 0 : 1) : -1;
        }
        return direction * compareSortValues(a, b);
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static int compareSortValues(Object a, Object b) {
        if (a instanceof Number && b instanceof Number) {
            return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
        }
        if (a.getClass() == b.getClass() && a instanceof Comparable) {
            return ((Comparable) a).compareTo(b);
        }
        return a.toString().compareTo(b.toString());
    }

    private static TotalHits totalHits(TotalHits a, TotalHits b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        TotalHits.Relation relation = a.relation() == TotalHits.Relation.EQUAL_TO && b.relation() == TotalHits.Relation.EQUAL_TO
            ? TotalHits.Relation.EQUAL_TO
            : TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
        return new TotalHits(a.value() + b.value(), relation);
    }

    private static float maxScore(float a, float b) {
        if (Float.isNaN(a) || Float.isNaN(b)) {
            return Float.isNaN(a) ? b : a;
        }
        return Math.max(a, b);
    }

    private static Boolean terminatedEarly(Boolean a, Boolean b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return a || b;
    }

    private static InternalAggregations aggregations(
        SearchResponse first,
        SearchResponse second,
        InternalAggregation.ReduceContextBuilder reduceContext
    ) {
        InternalAggregations a = (InternalAggregations) first.getAggregations();
        InternalAggregations b = (InternalAggregations) second.getAggregations();
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return InternalAggregations.topLevelReduce(List.of(a, b), reduceContext.forFinalReduction());
    }
}
