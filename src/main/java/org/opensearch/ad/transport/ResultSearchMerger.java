/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.transport;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import org.apache.lucene.search.TotalHits;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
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
     * Makes the response of a group that has no results.
     *
     * @return a response without hits, aggregations or shards
     */
    static SearchResponse emptyResponse() {
        return new SearchResponse(
            InternalSearchResponse.empty(),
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
                Comparator<SearchHit> ascending = (a, b) -> compareSortValues(sortValue(a, position), sortValue(b, position));
                next = sort.order() == SortOrder.DESC ? ascending.reversed() : ascending;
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

    /** Compares sort values of one sort; a missing value sorts last. */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static int compareSortValues(Object a, Object b) {
        if (a == null || b == null) {
            return a == null ? (b == null ? 0 : 1) : -1;
        }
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
