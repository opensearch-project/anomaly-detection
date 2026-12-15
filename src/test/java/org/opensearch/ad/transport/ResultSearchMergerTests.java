/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.transport;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.common.util.BigArrays;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.PipelineAggregatorBuilders;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregator;
import org.opensearch.search.aggregations.metrics.InternalMax;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator.PipelineTree;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.ScriptSortBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

public class ResultSearchMergerTests extends OpenSearchTestCase {

    private static final InternalAggregation.ReduceContextBuilder REDUCE = new InternalAggregation.ReduceContextBuilder() {
        @Override
        public InternalAggregation.ReduceContext forPartialReduction() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InternalAggregation.ReduceContext forFinalReduction() {
            return InternalAggregation.ReduceContext.forFinalReduction(BigArrays.NON_RECYCLING_INSTANCE, null, b -> {}, PipelineTree.EMPTY);
        }
    };

    private static SearchHit hit(String id, float score, Object... sortValues) {
        SearchHit hit = new SearchHit(0, id, Collections.emptyMap(), Collections.emptyMap());
        hit.score(score);
        if (sortValues.length > 0) {
            DocValueFormat[] formats = new DocValueFormat[sortValues.length];
            Arrays.fill(formats, DocValueFormat.RAW);
            hit.sortValues(sortValues, formats);
        }
        return hit;
    }

    private static SearchResponse response(InternalAggregations aggregations, TotalHits.Relation relation, SearchHit... hits) {
        float max = (float) Arrays.stream(hits).mapToDouble(SearchHit::getScore).max().orElse(Float.NaN);
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, relation), max);
        return new SearchResponse(
            new InternalSearchResponse(searchHits, aggregations, null, null, false, null, 1),
            null,
            2,
            2,
            0,
            5,
            ShardSearchFailure.EMPTY_ARRAY,
            SearchResponse.Clusters.EMPTY
        );
    }

    private static List<String> ids(SearchResponse response) {
        return Arrays.stream(response.getHits().getHits()).map(SearchHit::getId).toList();
    }

    public void testEachGroupIsSearchedForTheFirstFromPlusSizeHits() {
        SearchSourceBuilder group = ResultSearchMerger.groupSource(new SearchSourceBuilder().from(5).size(7));
        assertEquals(0, group.from());
        assertEquals(12, group.size());
        assertEquals(10, ResultSearchMerger.groupSource(null).size());
    }

    public void testHitsAreOrderedByScoreAndPaged() {
        SearchResponse merged = ResultSearchMerger
            .merge(
                new SearchSourceBuilder().from(1).size(2),
                response(null, TotalHits.Relation.EQUAL_TO, hit("a", 4f), hit("b", 1f)),
                response(null, TotalHits.Relation.EQUAL_TO, hit("c", 3f), hit("d", 2f)),
                REDUCE
            );
        assertEquals(List.of("c", "d"), ids(merged));
        assertEquals(4, merged.getHits().getTotalHits().value());
        assertEquals(TotalHits.Relation.EQUAL_TO, merged.getHits().getTotalHits().relation());
        assertEquals(4f, merged.getHits().getMaxScore(), 0f);
        assertEquals(4, merged.getTotalShards());
        assertEquals(4, merged.getSuccessfulShards());
    }

    public void testHitsAreOrderedByTheFieldSort() {
        SearchSourceBuilder source = new SearchSourceBuilder().sort("data_start_time", SortOrder.DESC).size(3);
        SearchResponse merged = ResultSearchMerger
            .merge(
                source,
                response(null, TotalHits.Relation.EQUAL_TO, hit("a", 0f, 30L), hit("b", 0f, 10L)),
                response(null, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, hit("c", 0f, 20L)),
                REDUCE
            );
        assertEquals(List.of("a", "c", "b"), ids(merged));
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, merged.getHits().getTotalHits().relation());
    }

    public void testAggregationsOfBothGroupsAreReduced() {
        InternalAggregations first = InternalAggregations.from(List.of(new InternalMax("latest", 10, DocValueFormat.RAW, Map.of())));
        InternalAggregations second = InternalAggregations.from(List.of(new InternalMax("latest", 25, DocValueFormat.RAW, Map.of())));
        SearchResponse merged = ResultSearchMerger
            .merge(
                new SearchSourceBuilder().size(0),
                response(first, TotalHits.Relation.EQUAL_TO),
                response(second, TotalHits.Relation.EQUAL_TO),
                REDUCE
            );
        assertEquals(25d, ((InternalMax) merged.getAggregations().get("latest")).getValue(), 0d);
        assertEquals(0, merged.getHits().getHits().length);
    }

    public void testAggregationsOfOneGroupAreKept() {
        InternalAggregations only = InternalAggregations.from(List.of(new InternalMax("latest", 10, DocValueFormat.RAW, Map.of())));
        SearchResponse merged = ResultSearchMerger
            .merge(
                new SearchSourceBuilder(),
                response(only, TotalHits.Relation.EQUAL_TO),
                response(null, TotalHits.Relation.EQUAL_TO),
                REDUCE
            );
        assertEquals(10d, ((InternalMax) merged.getAggregations().get("latest")).getValue(), 0d);
    }

    public void testAscendingScoreSortThenFieldSortWithMissingValuesLast() {
        SearchSourceBuilder source = new SearchSourceBuilder()
            .sort(new ScoreSortBuilder().order(SortOrder.ASC))
            .sort("entity", SortOrder.ASC)
            .size(4);
        SearchResponse merged = ResultSearchMerger
            .merge(
                source,
                response(null, TotalHits.Relation.EQUAL_TO, hit("a", 2f, 2f, "b"), hit("b", 1f, 1f, "z")),
                response(null, TotalHits.Relation.EQUAL_TO, hit("c", 2f, 2f, "a"), hit("d", 2f)),
                REDUCE
            );
        assertEquals(List.of("b", "c", "a", "d"), ids(merged));
    }

    public void testASortThatCannotBeMergedIsRefused() {
        SearchSourceBuilder source = new SearchSourceBuilder()
            .sort(new ScriptSortBuilder(new Script("doc['value'].value"), ScriptSortBuilder.ScriptSortType.NUMBER));
        SearchResponse first = response(null, TotalHits.Relation.EQUAL_TO, hit("a", 1f));
        SearchResponse second = response(null, TotalHits.Relation.EQUAL_TO, hit("b", 1f));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ResultSearchMerger.merge(source, first, second, REDUCE)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("Cannot merge results sorted by"));
    }

    public void testAnEmptyGroupKeepsTheResponseOfTheOtherGroup() {
        SearchResponse merged = ResultSearchMerger
            .merge(
                null,
                response(null, TotalHits.Relation.EQUAL_TO, hit("a", 3f), hit("b", 5f)),
                ResultSearchMerger.emptyResponse(),
                REDUCE
            );
        assertEquals(List.of("b", "a"), ids(merged));
        assertEquals(2, merged.getHits().getTotalHits().value());
        assertEquals(5f, merged.getHits().getMaxScore(), 0f);
        assertEquals(2, merged.getTotalShards());
        assertNull(merged.getAggregations());
    }

    public void testAggregationsTheMergeCannotReduceAgainAreRefused() {
        Map<String, SearchSourceBuilder> refused = Map
            .of(
                "pipeline aggregation [page]",
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .terms("by_detector")
                            .field("detector_id")
                            .subAggregation(PipelineAggregatorBuilders.bucketSort("page", List.of()).from(1))
                    ),
                "pipeline aggregation [best]",
                new SearchSourceBuilder()
                    .aggregation(AggregationBuilders.terms("by_detector").field("detector_id"))
                    .aggregation(PipelineAggregatorBuilders.maxBucket("best", "by_detector>_count")),
                "min_doc_count of aggregation [by_detector]",
                new SearchSourceBuilder().aggregation(AggregationBuilders.terms("by_detector").field("detector_id").minDocCount(2)),
                "min_doc_count of aggregation [by_grade]",
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .terms("by_detector")
                            .field("detector_id")
                            .subAggregation(AggregationBuilders.histogram("by_grade").field("anomaly_grade").interval(0.1).minDocCount(2))
                    ),
                "min_doc_count of aggregation [by_hour]",
                new SearchSourceBuilder()
                    .aggregation(
                        AggregationBuilders
                            .dateHistogram("by_hour")
                            .field("execution_end_time")
                            .fixedInterval(DateHistogramInterval.HOUR)
                            .minDocCount(2)
                    )
            );
        refused.forEach((expected, source) -> assertEquals(expected, ResultSearchMerger.refusedAggregation(source).orElse("accepted")));
    }

    /** The detector list of OpenSearch Dashboards aggregates results by detector id with max sub-aggregations. */
    public void testTheDashboardsDetectorListShapeIsMerged() {
        SearchSourceBuilder source = new SearchSourceBuilder()
            .size(0)
            .aggregation(
                AggregationBuilders
                    .terms("by_detector")
                    .field("detector_id")
                    .size(1000)
                    .subAggregation(AggregationBuilders.max("max_grade").field("anomaly_grade"))
                    .subAggregation(AggregationBuilders.max("latest").field("data_end_time"))
            );
        assertEquals(Optional.empty(), ResultSearchMerger.refusedAggregation(source));
        assertEquals(Optional.empty(), ResultSearchMerger.refusedAggregation(null));

        SearchResponse merged = ResultSearchMerger
            .merge(
                source,
                response(byDetector(bucket("a", 2, 0.5, 10), bucket("b", 1, 0.9, 20)), TotalHits.Relation.EQUAL_TO),
                response(byDetector(bucket("a", 3, 0.7, 5), bucket("c", 1, 0.1, 30)), TotalHits.Relation.EQUAL_TO),
                REDUCE
            );
        StringTerms terms = merged.getAggregations().get("by_detector");
        Map<String, Long> counts = new java.util.TreeMap<>();
        Map<String, Double> grades = new java.util.TreeMap<>();
        for (StringTerms.Bucket bucket : terms.getBuckets()) {
            counts.put(bucket.getKeyAsString(), bucket.getDocCount());
            grades.put(bucket.getKeyAsString(), ((InternalMax) bucket.getAggregations().get("max_grade")).getValue());
        }
        assertEquals(Map.of("a", 5L, "b", 1L, "c", 1L), counts);
        assertEquals(Map.of("a", 0.7, "b", 0.9, "c", 0.1), grades);
    }

    private static StringTerms.Bucket bucket(String key, long count, double grade, double latest) {
        return new StringTerms.Bucket(
            new BytesRef(key),
            count,
            InternalAggregations
                .from(
                    List
                        .of(
                            new InternalMax("max_grade", grade, DocValueFormat.RAW, Map.of()),
                            new InternalMax("latest", latest, DocValueFormat.RAW, Map.of())
                        )
                ),
            false,
            0,
            DocValueFormat.RAW
        );
    }

    private static InternalAggregations byDetector(StringTerms.Bucket... buckets) {
        return InternalAggregations
            .from(
                List
                    .of(
                        new StringTerms(
                            "by_detector",
                            BucketOrder.key(true),
                            BucketOrder.count(false),
                            Map.of(),
                            DocValueFormat.RAW,
                            1000,
                            false,
                            0,
                            List.of(buckets),
                            0,
                            new TermsAggregator.BucketCountThresholds(1, 0, 1000, 1000)
                        )
                    )
            );
    }

    public void testADescendingFieldSortPutsMissingValuesLast() {
        SearchResponse merged = ResultSearchMerger
            .merge(
                new SearchSourceBuilder().sort("data_start_time", SortOrder.DESC).size(3),
                response(null, TotalHits.Relation.EQUAL_TO, hit("a", 0f), hit("b", 0f, 10L)),
                response(null, TotalHits.Relation.EQUAL_TO, hit("c", 0f, 20L)),
                REDUCE
            );
        assertEquals(List.of("c", "b", "a"), ids(merged));
    }

    /** With track_total_hits false a group reports no total, and a forbidden group adds none. */
    public void testAForbiddenGroupAddsNoTotal() {
        SearchHits untracked = new SearchHits(new SearchHit[] { hit("a", 1f) }, null, 1f);
        SearchResponse first = new SearchResponse(
            new InternalSearchResponse(untracked, null, null, null, false, null, 1),
            null,
            1,
            1,
            0,
            1,
            ShardSearchFailure.EMPTY_ARRAY,
            SearchResponse.Clusters.EMPTY
        );
        SearchResponse merged = ResultSearchMerger
            .merge(new SearchSourceBuilder().trackTotalHits(false), first, ResultSearchMerger.emptyResponse(), REDUCE);
        assertNull(merged.getHits().getTotalHits());
        assertEquals(List.of("a"), ids(merged));
    }
}
