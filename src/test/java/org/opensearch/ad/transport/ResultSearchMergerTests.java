/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.transport;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.TotalHits;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.common.util.BigArrays;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.InternalAggregations;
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
}
