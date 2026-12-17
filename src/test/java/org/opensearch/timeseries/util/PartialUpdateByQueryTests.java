/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchResponseSections;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;

import com.google.common.collect.ImmutableMap;

public class PartialUpdateByQueryTests extends OpenSearchTestCase {
    private static final String INDEX = ".test-state";
    private static final Map<String, Object> DOC = ImmutableMap.of("is_latest", false);

    private Client client;
    private ThreadPool threadPool;
    private List<BulkRequest> bulkRequests;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        client = mock(Client.class);
        threadPool = mock(ThreadPool.class);
        bulkRequests = new ArrayList<>();
    }

    private static SearchHit hit(String id, long seqNo, long primaryTerm) {
        SearchHit hit = new SearchHit(0, id, null, null);
        hit.setSeqNo(seqNo);
        hit.setPrimaryTerm(primaryTerm);
        return hit;
    }

    private static SearchResponse searchResponse(String scrollId, ShardSearchFailure[] failures, boolean timedOut, SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), Float.NaN);
        SearchResponseSections sections = new SearchResponseSections(searchHits, null, null, timedOut, false, null, 1);
        return new SearchResponse(sections, scrollId, 1, 1, 0, 1, failures, SearchResponse.Clusters.EMPTY);
    }

    private static SearchResponse searchResponse(String scrollId, SearchHit... hits) {
        return searchResponse(scrollId, ShardSearchFailure.EMPTY_ARRAY, false, hits);
    }

    private void mockSearch(SearchResponse response) {
        doAnswer(invocation -> {
            ActionListener<SearchResponse> l = invocation.getArgument(1);
            l.onResponse(response);
            return null;
        }).when(client).search(any(SearchRequest.class), any());
    }

    private void mockScroll(SearchResponse... responses) {
        int[] idx = { 0 };
        doAnswer(invocation -> {
            ActionListener<SearchResponse> l = invocation.getArgument(1);
            l.onResponse(responses[idx[0]++]);
            return null;
        }).when(client).searchScroll(any(SearchScrollRequest.class), any());
    }

    /** Bulk succeeds for all items except ids in {@code conflictIds}, which fail with a version conflict. */
    private void mockBulk(String... conflictIds) {
        List<String> conflicts = List.of(conflictIds);
        doAnswer(invocation -> {
            BulkRequest request = invocation.getArgument(1);
            bulkRequests.add(request);
            ActionListener<BulkResponse> l = invocation.getArgument(2);
            BulkItemResponse[] items = new BulkItemResponse[request.requests().size()];
            for (int i = 0; i < items.length; i++) {
                String id = request.requests().get(i).id();
                if (conflicts.contains(id)) {
                    items[i] = new BulkItemResponse(
                        i,
                        DocWriteRequest.OpType.UPDATE,
                        new BulkItemResponse.Failure(
                            INDEX,
                            id,
                            new VersionConflictEngineException(new ShardId(INDEX, "", 0), id, "conflict")
                        )
                    );
                } else {
                    items[i] = new BulkItemResponse(
                        i,
                        DocWriteRequest.OpType.UPDATE,
                        new UpdateResponse(new ShardId(INDEX, "", 0), id, 1L, 1L, 2L, DocWriteResponse.Result.UPDATED)
                    );
                }
            }
            l.onResponse(new BulkResponse(items, 1));
            return null;
        }).when(client).execute(eq(BulkAction.INSTANCE), any(BulkRequest.class), any());
    }

    private AtomicReference<PartialUpdateByQuery.Result> run(AtomicReference<Exception> failure) {
        AtomicReference<PartialUpdateByQuery.Result> result = new AtomicReference<>();
        PartialUpdateByQuery
            .execute(
                client,
                threadPool,
                INDEX,
                QueryBuilders.termQuery("is_latest", true),
                DOC,
                ActionListener.wrap(result::set, failure::set)
            );
        return result;
    }

    public void testNoMatchingDocs() {
        mockSearch(searchResponse("scroll-1"));
        AtomicReference<Exception> failure = new AtomicReference<>();
        PartialUpdateByQuery.Result result = run(failure).get();

        assertNull(failure.get());
        assertEquals(0, result.getUpdated());
        assertTrue(result.getBulkFailures().isEmpty());
        assertTrue(result.getSearchFailures().isEmpty());
        assertFalse(result.isTimedOut());
        verify(client, never()).execute(eq(BulkAction.INSTANCE), any(), any());
        verify(client, times(1)).clearScroll(any(ClearScrollRequest.class), any());

        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(client).search(captor.capture(), any());
        SearchRequest request = captor.getValue();
        assertArrayEquals(new String[] { INDEX }, request.indices());
        assertNotNull(request.scroll());
        assertEquals(PartialUpdateByQuery.BATCH_SIZE, request.source().size());
        assertTrue(request.source().seqNoAndPrimaryTerm());
        assertEquals(QueryBuilders.termQuery("is_latest", true), request.source().query());
    }

    public void testUpdatesAllPagesWithOptimisticConcurrency() {
        mockSearch(searchResponse("scroll-1", hit("a", 3, 1), hit("b", 4, 1)));
        mockScroll(searchResponse("scroll-2", hit("c", 7, 2)), searchResponse("scroll-2"));
        mockBulk();
        AtomicReference<Exception> failure = new AtomicReference<>();
        PartialUpdateByQuery.Result result = run(failure).get();

        assertNull(failure.get());
        assertEquals(3, result.getUpdated());
        assertTrue(result.getBulkFailures().isEmpty());
        assertEquals(2, bulkRequests.size());
        assertEquals(2, bulkRequests.get(0).requests().size());
        assertEquals(1, bulkRequests.get(1).requests().size());

        for (BulkRequest bulk : bulkRequests) {
            assertEquals(WriteRequest.RefreshPolicy.IMMEDIATE, bulk.getRefreshPolicy());
        }
        UpdateRequest c = (UpdateRequest) bulkRequests.get(1).requests().get(0);
        assertEquals("c", c.id());
        assertEquals(INDEX, c.index());
        assertEquals(7, c.ifSeqNo());
        assertEquals(2, c.ifPrimaryTerm());
        assertEquals(DOC, c.doc().sourceAsMap());
        assertNull(c.script());
        UpdateRequest a = (UpdateRequest) bulkRequests.get(0).requests().get(0);
        assertEquals(3, a.ifSeqNo());
        assertEquals(1, a.ifPrimaryTerm());

        verify(client, times(2)).searchScroll(any(SearchScrollRequest.class), any());
        verify(client, times(1)).clearScroll(any(ClearScrollRequest.class), any());
    }

    public void testVersionConflictAbortsAndIsReported() {
        mockSearch(searchResponse("scroll-1", hit("a", 3, 1), hit("b", 4, 1)));
        mockBulk("b");
        AtomicReference<Exception> failure = new AtomicReference<>();
        PartialUpdateByQuery.Result result = run(failure).get();

        assertNull(failure.get());
        assertEquals(1, result.getUpdated());
        assertEquals(1, result.getBulkFailures().size());
        assertEquals("b", result.getBulkFailures().get(0).getId());
        assertTrue(result.getBulkFailures().get(0).getCause() instanceof VersionConflictEngineException);
        // aborts: no further page is fetched
        verify(client, never()).searchScroll(any(SearchScrollRequest.class), any());
        verify(client, times(1)).clearScroll(any(ClearScrollRequest.class), any());
    }

    public void testShardFailuresStopWithoutWriting() {
        ShardSearchFailure[] failures = new ShardSearchFailure[] { new ShardSearchFailure(new RuntimeException("shard")) };
        mockSearch(searchResponse("scroll-1", failures, false, hit("a", 3, 1)));
        AtomicReference<Exception> failure = new AtomicReference<>();
        PartialUpdateByQuery.Result result = run(failure).get();

        assertNull(failure.get());
        assertEquals(0, result.getUpdated());
        assertEquals(1, result.getSearchFailures().size());
        assertTrue(result.getBulkFailures().isEmpty());
        verify(client, never()).execute(eq(BulkAction.INSTANCE), any(), any());
    }

    public void testSearchTimeoutStopsWithoutWriting() {
        mockSearch(searchResponse("scroll-1", ShardSearchFailure.EMPTY_ARRAY, true, hit("a", 3, 1)));
        AtomicReference<Exception> failure = new AtomicReference<>();
        PartialUpdateByQuery.Result result = run(failure).get();

        assertNull(failure.get());
        assertTrue(result.isTimedOut());
        verify(client, never()).execute(eq(BulkAction.INSTANCE), any(), any());
    }

    public void testSearchExceptionIsPropagated() {
        doAnswer(invocation -> {
            ActionListener<SearchResponse> l = invocation.getArgument(1);
            l.onFailure(new IllegalStateException("boom"));
            return null;
        }).when(client).search(any(SearchRequest.class), any());
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<PartialUpdateByQuery.Result> result = run(failure);

        assertNull(result.get());
        assertTrue(failure.get() instanceof IllegalStateException);
        verify(client, never()).clearScroll(any(ClearScrollRequest.class), any());
    }

    public void testBulkExceptionIsPropagated() {
        mockSearch(searchResponse("scroll-1", hit("a", 3, 1)));
        doAnswer(invocation -> {
            ActionListener<BulkResponse> l = invocation.getArgument(2);
            l.onFailure(new IllegalStateException("bulk"));
            return null;
        }).when(client).execute(eq(BulkAction.INSTANCE), any(BulkRequest.class), any());
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicReference<PartialUpdateByQuery.Result> result = run(failure);

        assertNull(result.get());
        assertTrue(failure.get() instanceof IllegalStateException);
        verify(client, times(1)).clearScroll(any(ClearScrollRequest.class), any());
    }
}
