/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.bulk.BackoffPolicy;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.bulk.Retry;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.transport.client.Client;

/**
 * Script-free replacement for an update_by_query whose script only assigns constant values to
 * top-level fields (e.g. {@code ctx._source.is_latest=false}). This keeps plugin bookkeeping working
 * on clusters where Painless (or inline scripting) is disabled.
 *
 * It follows the default update_by_query semantics ({@code conflicts=abort}), except that a rejected scroll search
 * fails the call instead of being retried:
 * <ul>
 *   <li>matching docs are read with a scroll sorted by {@code _doc} in batches of 1000, with
 *       {@code seq_no}/{@code primary_term};</li>
 *   <li>each batch is written as a bulk of partial-document updates guarded by
 *       {@code if_seq_no}/{@code if_primary_term}, so a doc changed concurrently fails with a version
 *       conflict instead of being overwritten;</li>
 *   <li>bulk requests rejected with 429 are retried with the update_by_query default backoff
 *       (exponential, 500ms initial, 11 retries);</li>
 *   <li>the first batch with item failures stops the process and the failures are reported in
 *       {@link Result#getBulkFailures()}; shard failures or a timed-out search stop the process
 *       without writing that batch and are reported in {@link Result#getSearchFailures()} /
 *       {@link Result#isTimedOut()};</li>
 *   <li>written docs are made visible to search before the listener is notified (refresh=true).</li>
 * </ul>
 */
public final class PartialUpdateByQuery {
    private static final Logger logger = LogManager.getLogger(PartialUpdateByQuery.class);

    // Same defaults as AbstractBulkByScrollRequest
    static final int BATCH_SIZE = 1000;
    static final TimeValue SCROLL_KEEP_ALIVE = TimeValue.timeValueMinutes(5);
    static final TimeValue RETRY_BACKOFF_INITIAL_TIME = TimeValue.timeValueMillis(500);
    static final int MAX_RETRIES = 11;

    private PartialUpdateByQuery() {}

    /**
     * Outcome of a {@link #execute} call, mirroring the parts of BulkByScrollResponse used by callers.
     */
    public static final class Result {
        private final long updated;
        private final List<BulkItemResponse.Failure> bulkFailures;
        private final List<ShardSearchFailure> searchFailures;
        private final boolean timedOut;

        Result(long updated, List<BulkItemResponse.Failure> bulkFailures, List<ShardSearchFailure> searchFailures, boolean timedOut) {
            this.updated = updated;
            this.bulkFailures = Collections.unmodifiableList(bulkFailures);
            this.searchFailures = Collections.unmodifiableList(searchFailures);
            this.timedOut = timedOut;
        }

        public long getUpdated() {
            return updated;
        }

        public List<BulkItemResponse.Failure> getBulkFailures() {
            return bulkFailures;
        }

        public List<ShardSearchFailure> getSearchFailures() {
            return searchFailures;
        }

        public boolean isTimedOut() {
            return timedOut;
        }

        @Override
        public String toString() {
            return String
                .format(
                    Locale.ROOT,
                    "PartialUpdateByQuery.Result[updated=%d,timed_out=%s,bulk_failures=%s,search_failures=%s]",
                    updated,
                    timedOut,
                    bulkFailures,
                    searchFailures
                );
        }
    }

    /**
     * Apply {@code partialDoc} to every document of {@code index} matching {@code query}.
     *
     * @param client client
     * @param scheduler scheduler used to back off rejected bulk requests
     * @param index index to update
     * @param query query selecting documents to update
     * @param partialDoc top-level fields and the constant values to assign
     * @param listener notified with the result, or with an exception if a search or bulk request fails as a whole
     */
    public static void execute(
        Client client,
        Scheduler scheduler,
        String index,
        QueryBuilder query,
        Map<String, Object> partialDoc,
        ActionListener<Result> listener
    ) {
        SearchSourceBuilder source = new SearchSourceBuilder()
            .query(query)
            .size(BATCH_SIZE)
            .sort(SortBuilders.fieldSort("_doc"))
            .seqNoAndPrimaryTerm(true)
            .fetchSource(false);
        SearchRequest searchRequest = new SearchRequest(index).source(source).scroll(SCROLL_KEEP_ALIVE);
        Retry bulkRetry = new Retry(BackoffPolicy.exponentialBackoff(RETRY_BACKOFF_INITIAL_TIME, MAX_RETRIES), scheduler);
        // notifyOnce: if the caller's handler throws, the failure path must not notify it a second time
        new Worker(client, bulkRetry, index, partialDoc, ActionListener.notifyOnce(listener)).start(searchRequest);
    }

    private static final class Worker {
        private final Client client;
        private final Retry bulkRetry;
        private final String index;
        private final Map<String, Object> partialDoc;
        private final ActionListener<Result> listener;
        private long updated = 0;
        private String scrollId;

        Worker(Client client, Retry bulkRetry, String index, Map<String, Object> partialDoc, ActionListener<Result> listener) {
            this.client = client;
            this.bulkRetry = bulkRetry;
            this.index = index;
            this.partialDoc = partialDoc;
            this.listener = listener;
        }

        void start(SearchRequest searchRequest) {
            client.search(searchRequest, ActionListener.wrap(this::onSearchResponse, this::fail));
        }

        private void onSearchResponse(SearchResponse response) {
            if (response.getScrollId() != null) {
                scrollId = response.getScrollId();
            }
            ShardSearchFailure[] shardFailures = response.getShardFailures();
            if ((shardFailures != null && shardFailures.length > 0) || response.isTimedOut()) {
                // update_by_query aborts without writing the current batch on shard failures or a search timeout
                finish(
                    Collections.emptyList(),
                    shardFailures == null ? Collections.emptyList() : Arrays.asList(shardFailures),
                    response.isTimedOut()
                );
                return;
            }
            SearchHit[] hits = response.getHits() == null ? null : response.getHits().getHits();
            if (hits == null || hits.length == 0) {
                finish(Collections.emptyList(), Collections.emptyList(), false);
                return;
            }
            BulkRequest bulkRequest = new BulkRequest();
            bulkRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (SearchHit hit : hits) {
                bulkRequest
                    .add(
                        new UpdateRequest(hit.getIndex() == null ? index : hit.getIndex(), hit.getId())
                            .doc(partialDoc)
                            .setIfSeqNo(hit.getSeqNo())
                            .setIfPrimaryTerm(hit.getPrimaryTerm())
                    );
            }
            bulkRetry
                .withBackoff(
                    (request, bulkListener) -> client.execute(BulkAction.INSTANCE, request, bulkListener),
                    bulkRequest,
                    ActionListener.wrap(this::onBulkResponse, this::fail)
                );
        }

        private void onBulkResponse(BulkResponse response) {
            List<BulkItemResponse.Failure> failures = new ArrayList<>();
            for (BulkItemResponse item : response.getItems()) {
                if (item.isFailed()) {
                    failures.add(item.getFailure());
                } else {
                    updated++;
                }
            }
            if (!failures.isEmpty()) {
                finish(failures, Collections.emptyList(), false);
                return;
            }
            if (scrollId == null) {
                // cannot page further; should not happen for a scroll search
                finish(Collections.emptyList(), Collections.emptyList(), false);
                return;
            }
            client
                .searchScroll(
                    new SearchScrollRequest(scrollId).scroll(SCROLL_KEEP_ALIVE),
                    ActionListener.wrap(this::onSearchResponse, this::fail)
                );
        }

        private void finish(List<BulkItemResponse.Failure> bulkFailures, List<ShardSearchFailure> searchFailures, boolean timedOut) {
            clearScroll();
            listener.onResponse(new Result(updated, bulkFailures, searchFailures, timedOut));
        }

        private void fail(Exception e) {
            clearScroll();
            listener.onFailure(e);
        }

        private void clearScroll() {
            if (scrollId == null) {
                return;
            }
            ClearScrollRequest clearScrollRequest = new ClearScrollRequest();
            clearScrollRequest.addScrollId(scrollId);
            scrollId = null;
            try {
                client
                    .clearScroll(
                        clearScrollRequest,
                        ActionListener.wrap(r -> {}, e -> logger.warn("Failed to clear scroll for index " + index, e))
                    );
            } catch (Exception e) {
                logger.warn("Failed to clear scroll for index " + index, e);
            }
        }
    }
}
