/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.settings.AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES;

import java.util.Set;

import org.mockito.ArgumentCaptor;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryAction;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.indices.TermsLookup;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

/** The delete results action runs the caller's query with the plugin's permissions, so it checks that query first. */
public class DeleteAnomalyResultsQueryCheckTests extends OpenSearchTestCase {

    private Client client;
    private DeleteAnomalyResultsTransportAction action;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(Settings.EMPTY, Set.of(AD_FILTER_BY_BACKEND_ROLES)));
        action = new DeleteAnomalyResultsTransportAction(
            mock(TransportService.class),
            mock(ActionFilters.class),
            Settings.EMPTY,
            clusterService,
            client,
            TestHelpers.createPluginClient(client)
        );
    }

    @SuppressWarnings("unchecked")
    public void testAQueryThatReadsOtherDocumentsIsRefused() {
        DeleteByQueryRequest request = new DeleteByQueryRequest(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS)
            .setQuery(
                QueryBuilders.boolQuery().filter(QueryBuilders.termsLookupQuery("detector_id", new TermsLookup("other", "1", "ids")))
            );
        ActionListener<BulkByScrollResponse> listener = mock(ActionListener.class);
        action.doExecute(null, request, listener);

        ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(failure.capture());
        assertTrue(failure.getValue().getMessage(), failure.getValue().getMessage().contains("terms query with a lookup"));
        verify(client, never()).execute(any(), any(), any());
    }

    @SuppressWarnings("unchecked")
    public void testAnAcceptedQueryRunsTheDelete() {
        DeleteByQueryRequest request = new DeleteByQueryRequest(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS)
            .setQuery(QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("execution_end_time").lte(1)));
        action.doExecute(null, request, mock(ActionListener.class));
        verify(client, times(1)).execute(eq(DeleteByQueryAction.INSTANCE), eq(request), any());
    }
}
