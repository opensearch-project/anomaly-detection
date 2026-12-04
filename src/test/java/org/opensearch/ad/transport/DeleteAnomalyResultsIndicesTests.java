/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.ad.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.indices.ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import org.mockito.ArgumentCaptor;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.ad.settings.AnomalyDetectorSettings;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryAction;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

public class DeleteAnomalyResultsIndicesTests extends OpenSearchTestCase {

    public void testTheDeleteReachesOnlyTheDefaultAnomalyResultIndices() {
        Settings settings = Settings.EMPTY;
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings())
            .thenReturn(
                new ClusterSettings(settings, new HashSet<>(Collections.singletonList(AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES)))
            );
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(settings));
        Client client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        Client pluginDelegate = mock(Client.class);
        when(pluginDelegate.threadPool()).thenReturn(threadPool);
        PluginClient pluginClient = TestHelpers.delegatingPluginClient(pluginDelegate);

        DeleteAnomalyResultsTransportAction action = new DeleteAnomalyResultsTransportAction(
            mock(TransportService.class),
            mock(ActionFilters.class),
            settings,
            clusterService,
            client,
            pluginClient
        );

        DeleteByQueryRequest request = new DeleteByQueryRequest("opensearch-forecast-results*", ".opensearch-forecasters");
        @SuppressWarnings("unchecked")
        ActionListener<BulkByScrollResponse> listener = mock(ActionListener.class);
        action.delete(request, listener);

        ArgumentCaptor<DeleteByQueryRequest> sent = ArgumentCaptor.forClass(DeleteByQueryRequest.class);
        verify(pluginDelegate).execute(eq(DeleteByQueryAction.INSTANCE), sent.capture(), any());
        assertEquals(List.of(ALL_AD_RESULTS_INDEX_PATTERN), List.of(sent.getValue().indices()));
    }
}
