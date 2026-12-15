/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.ad.transport.handler;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.settings.AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES;
import static org.opensearch.timeseries.TestHelpers.matchAllRequest;

import org.junit.Before;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.ad.ADUnitTestCase;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.ConfigConstants;
import org.opensearch.core.action.ActionListener;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.transport.client.Client;

public class ADSearchHandlerTests extends ADUnitTestCase {

    private Client client;
    private PluginClient pluginClient;
    private Settings settings;
    private ClusterService clusterService;
    private ADSearchHandler searchHandler;
    private IndexNameExpressionResolver resolver;
    private ClusterSettings clusterSettings;

    private SearchRequest request;

    private ActionListener<SearchResponse> listener;

    @SuppressWarnings("unchecked")
    /**
     * Every test here configures filter_by_backend_roles, which is deprecated, and the handler reads it. Acknowledging
     * the warning per test is not reliable: the deprecation logger dedups by key, so only whichever test runs first in
     * the JVM emits it, and the order is randomized. Same reasoning as TimeSeriesPluginTests.
     */
    @Override
    protected boolean enableWarningsCheck() {
        return false;
    }

    @Before
    @Override
    public void setUp() throws Exception {
        super.setUp();
        settings = Settings.builder().put(AD_FILTER_BY_BACKEND_ROLES.getKey(), false).build();
        clusterSettings = clusterSetting(settings, AD_FILTER_BY_BACKEND_ROLES);
        clusterService = new ClusterService(settings, clusterSettings, mock(ThreadPool.class), null);
        client = mock(Client.class);

        ThreadContext threadContext = new ThreadContext(settings);
        threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, "alice|odfe,aes|engineering,operations");
        org.opensearch.threadpool.ThreadPool mockThreadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(mockThreadPool);
        when(client.threadPool().getThreadContext()).thenReturn(threadContext);
        when(mockThreadPool.getThreadContext()).thenReturn(threadContext);
        pluginClient = TestHelpers.createPluginClient(client);
        resolver = new IndexNameExpressionResolver(threadContext);
        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient, resolver);

        request = mock(SearchRequest.class);
        listener = mock(ActionListener.class);
    }

    public void testSearchException() {
        doThrow(new RuntimeException("test")).when(client).search(any(), any());
        searchHandler.search(request, ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(listener, times(1)).onFailure(any());
    }

    public void testFilterEnabledWithWrongSearch() {
        settings = Settings.builder().put(AD_FILTER_BY_BACKEND_ROLES.getKey(), true).build();
        clusterService = new ClusterService(settings, clusterSettings, mock(ThreadPool.class), null);

        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient, resolver);
        searchHandler.search(request, ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(listener, times(1)).onFailure(any());
    }

    public void testFilterEnabled() {
        settings = Settings.builder().put(AD_FILTER_BY_BACKEND_ROLES.getKey(), true).build();
        clusterService = new ClusterService(settings, clusterSettings, mock(ThreadPool.class), null);

        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient, resolver);
        searchHandler.search(matchAllRequest(), ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(client, times(1)).search(any(), any());
    }
}
