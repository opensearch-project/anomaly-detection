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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.settings.AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES;
import static org.opensearch.timeseries.TestHelpers.matchAllRequest;

import java.util.ArrayList;
import java.util.List;

import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.ad.ADUnitTestCase;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.indices.ADIndexManagement;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.ConfigConstants;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.indices.TermsLookup;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.TimeSeriesAnalyticsPlugin;
import org.opensearch.timeseries.transport.handler.SearchHandlerTestAccess;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.transport.client.Client;

public class ADSearchHandlerTests extends ADUnitTestCase {

    private Client client;
    private PluginClient pluginClient;
    private Settings settings;
    private ClusterService clusterService;
    private ADSearchHandler searchHandler;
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
        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient);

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

        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient);
        searchHandler.search(request, ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(listener, times(1)).onFailure(any());
    }

    public void testFilterEnabled() {
        settings = Settings.builder().put(AD_FILTER_BY_BACKEND_ROLES.getKey(), true).build();
        clusterService = new ClusterService(settings, clusterSettings, mock(ThreadPool.class), null);

        searchHandler = new ADSearchHandler(settings, clusterService, client, pluginClient);
        searchHandler.search(matchAllRequest(), ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(client, times(1)).search(any(), any());
    }

    /** Records whether the caller's user is still in the thread context when each search reaches the client. */
    private List<Boolean> recordCallerContextAtSearch() {
        List<Boolean> callerContext = new ArrayList<>();
        doAnswer(invocation -> {
            callerContext
                .add(
                    client
                        .threadPool()
                        .getThreadContext()
                        .getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT) != null
                );
            return null;
        }).when(client).search(any(), any());
        return callerContext;
    }

    private static SearchRequest lookupRequest(String... indices) {
        return new SearchRequest(indices)
            .source(new SearchSourceBuilder().query(QueryBuilders.termsLookupQuery("detector_id", new TermsLookup("other", "1", "ids"))));
    }

    public void testACallerSearchOnOtherIndicesRunsAsTheCaller() {
        List<Boolean> callerContext = recordCallerContextAtSearch();
        // The caller's own permissions decide what this search reads, so its query is not restricted.
        searchHandler.searchCallerSource(lookupRequest("opensearch-ad-plugin-result-a"), ADCommonName.AD_RESOURCE_TYPE, listener);
        assertEquals(List.of(true), callerContext);
    }

    public void testACallerSearchOnPluginIndicesRunsWithoutTheCaller() {
        List<Boolean> callerContext = recordCallerContextAtSearch();
        SearchRequest request = matchAllRequest().indices(ADCommonName.CONFIG_INDEX);
        searchHandler.searchCallerSource(request, ADCommonName.AD_RESOURCE_TYPE, listener);
        assertEquals(List.of(false), callerContext);
    }

    public void testARefusedSourceOnPluginIndicesFailsWithoutASearch() {
        for (String index : List
            .of(ADCommonName.CONFIG_INDEX, ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN, ADCommonName.DETECTION_STATE_INDEX)) {
            ActionListener<SearchResponse> refusedListener = mock(ActionListener.class);
            searchHandler.searchCallerSource(lookupRequest(index), ADCommonName.AD_RESOURCE_TYPE, refusedListener);
            ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
            verify(refusedListener).onFailure(failure.capture());
            assertTrue(failure.getValue() instanceof IllegalArgumentException);
            assertTrue(failure.getValue().getMessage(), failure.getValue().getMessage().contains("terms query with a lookup"));
        }
        verify(client, never()).search(any(), any());
    }

    public void testACallerSearchOnPluginAndOtherIndicesIsRefused() {
        searchHandler
            .searchCallerSource(matchAllRequest().indices(ADCommonName.CONFIG_INDEX, "other"), ADCommonName.AD_RESOURCE_TYPE, listener);
        verify(listener).onFailure(any(IllegalArgumentException.class));
        verify(client, never()).search(any(), any());
    }

    public void testReadableCustomResultIndicesCanJoinTheDefaultResultIndex() {
        List<Boolean> callerContext = recordCallerContextAtSearch();
        SearchRequest request = matchAllRequest().indices(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN, "opensearch-ad-plugin-result-a");
        searchHandler.searchCallerSourceWithReadableIndices(request, ADCommonName.AD_RESOURCE_TYPE, listener);
        assertEquals(List.of(false), callerContext);

        ActionListener<SearchResponse> refusedListener = mock(ActionListener.class);
        searchHandler
            .searchCallerSourceWithReadableIndices(
                lookupRequest(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN, "opensearch-ad-plugin-result-a"),
                ADCommonName.AD_RESOURCE_TYPE,
                refusedListener
            );
        verify(refusedListener).onFailure(any(IllegalArgumentException.class));
    }

    /** Every registered system index counts as a plugin index; custom result indices and forecast results do not. */
    public void testPluginIndicesAreTheRegisteredSystemIndices() {
        for (String pattern : TimeSeriesAnalyticsPlugin.SYSTEM_INDICES.keySet()) {
            assertTrue(pattern, SearchHandlerTestAccess.isPluginIndex(pattern));
        }
        assertTrue(SearchHandlerTestAccess.isPluginIndex(".opendistro-anomaly-results-history-2026.12.12-1"));
        assertFalse(SearchHandlerTestAccess.isPluginIndex("opensearch-ad-plugin-result-a"));
        assertFalse(SearchHandlerTestAccess.isPluginIndex("opensearch-forecast-results"));
        assertFalse(SearchHandlerTestAccess.isPluginIndex("other"));
        assertEquals(
            TimeSeriesAnalyticsPlugin.SYSTEM_INDICES.keySet(),
            new java.util.HashSet<>(
                new TimeSeriesAnalyticsPlugin().getSystemIndexDescriptors(Settings.EMPTY).stream().map(d -> d.getIndexPattern()).toList()
            )
        );
    }
}
