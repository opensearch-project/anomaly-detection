/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.transport.handler;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.settings.AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES;
import static org.opensearch.timeseries.TestHelpers.indexMetadata;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.indices.ADIndexManagement;
import org.opensearch.ad.transport.handler.ADSearchHandler;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.ConfigConstants;
import org.opensearch.core.action.ActionListener;
import org.opensearch.forecast.constant.ForecastCommonName;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.indices.TermsLookup;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.security.spi.resources.client.ResourceSharingClient;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.TimeSeriesAnalyticsPlugin;
import org.opensearch.timeseries.resources.ResourceSharingClientAccessor;
import org.opensearch.timeseries.util.PluginIndexSearchCheck;
import org.opensearch.timeseries.util.PluginIndices;
import org.opensearch.transport.client.Client;

/** How {@link SearchHandler#searchCallerSource} picks the client by the concrete indices a request reads. */
public class SearchHandlerRoutingTests extends OpenSearchTestCase {

    private static final String RESULT_HISTORY = ".opendistro-anomaly-results-history-2026.12.12-1";
    private static final String USER_INDEX = "user-data";
    private static final String CUSTOM_RESULT = "opensearch-ad-plugin-result-a";

    private Client client;
    private ThreadContext threadContext;
    private ClusterService clusterService;
    private SearchHandler searchHandler;
    /** One entry for each search that reaches the node client: whether the caller's user was in the thread context. */
    private List<Boolean> callerContextAtSearch;
    private List<SearchRequest> searched;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        Settings settings = Settings.builder().put(AD_FILTER_BY_BACKEND_ROLES.getKey(), false).build();
        client = mock(Client.class);
        threadContext = new ThreadContext(settings);
        threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, "alice|odfe|engineering");
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(threadContext);
        clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(settings, Set.of(AD_FILTER_BY_BACKEND_ROLES)));
        when(clusterService.state()).thenReturn(clusterState());
        searchHandler = new ADSearchHandler(
            settings,
            clusterService,
            client,
            TestHelpers.createPluginClient(client),
            new IndexNameExpressionResolver(threadContext)
        );

        callerContextAtSearch = new ArrayList<>();
        searched = new ArrayList<>();
        doAnswer(invocation -> {
            searched.add(invocation.getArgument(0));
            callerContextAtSearch.add(callerInContext());
            return null;
        }).when(client).search(any(), any());
    }

    @Override
    public void tearDown() throws Exception {
        ResourceSharingClientAccessor.getInstance().setResourceSharingClient(null);
        super.tearDown();
    }

    private boolean callerInContext() {
        return threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT) != null;
    }

    /** Plugin system indices, user indices and aliases over both kinds. */
    private static ClusterState clusterState() {
        return TestHelpers
            .clusterStateWith(
                indexMetadata(ADCommonName.CONFIG_INDEX, true).putAlias(AliasMetadata.builder("configs-by-user-alias")),
                indexMetadata(ForecastCommonName.CONFIG_INDEX, true),
                indexMetadata(RESULT_HISTORY, true).putAlias(AliasMetadata.builder(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS)),
                indexMetadata(ADCommonName.DETECTION_STATE_INDEX, true),
                indexMetadata(USER_INDEX, false).putAlias(AliasMetadata.builder(".opendistro-anomaly-results-lookalike")),
                indexMetadata(CUSTOM_RESULT, false),
                indexMetadata(".opendistro-anomaly-results-not-system", false)
            );
    }

    private static SearchRequest matchAll(String... indices) {
        return new SearchRequest(indices).source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()));
    }

    private static SearchRequest lookup(String... indices) {
        return new SearchRequest(indices)
            .source(new SearchSourceBuilder().query(QueryBuilders.termsLookupQuery("detector_id", new TermsLookup("other", "1", "ids"))));
    }

    private Exception failureOf(SearchRequest request) {
        return TestHelpers
            .<SearchResponse>failureOf(listener -> searchHandler.searchCallerSource(request, ADCommonName.AD_RESOURCE_TYPE, listener));
    }

    @SuppressWarnings("unchecked")
    private void search(SearchRequest request) {
        searchHandler.searchCallerSource(request, ADCommonName.AD_RESOURCE_TYPE, mock(ActionListener.class));
    }

    public void testUserIndicesAreSearchedAsTheCaller() {
        // The caller's permissions decide what the lookup reads, so the source is not restricted.
        search(lookup(USER_INDEX));
        search(lookup(CUSTOM_RESULT));
        search(lookup("opensearch-ad-plugin-result-*"));
        assertEquals(List.of(true, true, true), callerContextAtSearch);
    }

    public void testPluginIndicesAreSearchedWithoutTheCallerOnTheResolvedIndices() {
        search(matchAll(ADCommonName.CONFIG_INDEX));
        search(matchAll(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS));
        search(matchAll(".opendistro-anomaly-detection-*"));
        // A user alias over the config index reads only the config index.
        search(matchAll("configs-by-user-alias"));
        assertEquals(List.of(false, false, false, false), callerContextAtSearch);
        assertArrayEquals(new String[] { ADCommonName.CONFIG_INDEX }, searched.get(0).indices());
        assertArrayEquals(new String[] { RESULT_HISTORY }, searched.get(1).indices());
        assertArrayEquals(new String[] { ADCommonName.DETECTION_STATE_INDEX }, searched.get(2).indices());
        assertArrayEquals(new String[] { ADCommonName.CONFIG_INDEX }, searched.get(3).indices());
    }

    public void testANameLikeAPluginIndexCountsByTheIndexItReads() {
        // An alias named like a result index over a user index, and a user index named like one, are user indices.
        search(lookup(".opendistro-anomaly-results-lookalike"));
        search(lookup(".opendistro-anomaly-results-not-system"));
        assertEquals(List.of(true, true), callerContextAtSearch);
    }

    public void testAPluginIndexNameThatResolvesToNothingStaysOnThePluginPath() {
        when(clusterService.state()).thenReturn(TestHelpers.clusterStateWith());
        search(matchAll(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN));
        search(matchAll("missing-user-index"));
        assertEquals(List.of(false, true), callerContextAtSearch);
        assertArrayEquals(new String[] { ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN }, searched.get(0).indices());
        assertTrue(failureOf(lookup(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN)).getMessage().contains("terms query with a lookup"));
    }

    public void testRequestsThatReadPluginAndUserIndicesAreRefused() {
        for (SearchRequest request : List
            .of(
                matchAll("*"),
                matchAll("_all"),
                matchAll(),
                matchAll(ADCommonName.CONFIG_INDEX, USER_INDEX),
                matchAll(ADCommonName.CONFIG_INDEX, "user*"),
                matchAll(".opendistro-anomaly-results*")
            )) {
            Exception failure = failureOf(request);
            assertTrue(Arrays.toString(request.indices()), failure instanceof IllegalArgumentException);
            assertTrue(failure.getMessage(), failure.getMessage().contains("both plugin indices and other indices"));
        }
        verify(client, never()).search(any(), any());
    }

    public void testARefusedSourceOnPluginIndicesFailsWithABadRequest() {
        for (String index : List
            .of(ADCommonName.CONFIG_INDEX, ADCommonName.ANOMALY_RESULT_INDEX_ALIAS, ADCommonName.DETECTION_STATE_INDEX)) {
            Exception failure = failureOf(lookup(index));
            assertTrue(failure instanceof IllegalArgumentException);
            assertTrue(failure.getMessage(), failure.getMessage().contains("[terms query with a lookup] is not accepted"));
            assertTrue(failure.getMessage(), failure.getMessage().contains(PluginIndexSearchCheck.ACCEPTED_FIELDS_TEXT));
        }
        verify(client, never()).search(any(), any());
    }

    public void testRequestOptionsAreRefusedOnPluginIndicesOnly() {
        assertTrue(failureOf(matchAll(ADCommonName.CONFIG_INDEX).pipeline("p")).getMessage().contains("[search_pipeline]"));
        assertTrue(failureOf(matchAll(ADCommonName.CONFIG_INDEX).scroll(TimeValue.timeValueMinutes(1))).getMessage().contains("[scroll]"));
        assertTrue(failureOf(matchAll(ADCommonName.CONFIG_INDEX).routing("r")).getMessage().contains("[routing]"));
        assertTrue(failureOf(matchAll(ADCommonName.CONFIG_INDEX).preference("_local")).getMessage().contains("[preference]"));
        verify(client, never()).search(any(), any());

        search(matchAll(USER_INDEX).pipeline("p").routing("r").preference("_local"));
        assertEquals(List.of(true), callerContextAtSearch);
    }

    public void testThePluginPathTakesOnlyTheMissingIndexHandlingFromTheRequest() {
        search(matchAll(ADCommonName.CONFIG_INDEX).indicesOptions(IndicesOptions.lenientExpandHidden()));
        assertEquals(
            IndicesOptions.fromOptions(true, true, true, false, SearchRequest.DEFAULT_INDICES_OPTIONS),
            searched.get(0).indicesOptions()
        );
        search(matchAll(ADCommonName.CONFIG_INDEX));
        assertEquals(SearchRequest.DEFAULT_INDICES_OPTIONS, searched.get(1).indicesOptions());
    }

    /** The stashed search answers its listener in the caller's context. */
    @SuppressWarnings("unchecked")
    public void testThePluginPathAnswersInTheCallerContext() {
        doAnswer(invocation -> {
            ((ActionListener<SearchResponse>) invocation.getArgument(1)).onResponse(mock(SearchResponse.class));
            return null;
        }).when(client).search(any(), any());
        List<Boolean> callerContextAtResponse = new ArrayList<>();
        searchHandler
            .searchCallerSource(
                matchAll(ADCommonName.CONFIG_INDEX),
                ADCommonName.AD_RESOURCE_TYPE,
                ActionListener.wrap(response -> callerContextAtResponse.add(callerInContext()), e -> fail(e.getMessage()))
            );
        assertEquals(List.of(true), callerContextAtResponse);
    }

    /** With resource sharing, the plugin client runs the search and its failure goes through the wrapped listener. */
    @SuppressWarnings("unchecked")
    public void testThePluginClientPathWrapsItsListener() {
        ResourceSharingClient resourceSharingClient = mock(ResourceSharingClient.class);
        when(resourceSharingClient.isFeatureEnabledForType(ADCommonName.AD_RESOURCE_TYPE)).thenReturn(true);
        ResourceSharingClientAccessor.getInstance().setResourceSharingClient(resourceSharingClient);
        doAnswer(invocation -> {
            ((ActionListener<SearchResponse>) invocation.getArgument(2)).onFailure(new IllegalStateException("shard failure"));
            return null;
        }).when(client).execute(any(), any(), any());

        Exception failure = failureOf(matchAll(ADCommonName.CONFIG_INDEX));
        assertTrue(failure.getClass().getName(), failure instanceof OpenSearchStatusException);
        verify(client, never()).search(any(), any());
    }

    /** A REST request sets the header that turns off system index access; resolving its indices adds no warning. */
    public void testResolvingTheIndicesOfARestRequestAddsNoWarning() {
        threadContext.putHeader(IndexNameExpressionResolver.SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.FALSE.toString());
        HeaderWarning.setThreadContext(threadContext);
        try {
            search(matchAll(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS));
            search(matchAll(RESULT_HISTORY));
            search(matchAll(USER_INDEX));
        } finally {
            HeaderWarning.removeThreadContext(threadContext);
        }
        assertEquals(3, searched.size());
        assertNull(threadContext.getResponseHeaders().get("Warning"));
    }

    /** A request without indices searches the given default index, and a missing default index gives no hits. */
    public void testARequestWithoutIndicesSearchesTheDefaultIndex() {
        SearchRequest request = new SearchRequest().source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()));
        searchHandler.searchCallerSource(request, ADCommonName.AD_RESOURCE_TYPE, ADCommonName.CONFIG_INDEX, mock(ActionListener.class));
        assertArrayEquals(new String[] { ADCommonName.CONFIG_INDEX }, searched.get(0).indices());
        assertEquals(List.of(false), callerContextAtSearch);
        assertTrue(searched.get(0).indicesOptions().ignoreUnavailable());
        assertTrue(searched.get(0).indicesOptions().allowNoIndices());

        searchHandler
            .searchCallerSource(matchAll(USER_INDEX), ADCommonName.AD_RESOURCE_TYPE, ADCommonName.CONFIG_INDEX, mock(ActionListener.class));
        assertArrayEquals(new String[] { USER_INDEX }, searched.get(1).indices());
    }

    public void testPluginIndexPatternsAreTheRegisteredSystemIndicesInOrder() {
        assertEquals(
            List.copyOf(PluginIndices.SYSTEM_INDICES.keySet()),
            new TimeSeriesAnalyticsPlugin().getSystemIndexDescriptors(Settings.EMPTY).stream().map(d -> d.getIndexPattern()).toList()
        );
        assertEquals(
            PluginIndices.Scope.PLUGIN,
            PluginIndices
                .scope(
                    clusterState(),
                    new IndexNameExpressionResolver(threadContext),
                    new String[] { RESULT_HISTORY },
                    PluginIndices.SYSTEM_INDICES.keySet()
                )
        );
    }
}
