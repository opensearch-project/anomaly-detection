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

import java.util.List;
import java.util.Set;

import org.mockito.ArgumentCaptor;
import org.opensearch.Version;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.indices.ADIndexManagement;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.query.MoreLikeThisQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryAction;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.indices.TermsLookup;
import org.opensearch.script.Script;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

/** The delete results action runs the caller's query with the plugin's permissions, so it checks that query first. */
public class DeleteAnomalyResultsQueryCheckTests extends OpenSearchTestCase {

    private Client client;
    private ThreadContext threadContext;
    private DeleteAnomalyResultsTransportAction action;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        threadContext = new ThreadContext(Settings.EMPTY);
        when(threadPool.getThreadContext()).thenReturn(threadContext);
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(Settings.EMPTY, Set.of(AD_FILTER_BY_BACKEND_ROLES)));
        Metadata metadata = Metadata
            .builder()
            .put(
                index(".opendistro-anomaly-results-history-2026.12.12-1", true)
                    .putAlias(AliasMetadata.builder(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS))
            )
            .put(index(ADCommonName.CONFIG_INDEX, true))
            .put(index("user-data", false))
            .build();
        when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).metadata(metadata).build());
        action = new DeleteAnomalyResultsTransportAction(
            mock(TransportService.class),
            mock(ActionFilters.class),
            Settings.EMPTY,
            clusterService,
            client,
            TestHelpers.createPluginClient(client),
            new IndexNameExpressionResolver(threadContext)
        );
    }

    private static IndexMetadata.Builder index(String name, boolean system) {
        return IndexMetadata
            .builder(name)
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .system(system);
    }

    @SuppressWarnings("unchecked")
    private Exception failureOf(DeleteByQueryRequest request) {
        ActionListener<BulkByScrollResponse> listener = mock(ActionListener.class);
        action.doExecute(null, request, listener);
        ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(failure.capture());
        return failure.getValue();
    }

    public void testQueriesThatReadOtherDocumentsAreRefused() {
        List<QueryBuilder> refused = List
            .of(
                QueryBuilders
                    .moreLikeThisQuery(null, new MoreLikeThisQueryBuilder.Item[] { new MoreLikeThisQueryBuilder.Item("other", "1") }),
                QueryBuilders.boolQuery().should(QueryBuilders.wrapperQuery("{\"match_all\":{}}")),
                QueryBuilders.scriptQuery(new Script("true"))
            );
        for (QueryBuilder query : refused) {
            DeleteByQueryRequest request = new DeleteByQueryRequest(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN).setQuery(query);
            assertTrue(failureOf(request).getMessage(), failureOf(request).getMessage().contains("is not accepted"));
        }
        verify(client, never()).execute(any(), any(), any());
    }

    /** The delete reads only the default result indices, whatever the request names. */
    public void testIndicesOtherThanTheDefaultResultIndicesAreRefused() {
        for (String[] indices : List
            .of(
                new String[] { "user-data" },
                new String[] { ADCommonName.CONFIG_INDEX },
                new String[] { "*" },
                new String[] { ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN, "user-data" }
            )) {
            DeleteByQueryRequest request = new DeleteByQueryRequest(indices).setQuery(QueryBuilders.matchAllQuery());
            assertTrue(
                java.util.Arrays.toString(indices),
                failureOf(request).getMessage().contains("accepts only the default result indices")
            );
        }
        verify(client, never()).execute(any(), any(), any());
    }

    @SuppressWarnings("unchecked")
    public void testTheDefaultResultPatternAndAliasAreAccepted() {
        for (String index : List.of(ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN, ADCommonName.ANOMALY_RESULT_INDEX_ALIAS)) {
            action.doExecute(null, new DeleteByQueryRequest(index).setQuery(QueryBuilders.matchAllQuery()), mock(ActionListener.class));
        }
        verify(client, times(2)).execute(eq(DeleteByQueryAction.INSTANCE), any(), any());
    }

    /** A REST request sets the header that turns off system index access; resolving its indices adds no warning. */
    @SuppressWarnings("unchecked")
    public void testResolvingTheIndicesOfARestRequestAddsNoWarning() {
        threadContext.putHeader(IndexNameExpressionResolver.SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.FALSE.toString());
        HeaderWarning.setThreadContext(threadContext);
        try {
            action
                .doExecute(
                    null,
                    new DeleteByQueryRequest(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS).setQuery(QueryBuilders.matchAllQuery()),
                    mock(ActionListener.class)
                );
        } finally {
            HeaderWarning.removeThreadContext(threadContext);
        }
        verify(client, times(1)).execute(eq(DeleteByQueryAction.INSTANCE), any(), any());
        assertNull(threadContext.getResponseHeaders().get("Warning"));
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
