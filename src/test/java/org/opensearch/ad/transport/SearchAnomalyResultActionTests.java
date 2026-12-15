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

package org.opensearch.ad.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.ad.indices.ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN;
import static org.opensearch.timeseries.TestHelpers.createClusterState;
import static org.opensearch.timeseries.TestHelpers.createSearchResponse;
import static org.opensearch.timeseries.TestHelpers.matchAllRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchSecurityException;
import org.opensearch.Version;
import org.opensearch.action.search.MultiSearchResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.ad.HistoricalAnalysisIntegTestCase;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.settings.AnomalyDetectorSettings;
import org.opensearch.ad.transport.handler.ADSearchHandler;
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
import org.opensearch.commons.ConfigConstants;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchModule;
import org.opensearch.search.SearchService;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalOrder;
import org.opensearch.search.aggregations.PipelineAggregatorBuilders;
import org.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregator;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.sort.ScriptSortBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

import com.google.common.collect.ImmutableList;

public class SearchAnomalyResultActionTests extends HistoricalAnalysisIntegTestCase {
    private SearchAnomalyResultTransportAction action;
    private TransportService transportService;
    private ThreadPool threadPool;
    private ThreadContext threadContext;
    private Client client;
    private ClusterService clusterService;
    private ActionFilters actionFilters;
    private ADSearchHandler searchHandler;
    private IndexNameExpressionResolver indexNameExpressionResolver;
    private PlainActionFuture<SearchResponse> future;
    private ClusterState clusterState;
    private SearchResponse searchResponse;
    private MultiSearchResponse multiSearchResponse;
    private StringTerms resultIndicesAgg;

    private static final NamedWriteableRegistry REGISTRY = new NamedWriteableRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
    );
    private static final String CUSTOM_RESULT_INDEX = "opensearch-ad-plugin-result-test";

    /** A search of the default result indices and one custom result index with the given source. */
    private static SearchRequest bothGroups(SearchSourceBuilder source) {
        return new SearchRequest().indices(ALL_AD_RESULTS_INDEX_PATTERN, CUSTOM_RESULT_INDEX).source(source);
    }

    /** Runs the request as a search of both groups, after the caller is found to read the custom result index. */
    private static PlainActionFuture<SearchResponse> searchBothGroups(SearchAnomalyResultTransportAction action, SearchRequest request) {
        PlainActionFuture<SearchResponse> future = PlainActionFuture.newFuture();
        action
            .processMultiSearchResponse(
                readable(1),
                List.of(CUSTOM_RESULT_INDEX),
                new ArrayList<>(List.of(ALL_AD_RESULTS_INDEX_PATTERN)),
                request,
                future
            );
        return future;
    }

    @Override
    @Before
    public void setUp() throws Exception {
        super.setUp();
        clusterService = mock(ClusterService.class);
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.EMPTY,
            Collections.unmodifiableSet(new HashSet<>(Arrays.asList(AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES)))
        );
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        clusterState = createClusterState();
        when(clusterService.state()).thenReturn(clusterState);

        transportService = new TransportService(
            Settings.EMPTY,
            mock(Transport.class),
            null,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            x -> null,
            null,
            Collections.emptySet(),
            NoopTracer.INSTANCE
        );

        client = mock(Client.class);
        threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        Settings settings = Settings.builder().build();
        threadContext = new ThreadContext(settings);
        when(threadPool.getThreadContext()).thenReturn(threadContext);

        actionFilters = mock(ActionFilters.class);
        searchHandler = mock(ADSearchHandler.class);
        indexNameExpressionResolver = mock(IndexNameExpressionResolver.class);
        action = new SearchAnomalyResultTransportAction(
            transportService,
            actionFilters,
            searchHandler,
            clusterService,
            indexNameExpressionResolver,
            client,
            TestHelpers.createPluginClient(client),
            mock(SearchService.class),
            REGISTRY
        );
    }

    @Test
    public void testSearchAnomalyResult_NoIndices() {
        future = mock(PlainActionFuture.class);
        SearchRequest request = new SearchRequest().indices(new String[] {});

        action.doExecute(mock(Task.class), request, future);
        verify(future).onFailure(any(IllegalArgumentException.class));
    }

    @Test
    public void testSearchAnomalyResult_NullAggregationInSearchResponse() {
        future = mock(PlainActionFuture.class);
        SearchRequest request = new SearchRequest().indices(new String[] { "opensearch-ad-plugin-result-test" });
        when(indexNameExpressionResolver.concreteIndexNamesWithSystemIndexAccess(eq(clusterState), any()))
            .thenReturn(new String[] { "opensearch-ad-plugin-result-test" });

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ActionListener<SearchResponse> listener = (ActionListener<SearchResponse>) args[1];
            listener.onResponse(createSearchResponse(TestHelpers.randomAnomalyDetectResult(0.87)));
            return null;
        }).when(client).search(any(), any());

        action.doExecute(mock(Task.class), request, future);
        verify(client).execute(any(), any(SearchRequest.class), any());
    }

    @Test
    public void testSearchAnomalyResult_EmptyBucketsInSearchResponse() {
        searchResponse = mock(SearchResponse.class);
        resultIndicesAgg = new StringTerms(
            "result_index",
            InternalOrder.key(false),
            BucketOrder.count(false),
            Collections.emptyMap(),
            DocValueFormat.RAW,
            1,
            false,
            0,
            ImmutableList.of(),
            0,
            new TermsAggregator.BucketCountThresholds(1, 0, 1, 0)
        );
        List<Aggregation> list = new ArrayList<>();
        list.add(resultIndicesAgg);
        Aggregations aggregations = new Aggregations(list);

        when(searchResponse.getAggregations()).thenReturn(aggregations);

        // No detector uses a custom result index, so the default result indices and the other index are searched as
        // separate groups.
        SearchRequest callerRequest = new SearchRequest(ALL_AD_RESULTS_INDEX_PATTERN, "other-index");
        action
            .processSingleSearchResponse(searchResponse, callerRequest, mock(PlainActionFuture.class), new HashSet<>(), new ArrayList<>());
        assertSearchedGroups(new String[] { ALL_AD_RESULTS_INDEX_PATTERN });
    }

    @Test
    public void testSearchAnomalyResult_NullBucketsInSearchResponse() {
        searchResponse = mock(SearchResponse.class);
        resultIndicesAgg = new StringTerms(
            "result_index",
            InternalOrder.key(false),
            BucketOrder.count(false),
            Collections.emptyMap(),
            DocValueFormat.RAW,
            1,
            false,
            0,
            null,
            0,
            new TermsAggregator.BucketCountThresholds(1, 0, 1, 0)
        );
        List<Aggregation> list = new ArrayList<>();
        list.add(resultIndicesAgg);
        Aggregations aggregations = new Aggregations(list);

        when(searchResponse.getAggregations()).thenReturn(aggregations);

        // No detector uses a custom result index, so the default result indices and the other index are searched as
        // separate groups.
        SearchRequest callerRequest = new SearchRequest(ALL_AD_RESULTS_INDEX_PATTERN, "other-index");
        action
            .processSingleSearchResponse(searchResponse, callerRequest, mock(PlainActionFuture.class), new HashSet<>(), new ArrayList<>());
        assertSearchedGroups(new String[] { ALL_AD_RESULTS_INDEX_PATTERN });
    }

    @Test
    public void testMultiSearch_NoOnlyQueryCustomResultIndex() {
        action.multiSearch(Arrays.asList("test"), mock(SearchRequest.class), mock(PlainActionFuture.class), false);

        verify(client).multiSearch(any(), any());
    }

    @Test
    public void testSearchAnomalyResult_MultiSearch() {
        future = mock(PlainActionFuture.class);
        SearchRequest request = new SearchRequest().indices(new String[] { "opensearch-ad-plugin-result-test" });
        when(indexNameExpressionResolver.concreteIndexNamesWithSystemIndexAccess(eq(clusterState), any()))
            .thenReturn(new String[] { "opensearch-ad-plugin-result-test" });

        searchResponse = mock(SearchResponse.class);
        resultIndicesAgg = new StringTerms(
            "result_index",
            InternalOrder.key(false),
            BucketOrder.count(false),
            Collections.emptyMap(),
            DocValueFormat.RAW,
            1,
            false,
            0,
            createBuckets(),
            0,
            new TermsAggregator.BucketCountThresholds(1, 0, 1, 0)
        );
        List<Aggregation> list = new ArrayList<>();
        list.add(resultIndicesAgg);
        Aggregations aggregations = new Aggregations(list);

        when(searchResponse.getAggregations()).thenReturn(aggregations);

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ActionListener<SearchResponse> listener = (ActionListener<SearchResponse>) args[2];
            listener.onResponse(searchResponse);
            return null;
        }).when(client).execute(any(), any(SearchRequest.class), any());

        multiSearchResponse = mock(MultiSearchResponse.class);
        MultiSearchResponse.Item multiSearchResponseItem = mock(MultiSearchResponse.Item.class);
        when(multiSearchResponse.getResponses()).thenReturn(new MultiSearchResponse.Item[] { multiSearchResponseItem });
        when(multiSearchResponseItem.getFailure()).thenReturn(null);
        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ActionListener<MultiSearchResponse> listener = (ActionListener<MultiSearchResponse>) args[1];
            listener.onResponse(multiSearchResponse);
            return null;
        }).when(client).multiSearch(any(), any());

        action.doExecute(mock(Task.class), request, future);
        verify(client).execute(any(), any(SearchRequest.class), any());
        verify(client).multiSearch(any(), any());
        ArgumentCaptor<SearchRequest> searched = ArgumentCaptor.forClass(SearchRequest.class);
        verify(searchHandler).searchCallerSource(searched.capture(), eq(ADCommonName.AD_RESOURCE_TYPE), any());
        assertArrayEquals(new String[] { "opensearch-ad-plugin-result-test" }, searched.getValue().indices());
    }

    /**
     * The default result indices and the custom result indices are searched separately, each through the handler that
     * picks its client, and the two responses are merged.
     */
    @SuppressWarnings("unchecked")
    @Test
    public void testDefaultAndCustomResultIndicesAreSearchedSeparatelyAndMerged() {
        SearchRequest request = bothGroups(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).from(1).size(2));
        List<SearchRequest> searched = new ArrayList<>();
        doAnswer(invocation -> {
            SearchRequest group = invocation.getArgument(0);
            searched.add(group);
            float score = group.indices()[0].equals(ALL_AD_RESULTS_INDEX_PATTERN) ? 1f : 2f;
            ((ActionListener<SearchResponse>) invocation.getArgument(2)).onResponse(response(group.indices()[0], score, score + 2));
            return null;
        }).when(searchHandler).searchCallerSource(any(), eq(ADCommonName.AD_RESOURCE_TYPE), any());
        PlainActionFuture<SearchResponse> merged = searchBothGroups(action, request);

        assertEquals(2, searched.size());
        assertArrayEquals(new String[] { ALL_AD_RESULTS_INDEX_PATTERN }, searched.get(0).indices());
        assertArrayEquals(new String[] { "opensearch-ad-plugin-result-test" }, searched.get(1).indices());
        for (SearchRequest group : searched) {
            assertEquals(0, group.source().from());
            assertEquals(3, group.source().size());
        }
        SearchResponse response = merged.actionGet();
        assertEquals(4, response.getHits().getTotalHits().value());
        // Scores 4, 3, 2, 1 across the groups; the page starts at 1 and holds 2 hits.
        assertEquals(List.of(3f, 2f), Arrays.stream(response.getHits().getHits()).map(SearchHit::getScore).toList());
    }

    @Test
    public void testCollapseIsRefusedAcrossDefaultAndCustomResultIndices() {
        SearchRequest request = bothGroups(new SearchSourceBuilder().collapse(new CollapseBuilder("model_id")));
        PlainActionFuture<SearchResponse> future = searchBothGroups(action, request);
        expectThrows(IllegalArgumentException.class, future::actionGet);
        verify(searchHandler, never()).searchCallerSource(any(), any(), any());
    }

    /** Checks the first group that reached the handler; the second follows only after the first responds. */
    private void assertSearchedGroups(String[] first) {
        ArgumentCaptor<SearchRequest> searched = ArgumentCaptor.forClass(SearchRequest.class);
        verify(searchHandler).searchCallerSource(searched.capture(), eq(ADCommonName.AD_RESOURCE_TYPE), any());
        assertArrayEquals(first, searched.getValue().indices());
    }

    /** A custom result group that the caller cannot read adds no results to the default result group. */
    @SuppressWarnings("unchecked")
    @Test
    public void testAForbiddenCustomResultGroupAddsNoResults() {
        SearchRequest request = bothGroups(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()));
        doAnswer(invocation -> {
            SearchRequest group = invocation.getArgument(0);
            ActionListener<SearchResponse> listener = invocation.getArgument(2);
            if (group.indices()[0].equals(ALL_AD_RESULTS_INDEX_PATTERN)) {
                listener.onResponse(response(ALL_AD_RESULTS_INDEX_PATTERN, 1f));
            } else {
                listener.onFailure(new OpenSearchSecurityException("no permissions", RestStatus.FORBIDDEN));
            }
            return null;
        }).when(searchHandler).searchCallerSource(any(), eq(ADCommonName.AD_RESOURCE_TYPE), any());
        PlainActionFuture<SearchResponse> merged = searchBothGroups(action, request);
        assertEquals(1, merged.actionGet().getHits().getHits().length);
    }

    /** A search of default and custom result indices with an aggregation the merge cannot reduce again fails with 400. */
    @Test
    public void testAnAggregationTheMergeCannotReduceIsRefusedBeforeAnySearch() {
        SearchRequest request = bothGroups(
            new SearchSourceBuilder()
                .size(0)
                .aggregation(
                    AggregationBuilders
                        .terms("by_detector")
                        .field("detector_id")
                        .subAggregation(PipelineAggregatorBuilders.bucketSort("page", List.of()).from(1))
                )
        );
        PlainActionFuture<SearchResponse> merged = searchBothGroups(action, request);
        assertTrue("the refusal comes before any search", merged.isDone());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, merged::actionGet);
        assertTrue(e.getMessage(), e.getMessage().contains("pipeline aggregation [page]"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        verify(searchHandler, never()).searchCallerSource(any(), any(), any());
    }

    /** A sort that the merge cannot apply is refused before either group is searched. */
    @Test
    public void testASortTheMergeCannotApplyIsRefusedBeforeAnySearch() {
        SearchRequest request = bothGroups(
            new SearchSourceBuilder().sort(new ScriptSortBuilder(new Script("doc['value'].value"), ScriptSortBuilder.ScriptSortType.NUMBER))
        );
        PlainActionFuture<SearchResponse> merged = searchBothGroups(action, request);
        assertTrue("the refusal comes before any search", merged.isDone());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, merged::actionGet);
        assertEquals("Cannot merge results sorted by [_script]", e.getMessage());
        verify(searchHandler, never()).searchCallerSource(any(), any(), any());
    }

    /**
     * Each group gets its own copy of the caller's query, so the backend role filter that the handler adds is in each
     * group once and is not in the caller's source.
     */
    @SuppressWarnings("unchecked")
    @Test
    public void testEachGroupHasOneBackendRoleFilterAndTheCallerQueryIsUnchanged() {
        Settings filterOn = Settings.builder().put(AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES.getKey(), true).build();
        when(clusterService.state())
            .thenReturn(
                TestHelpers
                    .clusterStateWith(
                        TestHelpers
                            .indexMetadata(".opendistro-anomaly-results-history-2026.12.12-1", true)
                            .putAlias(AliasMetadata.builder(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS)),
                        TestHelpers.indexMetadata(CUSTOM_RESULT_INDEX, false)
                    )
            );
        threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, "alice|odfe|engineering");
        List<SearchRequest> searched = new ArrayList<>();
        doAnswer(invocation -> {
            SearchRequest group = invocation.getArgument(0);
            searched.add(group);
            ((ActionListener<SearchResponse>) invocation.getArgument(1)).onResponse(response(group.indices()[0], 1f));
            return null;
        }).when(client).search(any(), any());
        SearchAnomalyResultTransportAction filteringAction = new SearchAnomalyResultTransportAction(
            transportService,
            actionFilters,
            new ADSearchHandler(
                filterOn,
                clusterService,
                client,
                TestHelpers.createPluginClient(client),
                new IndexNameExpressionResolver(threadContext)
            ),
            clusterService,
            indexNameExpressionResolver,
            client,
            TestHelpers.createPluginClient(client),
            mock(SearchService.class),
            REGISTRY
        );
        BoolQueryBuilder callerQuery = QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("detector_id", "a"));
        BoolQueryBuilder callerQueryBefore = QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("detector_id", "a"));
        SearchRequest request = bothGroups(new SearchSourceBuilder().query(callerQuery));

        assertEquals(2, searchBothGroups(filteringAction, request).actionGet().getHits().getHits().length);

        assertEquals(callerQueryBefore, request.source().query());
        assertEquals(2, searched.size());
        for (SearchRequest group : searched) {
            List<QueryBuilder> filters = ((BoolQueryBuilder) group.source().query()).filter();
            long backendRoleFilters = filters
                .stream()
                .filter(
                    filter -> filter instanceof BoolQueryBuilder bool
                        && bool.must().stream().anyMatch(must -> must instanceof NestedQueryBuilder)
                )
                .count();
            assertEquals(Arrays.toString(group.indices()), 1, backendRoleFilters);
            assertEquals(2, filters.size());
        }
    }

    private static MultiSearchResponse readable(int count) {
        MultiSearchResponse.Item[] items = new MultiSearchResponse.Item[count];
        for (int i = 0; i < count; i++) {
            items[i] = new MultiSearchResponse.Item(mock(SearchResponse.class), null);
        }
        return new MultiSearchResponse(items, 1);
    }

    private static SearchResponse response(String index, float... scores) {
        SearchHit[] hits = new SearchHit[scores.length];
        for (int i = 0; i < scores.length; i++) {
            hits[i] = new SearchHit(i, index + "-" + i, Collections.emptyMap(), Collections.emptyMap());
            hits[i].score(scores[i]);
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(scores.length, TotalHits.Relation.EQUAL_TO), scores[scores.length - 1]);
        return new SearchResponse(
            new InternalSearchResponse(searchHits, null, null, null, false, null, 1),
            null,
            1,
            1,
            0,
            1,
            ShardSearchFailure.EMPTY_ARRAY,
            SearchResponse.Clusters.EMPTY
        );
    }

    @Test
    public void testSearchResultAction() throws IOException {
        createADResultIndex();
        String adResultId = createADResult(TestHelpers.randomAnomalyDetectResult());

        SearchResponse searchResponse = client()
            .execute(SearchAnomalyResultAction.INSTANCE, matchAllRequest().indices(ALL_AD_RESULTS_INDEX_PATTERN))
            .actionGet(10000);
        assertEquals(1, searchResponse.getInternalResponse().hits().getTotalHits().value());

        assertEquals(adResultId, searchResponse.getInternalResponse().hits().getAt(0).getId());
    }

    @Test
    public void testNoIndex() {
        deleteIndexIfExists(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS);
        SearchResponse searchResponse = client()
            .execute(SearchAnomalyResultAction.INSTANCE, matchAllRequest().indices(ALL_AD_RESULTS_INDEX_PATTERN))
            .actionGet(10000);
        assertEquals(0, searchResponse.getHits().getTotalHits().value());
    }

    private List<StringTerms.Bucket> createBuckets() {
        String entity1Name = "opensearch-ad-plugin-result-test";
        long entity1Count = 3;
        StringTerms.Bucket entity1Bucket = new StringTerms.Bucket(
            new BytesRef(entity1Name.getBytes(StandardCharsets.UTF_8), 0, entity1Name.getBytes(StandardCharsets.UTF_8).length),
            entity1Count,
            null,
            false,
            0L,
            DocValueFormat.RAW
        );
        List<StringTerms.Bucket> stringBuckets = ImmutableList.of(entity1Bucket);
        return stringBuckets;
    }

    /** A REST request sets the header that turns off system index access; finding custom result indices adds no warning. */
    @Test
    public void testFindingCustomResultIndicesOfARestRequestAddsNoWarning() {
        Settings hidden = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).put("index.hidden", true).build();
        Metadata metadata = Metadata
            .builder()
            .put(
                IndexMetadata
                    .builder(".opendistro-anomaly-results-history-2026.12.12-1")
                    .settings(hidden)
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .system(true)
                    .putAlias(AliasMetadata.builder(ADCommonName.ANOMALY_RESULT_INDEX_ALIAS))
            )
            .put(
                IndexMetadata
                    .builder("opensearch-ad-plugin-result-test")
                    .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
                    .numberOfShards(1)
                    .numberOfReplicas(0)
            )
            .build();
        when(clusterService.state()).thenReturn(ClusterState.builder(new ClusterName("test")).metadata(metadata).build());
        threadContext.putHeader(IndexNameExpressionResolver.SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.FALSE.toString());
        SearchAnomalyResultTransportAction realResolverAction = new SearchAnomalyResultTransportAction(
            transportService,
            actionFilters,
            searchHandler,
            clusterService,
            new IndexNameExpressionResolver(threadContext),
            client,
            TestHelpers.createPluginClient(client),
            mock(SearchService.class),
            REGISTRY
        );

        Set<String> customResultIndices = new HashSet<>();
        // This test case does not check warnings itself, so the context of the request collects them.
        HeaderWarning.setThreadContext(threadContext);
        try {
            realResolverAction
                .calculateCustomResultIndices(
                    customResultIndices,
                    new String[] { ALL_AD_RESULTS_INDEX_PATTERN, "opensearch-ad-plugin-result-*" }
                );
        } finally {
            HeaderWarning.removeThreadContext(threadContext);
        }

        assertEquals(Set.of("opensearch-ad-plugin-result-test"), customResultIndices);
        assertNull(threadContext.getResponseHeaders().get("Warning"));
    }
}
