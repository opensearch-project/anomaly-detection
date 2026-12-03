/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.mockito.AdditionalAnswers;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.indices.ADIndex;
import org.opensearch.ad.model.ADTask;
import org.opensearch.ad.settings.AnomalyDetectorSettings;
import org.opensearch.ad.task.ADTaskManager;
import org.opensearch.ad.transport.DeleteAnomalyDetectorTransportAction;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.index.get.GetResult;
import org.opensearch.jobscheduler.spi.schedule.IntervalSchedule;
import org.opensearch.tasks.Task;
import org.opensearch.telemetry.tracing.noop.NoopTracer;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.AbstractTimeSeriesTest;
import org.opensearch.timeseries.AnalysisType;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.constant.CommonName;
import org.opensearch.timeseries.function.ExecutorFunction;
import org.opensearch.timeseries.model.IntervalTimeConfiguration;
import org.opensearch.timeseries.model.Job;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

public class DeleteAnomalyDetectorTests extends AbstractTimeSeriesTest {
    private DeleteAnomalyDetectorTransportAction action;
    private TransportService transportService;
    private ActionFilters actionFilters;
    private Client client;
    private ADTaskManager adTaskManager;
    private PlainActionFuture<DeleteResponse> future;
    private DeleteResponse deleteResponse;
    private GetResponse getResponse;
    ClusterService clusterService;
    private Job jobParameter;
    private PluginClient pluginClient;
    /** Whether the config document the delete reads first exists. */
    private boolean configExists = true;

    @BeforeClass
    public static void setUpBeforeClass() {
        setUpThreadPool(EntityProfileTests.class.getSimpleName());
    }

    @AfterClass
    public static void tearDownAfterClass() {
        tearDownThreadPool();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        clusterService = mock(ClusterService.class);
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.EMPTY,
            Collections.unmodifiableSet(new HashSet<>(Arrays.asList(AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES)))
        );
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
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
        when(client.threadPool()).thenReturn(threadPool);

        actionFilters = mock(ActionFilters.class);
        adTaskManager = mock(ADTaskManager.class);
        // Config reads answer from configExists; every other call reaches the client mock, so its stubs and
        // verifications keep covering the job read and the document deletes.
        Client configAware = mock(Client.class, AdditionalAnswers.delegatesTo(client));
        doAnswer(invocation -> {
            GetRequest request = invocation.getArgument(0);
            ActionListener<GetResponse> listener = invocation.getArgument(1);
            if (ADCommonName.CONFIG_INDEX.equals(request.index())) {
                listener
                    .onResponse(
                        new GetResponse(
                            new GetResult(
                                ADCommonName.CONFIG_INDEX,
                                request.id(),
                                UNASSIGNED_SEQ_NO,
                                0,
                                configExists ? 1 : -1,
                                configExists,
                                configExists ? new BytesArray("{}") : null,
                                Collections.emptyMap(),
                                Collections.emptyMap()
                            )
                        )
                    );
            } else {
                client.get(request, listener);
            }
            return null;
        }).when(configAware).get(any(GetRequest.class), any());
        pluginClient = TestHelpers.delegatingPluginClient(configAware);
        action = new DeleteAnomalyDetectorTransportAction(
            transportService,
            actionFilters,
            client,
            clusterService,
            Settings.EMPTY,
            xContentRegistry(),
            pluginClient,
            adTaskManager
        );

        jobParameter = mock(Job.class);
        when(jobParameter.getName()).thenReturn(randomAlphaOfLength(10));
        IntervalSchedule schedule = new IntervalSchedule(Instant.now(), 1, ChronoUnit.MINUTES);
        when(jobParameter.getSchedule()).thenReturn(schedule);
        when(jobParameter.getWindowDelay()).thenReturn(new IntervalTimeConfiguration(10, ChronoUnit.SECONDS));
    }

    public void testDeleteADTransportAction_FailDeleteResponse() {
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(true, true, false, false);

        action.doExecute(mock(Task.class), request, future);
        verify(adTaskManager).deleteTasks(eq("1234"), any(), any());
        verify(client, times(1)).delete(any(), any());
        verify(future).onFailure(any(OpenSearchStatusException.class));
    }

    public void testDeleteADTransportAction_NullAnomalyDetector() {
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(true, false, false, false);

        action.doExecute(mock(Task.class), request, future);
        verify(adTaskManager).deleteTasks(eq("1234"), any(), any());
        verify(client, times(3)).delete(any(), any());
    }

    public void testDeleteADTransportAction_DeleteResponseException() {
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(true, false, true, false);

        action.doExecute(mock(Task.class), request, future);
        verify(adTaskManager).deleteTasks(eq("1234"), any(), any());
        verify(client, times(1)).delete(any(), any());
        verify(future).onFailure(any(RuntimeException.class));
    }

    public void testDeleteADTransportAction_LatestDetectorLevelTask() {
        when(clusterService.state()).thenReturn(createClusterState());

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            Consumer<Optional<ADTask>> consumer = (Consumer<Optional<ADTask>>) args[2];
            ADTask adTask = ADTask.builder().state("RUNNING").build();
            consumer.accept(Optional.of(adTask));
            return null;
        }).when(adTaskManager).getAndExecuteOnLatestConfigLevelTask(eq("1234"), any(), any(), eq(transportService), eq(true), any());

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(false, false, false, false);

        action.doExecute(mock(Task.class), request, future);
        verify(future).onFailure(any(OpenSearchStatusException.class));
    }

    public void testDeleteADTransportAction_JobRunning() {
        when(clusterService.state()).thenReturn(createClusterState());
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(false, false, false, false);

        action.doExecute(mock(Task.class), request, future);
        verify(future).onFailure(any(RuntimeException.class));
    }

    public void testDeleteADTransportAction_JobRunningWhenTheConfigIsMissing() {
        // A job can remain after its config is gone, for example after an earlier delete that stopped part way.
        when(clusterService.state()).thenReturn(createClusterState());
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(true, false, false, false);
        doAnswer(invocation -> {
            ((ActionListener<GetResponse>) invocation.getArguments()[1]).onResponse(createJobGetResponse("1234", true, true, false));
            return null;
        }).when(client).get(any(), any());

        action.doExecute(mock(Task.class), request, future);

        verify(future).onFailure(any(OpenSearchStatusException.class));
        verify(client, never()).delete(any(), any());
        verify(adTaskManager, never()).deleteTasks(any(), any(), any());
    }

    public void testDeleteADTransportAction_GetResponseException() {
        when(clusterService.state()).thenReturn(createClusterState());
        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        setupMocks(false, false, false, true);

        action.doExecute(mock(Task.class), request, future);
        verify(client).get(any(), any());
        verify(client).get(any(), any());
    }

    public void testDeleteADTransportAction_DoExecuteCatchException() {
        ThreadPool mockThreadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool, mockThreadPool);
        when(mockThreadPool.getThreadContext()).thenThrow(new RuntimeException("error stashing thread context"));

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(future).onFailure(any(OpenSearchStatusException.class));
    }

    public void testDeleteADTransportAction_StateDeleteFailure() {
        mockMissingConfigAndDeleteTasks();
        mockDeleteSequence(DocWriteResponse.Result.DELETED, new RuntimeException("failed to delete config state"), null);

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(client, times(2)).delete(any(), any());
        verify(future).onFailure(any(RuntimeException.class));
    }

    public void testDeleteADTransportAction_ConfigDeleteFailure() {
        mockMissingConfigAndDeleteTasks();
        mockDeleteSequence(
            DocWriteResponse.Result.DELETED,
            DocWriteResponse.Result.DELETED,
            new RuntimeException("failed to delete config doc")
        );

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(client, times(3)).delete(any(), any());
        verify(future).onFailure(any(RuntimeException.class));
    }

    public void testDeleteADTransportAction_JobDisabledShouldDelete() throws IOException {
        mockExistingConfig();
        mockGetLatestTaskDone();
        mockDeleteTasks();
        when(clusterService.state()).thenReturn(createClusterState());

        doAnswer(invocation -> {
            ActionListener<GetResponse> listener = (ActionListener<GetResponse>) invocation.getArguments()[1];
            listener.onResponse(createJobGetResponse("1234", true, false, false));
            return null;
        }).when(client).get(any(), any());

        mockDeleteSequence(DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED);

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(adTaskManager).getAndExecuteOnLatestConfigLevelTask(eq("1234"), any(), any(), eq(transportService), eq(false), any());
        verify(client, times(3)).delete(any(), any());
        verify(future).onResponse(any());
        verify(future, never()).onFailure(any());
    }

    public void testDeleteADTransportAction_JobNotExistsShouldDelete() throws IOException {
        mockExistingConfig();
        mockGetLatestTaskDone();
        mockDeleteTasks();
        when(clusterService.state()).thenReturn(createClusterState());

        doAnswer(invocation -> {
            ActionListener<GetResponse> listener = (ActionListener<GetResponse>) invocation.getArguments()[1];
            listener.onResponse(createJobGetResponse("1234", false, false, false));
            return null;
        }).when(client).get(any(), any());

        mockDeleteSequence(DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED);

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(adTaskManager).getAndExecuteOnLatestConfigLevelTask(eq("1234"), any(), any(), eq(transportService), eq(false), any());
        verify(client, times(3)).delete(any(), any());
        verify(future).onResponse(any());
        verify(future, never()).onFailure(any());
    }

    /** Every read and delete goes through the plugin client, so the caller's client sends no request. */
    @SuppressWarnings("unchecked")
    public void testDeleteReadsAndDeletesThroughThePluginClient() throws IOException {
        Client callerClient = mock(Client.class);
        when(callerClient.threadPool()).thenReturn(threadPool);
        DeleteAnomalyDetectorTransportAction routedAction = new DeleteAnomalyDetectorTransportAction(
            transportService,
            actionFilters,
            callerClient,
            clusterService,
            Settings.EMPTY,
            xContentRegistry(),
            pluginClient,
            adTaskManager
        );
        mockExistingConfig();
        mockGetLatestTaskDone();
        mockDeleteTasks();
        when(clusterService.state()).thenReturn(createClusterState());
        doAnswer(invocation -> {
            ActionListener<GetResponse> listener = (ActionListener<GetResponse>) invocation.getArguments()[1];
            listener.onResponse(createJobGetResponse("1234", true, false, false));
            return null;
        }).when(client).get(any(), any());
        mockDeleteSequence(DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED);

        future = mock(PlainActionFuture.class);
        routedAction.doExecute(mock(Task.class), new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName()), future);

        verify(future).onResponse(any());
        verify(client).get(any(), any());
        verify(client, times(3)).delete(any(), any());
        verify(callerClient, never()).get(any(), any());
        verify(callerClient, never()).delete(any(), any());
        verify(callerClient, never()).execute(any(), any(), any());
    }

    public void testDeleteADTransportAction_JobParseIOExceptionShouldDelete() throws IOException {
        mockExistingConfig();
        mockGetLatestTaskDone();
        mockDeleteTasks();
        when(clusterService.state()).thenReturn(createClusterState());

        doAnswer(invocation -> {
            ActionListener<GetResponse> listener = (ActionListener<GetResponse>) invocation.getArguments()[1];
            listener.onResponse(createJobGetResponse("1234", true, true, true));
            return null;
        }).when(client).get(any(), any());

        mockDeleteSequence(DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED, DocWriteResponse.Result.DELETED);

        future = mock(PlainActionFuture.class);
        DeleteConfigRequest request = new DeleteConfigRequest("1234", ADIndex.CONFIG.getIndexName());
        action.doExecute(mock(Task.class), request, future);

        verify(adTaskManager).getAndExecuteOnLatestConfigLevelTask(eq("1234"), any(), any(), eq(transportService), eq(false), any());
        verify(client, times(3)).delete(any(), any());
        verify(future).onResponse(any());
        verify(future, never()).onFailure(any());
    }

    private ClusterState createClusterState() {
        Map<String, IndexMetadata> immutableOpenMap = new HashMap<>();
        immutableOpenMap
            .put(
                CommonName.JOB_INDEX,
                IndexMetadata
                    .builder("test")
                    .settings(
                        Settings
                            .builder()
                            .put("index.number_of_shards", 1)
                            .put("index.number_of_replicas", 1)
                            .put("index.version.created", Version.CURRENT.id)
                    )
                    .build()
            );
        Metadata metaData = Metadata.builder().indices(immutableOpenMap).build();
        ClusterState clusterState = new ClusterState(
            new ClusterName("test_name"),
            1l,
            "uuid",
            metaData,
            null,
            null,
            null,
            new HashMap<>(),
            1,
            true
        );
        return clusterState;
    }

    private void setupMocks(
        boolean nullAnomalyDetectorResponse,
        boolean failDeleteDeleteResponse,
        boolean deleteResponseException,
        boolean getResponseFailure
    ) {
        configExists = !nullAnomalyDetectorResponse;
        mockGetLatestTaskDone();
        when(clusterService.state()).thenReturn(createClusterState());

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ExecutorFunction function = (ExecutorFunction) args[1];

            function.execute();
            return null;
        }).when(adTaskManager).deleteTasks(eq("1234"), any(), any());

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ActionListener<DeleteResponse> listener = (ActionListener<DeleteResponse>) args[1];
            deleteResponse = mock(DeleteResponse.class);
            if (deleteResponseException) {
                listener.onFailure(new RuntimeException("Failed to delete anomaly detector job"));
                return null;
            }
            if (failDeleteDeleteResponse) {
                doReturn(DocWriteResponse.Result.CREATED).when(deleteResponse).getResult();
            } else {
                doReturn(DocWriteResponse.Result.DELETED).when(deleteResponse).getResult();
            }
            listener.onResponse(deleteResponse);
            return null;
        }).when(client).delete(any(), any());

        doAnswer(invocation -> {
            Object[] args = invocation.getArguments();
            ActionListener<GetResponse> listener = (ActionListener<GetResponse>) args[1];
            if (getResponseFailure) {
                listener.onFailure(new RuntimeException("Fail to get anomaly detector job"));
                return null;
            }
            if (nullAnomalyDetectorResponse) {
                // No config and no job: the delete removes whatever is left
                listener.onResponse(createJobGetResponse("1234", false, false, false));
                return null;
            }
            getResponse = new GetResponse(
                new GetResult(
                    CommonName.JOB_INDEX,
                    "id",
                    UNASSIGNED_SEQ_NO,
                    0,
                    -1,
                    true,
                    BytesReference
                        .bytes(
                            new Job(
                                "1234",
                                jobParameter.getSchedule(),
                                jobParameter.getWindowDelay(),
                                true,
                                Instant.now().minusSeconds(60),
                                Instant.now(),
                                Instant.now(),
                                60L,
                                TestHelpers.randomUser(),
                                jobParameter.getCustomResultIndexOrAlias(),
                                AnalysisType.AD
                            ).toXContent(TestHelpers.builder(), ToXContent.EMPTY_PARAMS)
                        ),
                    Collections.emptyMap(),
                    Collections.emptyMap()
                )
            );

            listener.onResponse(getResponse);
            return null;
        }).when(client).get(any(), any());
    }

    private void mockExistingConfig() {
        configExists = true;
    }

    private void mockMissingConfigAndDeleteTasks() {
        configExists = false;
        mockGetLatestTaskDone();
        mockDeleteTasks();
        when(clusterService.state()).thenReturn(createClusterState());
        doAnswer(invocation -> {
            ((ActionListener<GetResponse>) invocation.getArguments()[1]).onResponse(createJobGetResponse("1234", false, false, false));
            return null;
        }).when(client).get(any(), any());
    }

    private void mockGetLatestTaskDone() {
        doAnswer(invocation -> {
            Consumer<Optional<ADTask>> consumer = (Consumer<Optional<ADTask>>) invocation.getArguments()[2];
            consumer.accept(Optional.empty());
            return null;
        }).when(adTaskManager).getAndExecuteOnLatestConfigLevelTask(eq("1234"), any(), any(), eq(transportService), eq(false), any());
    }

    private void mockDeleteTasks() {
        doAnswer(invocation -> {
            ExecutorFunction function = (ExecutorFunction) invocation.getArguments()[1];
            function.execute();
            return null;
        }).when(adTaskManager).deleteTasks(eq("1234"), any(), any());
    }

    private void mockDeleteSequence(Object firstResult, Object secondResultOrException, Object thirdResultOrException) {
        AtomicInteger counter = new AtomicInteger(0);
        doAnswer(invocation -> {
            ActionListener<DeleteResponse> listener = (ActionListener<DeleteResponse>) invocation.getArguments()[1];
            int call = counter.incrementAndGet();
            // Delete order is fixed in BaseDeleteConfigTransportAction: job doc -> state doc -> config doc.
            if (call == 1) {
                if (firstResult instanceof Exception) {
                    listener.onFailure((Exception) firstResult);
                } else {
                    listener.onResponse(createDeleteResponse((DocWriteResponse.Result) firstResult));
                }
                return null;
            }
            if (call == 2) {
                if (secondResultOrException instanceof Exception) {
                    listener.onFailure((Exception) secondResultOrException);
                } else {
                    listener.onResponse(createDeleteResponse((DocWriteResponse.Result) secondResultOrException));
                }
                return null;
            }
            if (call == 3) {
                if (thirdResultOrException instanceof Exception) {
                    listener.onFailure((Exception) thirdResultOrException);
                } else if (thirdResultOrException instanceof DocWriteResponse.Result) {
                    listener.onResponse(createDeleteResponse((DocWriteResponse.Result) thirdResultOrException));
                }
                return null;
            }
            fail("Unexpected delete call count: " + call);
            return null;
        }).when(client).delete(any(), any());
    }

    private DeleteResponse createDeleteResponse(DocWriteResponse.Result result) {
        DeleteResponse response = mock(DeleteResponse.class);
        when(response.getResult()).thenReturn(result);
        return response;
    }

    private GetResponse createJobGetResponse(String id, boolean exists, boolean enabled, boolean malformedJobSource) throws IOException {
        BytesReference source = null;
        if (exists) {
            if (malformedJobSource) {
                source = new BytesArray("{\"name\":\"1234\",\"schedule\":");
            } else {
                source = BytesReference
                    .bytes(
                        new Job(
                            "1234",
                            jobParameter.getSchedule(),
                            jobParameter.getWindowDelay(),
                            enabled,
                            Instant.now().minusSeconds(60),
                            Instant.now(),
                            Instant.now(),
                            60L,
                            TestHelpers.randomUser(),
                            jobParameter.getCustomResultIndexOrAlias(),
                            AnalysisType.AD
                        ).toXContent(TestHelpers.builder(), ToXContent.EMPTY_PARAMS)
                    );
            }
        }
        return new GetResponse(
            new GetResult(
                CommonName.JOB_INDEX,
                id,
                UNASSIGNED_SEQ_NO,
                0,
                -1,
                exists,
                source,
                Collections.emptyMap(),
                Collections.emptyMap()
            )
        );
    }
}
