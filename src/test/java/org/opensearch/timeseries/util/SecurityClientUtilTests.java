/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.ad.model.AnomalyDetector;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.ConfigConstants;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.timeseries.AnalysisType;
import org.opensearch.timeseries.NodeStateManager;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.transport.client.Client;

/** Checks that a request sent as the config's owner carries the owner's roles even when the caller's user is on the thread. */
public class SecurityClientUtilTests extends OpenSearchTestCase {

    private static final String OWNER_ROLE = "owner_role";
    private static final String CALLER = "caller";

    public void testAsConfigOwnerInjectsTheOwnersRolesWhenACallerIsOnTheThread() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        Client client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(threadContext);

        AnomalyDetector detector = TestHelpers.AnomalyDetectorBuilder
            .newInstance(1)
            .setUser(new User("owner", List.of(), List.of(OWNER_ROLE), List.of()))
            .build();
        NodeStateManager nodeStateManager = mock(NodeStateManager.class);
        doAnswer(invocation -> {
            ActionListener<Optional<AnomalyDetector>> listener = invocation.getArgument(3);
            listener.onResponse(Optional.of(detector));
            return null;
        }).when(nodeStateManager).getConfig(eq(detector.getId()), eq(AnalysisType.AD), anyBoolean(), any());
        SecurityClientUtil clientUtil = new SecurityClientUtil(nodeStateManager, Settings.EMPTY);

        // The caller's user is on the thread, as it is in a transport action that does not clear the context.
        threadContext.putTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT, CALLER + "||all_access");

        AtomicReference<String> rolesAtDispatch = new AtomicReference<>();
        AtomicReference<String> userAtDispatch = new AtomicReference<>();
        AtomicReference<String> userInListener = new AtomicReference<>();
        clientUtil.<SearchRequest, SearchResponse>asyncRequestAsConfigOwner(new SearchRequest("source"), (request, listener) -> {
            rolesAtDispatch.set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
            userAtDispatch.set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT));
            listener.onResponse(mock(SearchResponse.class));
        },
            detector.getId(),
            client,
            AnalysisType.AD,
            ActionListener
                .wrap(
                    response -> userInListener
                        .set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT)),
                    e -> fail("the request failed: " + e)
                )
        );

        assertNotNull("the owner's roles are injected for the dispatch", rolesAtDispatch.get());
        assertTrue(rolesAtDispatch.get(), rolesAtDispatch.get().contains(OWNER_ROLE));
        assertNull("the caller's user is not on the thread for the dispatch", userAtDispatch.get());
        assertEquals("the listener runs in the caller's context", CALLER + "||all_access", userInListener.get());
        assertEquals(
            "the calling thread has its own context back",
            CALLER + "||all_access",
            threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_USER_INFO_THREAD_CONTEXT)
        );
        assertNull(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
    }

    private ThreadContext threadContext;
    private Client client;

    private SecurityClientUtil clientUtil(
        AnomalyDetector detector,
        java.util.function.Consumer<ActionListener<Optional<AnomalyDetector>>> answer
    ) {
        threadContext = new ThreadContext(Settings.EMPTY);
        client = mock(Client.class);
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(threadContext);
        NodeStateManager nodeStateManager = mock(NodeStateManager.class);
        doAnswer(invocation -> {
            answer.accept(invocation.getArgument(3));
            return null;
        }).when(nodeStateManager).getConfig(eq(detector.getId()), eq(AnalysisType.AD), anyBoolean(), any());
        return new SecurityClientUtil(nodeStateManager, Settings.EMPTY);
    }

    private static AnomalyDetector ownedDetector() throws Exception {
        return TestHelpers.AnomalyDetectorBuilder
            .newInstance(1)
            .setUser(new User("owner", List.of(), List.of(OWNER_ROLE), List.of()))
            .build();
    }

    public void testAFailedConfigReadReachesTheListenerOnce() throws Exception {
        AnomalyDetector detector = ownedDetector();
        SecurityClientUtil clientUtil = clientUtil(
            detector,
            listener -> listener.onFailure(new IllegalStateException("config read failed"))
        );
        java.util.concurrent.atomic.AtomicInteger failures = new java.util.concurrent.atomic.AtomicInteger();

        clientUtil
            .<SearchRequest, SearchResponse>asyncRequestWithInjectedSecurity(
                new SearchRequest("source"),
                (request, listener) -> fail("nothing is sent when the config cannot be read"),
                detector.getId(),
                client,
                AnalysisType.AD,
                ActionListener.wrap(r -> fail("no response"), e -> failures.incrementAndGet())
            );

        assertEquals(1, failures.get());
        assertNull(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
    }

    public void testAConsumerThatThrowsClosesTheInjectionAndFailsOnce() throws Exception {
        AnomalyDetector detector = ownedDetector();
        SecurityClientUtil clientUtil = clientUtil(detector, listener -> listener.onResponse(Optional.of(detector)));
        java.util.concurrent.atomic.AtomicInteger failures = new java.util.concurrent.atomic.AtomicInteger();
        AtomicReference<String> rolesInListener = new AtomicReference<>("unset");

        clientUtil.<SearchRequest, SearchResponse>asyncRequestWithInjectedSecurity(new SearchRequest("source"), (request, listener) -> {
            throw new IllegalStateException("dispatch failed");
        }, detector.getId(), client, AnalysisType.AD, ActionListener.wrap(r -> fail("no response"), e -> {
            failures.incrementAndGet();
            rolesInListener.set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
        }));

        assertEquals("the listener fails once", 1, failures.get());
        assertNull("the injection is closed before the listener runs", rolesInListener.get());
        assertNull(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
    }

    public void testAConfigReadAnsweredOnAnotherThreadStillDispatchesOnce() throws Exception {
        AnomalyDetector detector = ownedDetector();
        java.util.concurrent.ExecutorService other = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            SecurityClientUtil clientUtil = clientUtil(
                detector,
                listener -> other.execute(() -> listener.onResponse(Optional.of(detector)))
            );
            java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.atomic.AtomicInteger responses = new java.util.concurrent.atomic.AtomicInteger();
            AtomicReference<String> rolesAtDispatch = new AtomicReference<>();

            clientUtil.<SearchRequest, SearchResponse>asyncRequestWithInjectedSecurity(new SearchRequest("source"), (request, listener) -> {
                rolesAtDispatch.set(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
                listener.onResponse(mock(SearchResponse.class));
            }, detector.getId(), client, AnalysisType.AD, ActionListener.wrap(r -> {
                responses.incrementAndGet();
                done.countDown();
            }, e -> fail("the request failed: " + e)));

            assertTrue(done.await(10, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(1, responses.get());
            assertNotNull("the owner's roles are injected on the thread that dispatches", rolesAtDispatch.get());
            assertNull(
                "the calling thread has no injected roles",
                threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES)
            );
        } finally {
            other.shutdownNow();
        }
    }

    public void testAFailureAfterAListenerThatThrowsIsLogged() throws Exception {
        AnomalyDetector detector = ownedDetector();
        SecurityClientUtil clientUtil = clientUtil(detector, listener -> listener.onResponse(Optional.of(detector)));
        java.util.concurrent.atomic.AtomicInteger failures = new java.util.concurrent.atomic.AtomicInteger();

        try (
            org.opensearch.test.MockLogAppender appender = org.opensearch.test.MockLogAppender
                .createForLoggers(org.apache.logging.log4j.LogManager.getLogger(SecurityClientUtil.class))
        ) {
            appender
                .addExpectation(
                    new org.opensearch.test.MockLogAppender.SeenEventExpectation(
                        "dropped failure",
                        SecurityClientUtil.class.getCanonicalName(),
                        org.apache.logging.log4j.Level.WARN,
                        "Ignoring a failure after the listener was already called for config " + detector.getId()
                    )
                );

            clientUtil
                .<SearchRequest, SearchResponse>asyncRequestWithInjectedSecurity(
                    new SearchRequest("source"),
                    (request, listener) -> listener.onResponse(mock(SearchResponse.class)),
                    detector.getId(),
                    client,
                    AnalysisType.AD,
                    new ActionListener<>() {
                        @Override
                        public void onResponse(SearchResponse response) {
                            throw new IllegalStateException("the caller's listener failed");
                        }

                        @Override
                        public void onFailure(Exception e) {
                            failures.incrementAndGet();
                        }
                    }
                );

            assertEquals("the listener is not called again", 0, failures.get());
            appender.assertAllExpectationsMatched();
        }
        assertNull(threadContext.getTransient(ConfigConstants.OPENSEARCH_SECURITY_INJECTED_ROLES));
    }
}
