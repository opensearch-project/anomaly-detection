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
}
