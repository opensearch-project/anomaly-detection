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

package org.opensearch.timeseries.transport.handler;

import static org.opensearch.timeseries.util.ParseUtils.isAdmin;
import static org.opensearch.timeseries.util.RestHandlerUtils.wrapRestActionListener;

import java.util.Optional;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.timeseries.constant.CommonMessages;
import org.opensearch.timeseries.util.ParseUtils;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.timeseries.util.PluginIndexSearchCheck;
import org.opensearch.timeseries.util.PluginIndices;
import org.opensearch.transport.client.Client;

/**
 * Handle general search request, check user role and return search response.
 */
public class SearchHandler {
    private final Logger logger = LogManager.getLogger(SearchHandler.class);
    private final Client client;
    private final PluginClient pluginClient;
    private final ClusterService clusterService;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private volatile Boolean filterEnabled;

    public SearchHandler(
        Settings settings,
        ClusterService clusterService,
        Client client,
        PluginClient pluginClient,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Setting<Boolean> filterByBackendRoleSetting
    ) {
        this.client = client;
        this.pluginClient = pluginClient;
        this.clusterService = clusterService;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        filterEnabled = filterByBackendRoleSetting.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(filterByBackendRoleSetting, it -> filterEnabled = it);
    }

    /**
     * Runs a caller's search on {@code defaultIndex} when the request names no index, through
     * {@link #searchCallerSource(SearchRequest, String, ActionListener)}. A request without indices, such as one from
     * the node client, then returns no hits when that index does not exist.
     *
     * @param request        search request from the caller
     * @param resourceType   resource type that the request searches
     * @param defaultIndex   index to search when the request names none
     * @param actionListener action listener
     */
    public void searchCallerSource(
        SearchRequest request,
        String resourceType,
        String defaultIndex,
        ActionListener<SearchResponse> actionListener
    ) {
        if (request.indices() == null || request.indices().length == 0) {
            request.indices(defaultIndex).indicesOptions(IndicesOptions.lenientExpandOpen());
        }
        searchCallerSource(request, resourceType, actionListener);
    }

    /**
     * Runs a search whose source the caller supplied, with the client that its concrete indices take. A search of no
     * system index of this plugin runs as the caller, so the caller's index permissions and document and field level
     * security apply. A search of only system indices of this plugin runs through {@link #search} after the request
     * passes the source and request checks. A search of both is refused. The caller is the user in the current thread
     * context, so a callback must restore that context first.
     *
     * @param request        search request from the caller
     * @param resourceType   resource type that the request searches
     * @param actionListener action listener
     */
    public void searchCallerSource(SearchRequest request, String resourceType, ActionListener<SearchResponse> actionListener) {
        ClusterState state = clusterService.state();
        PluginIndices.Scope scope;
        try {
            scope = PluginIndices.scope(state, indexNameExpressionResolver, request.indices(), PluginIndices.SYSTEM_INDICES.keySet());
        } catch (RuntimeException e) {
            actionListener.onFailure(e);
            return;
        }
        if (scope == PluginIndices.Scope.OTHER) {
            ActionListener<SearchResponse> listener = wrapRestActionListener(actionListener, CommonMessages.FAIL_TO_SEARCH);
            try {
                validateRole(request, ParseUtils.getUserContext(client), listener);
            } catch (Exception e) {
                logger.error(e);
                listener.onFailure(e);
            }
            return;
        }
        if (scope == PluginIndices.Scope.MIXED) {
            actionListener.onFailure(new IllegalArgumentException("A search cannot read both plugin indices and other indices"));
            return;
        }
        searchPluginIndices(state, request, resourceType, actionListener);
    }

    /** Checks a caller's search of plugin indices, then runs it on the checked concrete indices through {@link #search}. */
    private void searchPluginIndices(
        ClusterState state,
        SearchRequest request,
        String resourceType,
        ActionListener<SearchResponse> actionListener
    ) {
        Optional<String> refused = refusedRequestPart(request).or(() -> PluginIndexSearchCheck.refusedPart(request.source()));
        if (refused.isPresent()) {
            actionListener
                .onFailure(
                    new IllegalArgumentException(
                        "The search part ["
                            + refused.get()
                            + "] is not accepted on plugin indices. Accepted source fields: "
                            + PluginIndexSearchCheck.ACCEPTED_FIELDS_TEXT
                    )
                );
            return;
        }
        String[] concrete = PluginIndices
            .concreteIndices(state, indexNameExpressionResolver, request.indices(), IndicesOptions.lenientExpandOpenHidden());
        if (concrete.length > 0) {
            // Search the indices that were checked, not names that can resolve differently later.
            request.indices(concrete);
        }
        // Only the handling of a missing index comes from the request; wildcards expand to open indices only.
        IndicesOptions options = request.indicesOptions();
        request
            .indicesOptions(
                IndicesOptions
                    .fromOptions(options.ignoreUnavailable(), options.allowNoIndices(), true, false, SearchRequest.DEFAULT_INDICES_OPTIONS)
            );
        search(request, resourceType, actionListener);
    }

    /** Names the first request-level option that a search on plugin indices does not take from the caller. */
    private static Optional<String> refusedRequestPart(SearchRequest request) {
        if (request.pipeline() != null) {
            return Optional.of("search_pipeline");
        }
        if (request.scroll() != null) {
            return Optional.of("scroll");
        }
        if (request.routing() != null) {
            return Optional.of("routing");
        }
        if (request.preference() != null) {
            return Optional.of("preference");
        }
        return Optional.empty();
    }

    /**
     * Validate user role, add backend role filter if filter enabled
     * and execute search. Use it for a source that this plugin builds; use
     * {@link #searchCallerSource} for a source that the caller supplies.
     *
     * @param request        search request
     * @param resourceType
     * @param actionListener action listener
     */
    public void search(SearchRequest request, String resourceType, ActionListener<SearchResponse> actionListener) {
        User user = ParseUtils.getUserContext(client);
        boolean shouldUseResourceAuthz = ParseUtils.shouldUseResourceAuthz(resourceType);
        ActionListener<SearchResponse> listener = wrapRestActionListener(actionListener, CommonMessages.FAIL_TO_SEARCH);
        try {
            if (pluginClient != null && shouldUseResourceAuthz) {
                // request will be auto-filtered in security plugin
                pluginClient.search(request, listener);
            } else {
                // The target can be a caller-owned custom result index, which the plugin does not
                // register as a system index and so cannot reach as its own subject. Access is
                // narrowed by the backend role filter that validateRole adds to the query.
                ThreadContext threadContext = client.threadPool().getThreadContext();
                ActionListener<SearchResponse> restoring = new ContextPreservingActionListener<>(
                    threadContext.newRestorableContext(false),
                    listener
                );
                try (ThreadContext.StoredContext context = threadContext.stashContext()) {
                    validateRole(request, user, restoring);
                }
            }
        } catch (Exception e) {
            logger.error(e);
            listener.onFailure(e);
        }
    }

    private void validateRole(SearchRequest request, User user, ActionListener<SearchResponse> listener) {
        if (user == null || !filterEnabled || isAdmin(user)) {
            // Case 1: user == null when 1. Security is disabled. 2. When user is super-admin
            // Case 2: If Security is enabled and filter is disabled, proceed with search as
            // user is already authenticated to hit this API.
            // case 3: user is admin which means we don't have to check backend role filtering
            client.search(request, listener);
        } else {
            // Security is enabled, filter is enabled and user isn't admin
            try {
                ParseUtils.addUserBackendRolesFilter(user, request.source());
                logger.debug("Filtering result by " + user.getBackendRoles());
                client.search(request, listener);
            } catch (Exception e) {
                listener.onFailure(e);
            }
        }
    }

}
