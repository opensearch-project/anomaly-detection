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

import java.util.Arrays;
import java.util.Optional;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.regex.Regex;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.timeseries.TimeSeriesAnalyticsPlugin;
import org.opensearch.timeseries.constant.CommonMessages;
import org.opensearch.timeseries.util.ParseUtils;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.timeseries.util.PluginIndexSearchCheck;
import org.opensearch.transport.client.Client;

/**
 * Handle general search request, check user role and return search response.
 */
public class SearchHandler {
    private final Logger logger = LogManager.getLogger(SearchHandler.class);
    private final Client client;
    private final PluginClient pluginClient;
    private volatile Boolean filterEnabled;

    public SearchHandler(
        Settings settings,
        ClusterService clusterService,
        Client client,
        PluginClient pluginClient,
        Setting<Boolean> filterByBackendRoleSetting
    ) {
        this.client = client;
        this.pluginClient = pluginClient;
        filterEnabled = filterByBackendRoleSetting.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(filterByBackendRoleSetting, it -> filterEnabled = it);
    }

    /**
     * Runs a search whose source the caller supplied. A search on indices that this plugin does not own runs as the
     * caller, so the caller's own index permissions apply. A search on this plugin's own indices runs as before, after
     * its source passes {@link PluginIndexSearchCheck}. A search on both is refused.
     *
     * @param request        search request from the caller
     * @param resourceType   resource type that the request searches
     * @param actionListener action listener
     */
    public void searchCallerSource(SearchRequest request, String resourceType, ActionListener<SearchResponse> actionListener) {
        searchCallerSource(request, resourceType, actionListener, false);
    }

    /**
     * Runs a search whose source the caller supplied, on this plugin's own indices together with indices that the caller
     * was already checked to be able to read. The source must pass {@link PluginIndexSearchCheck}.
     *
     * @param request        search request from the caller
     * @param resourceType   resource type that the request searches
     * @param actionListener action listener
     */
    public void searchCallerSourceWithReadableIndices(
        SearchRequest request,
        String resourceType,
        ActionListener<SearchResponse> actionListener
    ) {
        searchCallerSource(request, resourceType, actionListener, true);
    }

    private void searchCallerSource(
        SearchRequest request,
        String resourceType,
        ActionListener<SearchResponse> actionListener,
        boolean otherIndicesAreReadable
    ) {
        String[] indices = request.indices();
        long pluginIndices = Arrays.stream(indices).filter(SearchHandler::isPluginIndex).count();
        if (pluginIndices == 0) {
            ActionListener<SearchResponse> listener = wrapRestActionListener(actionListener, CommonMessages.FAIL_TO_SEARCH);
            try {
                validateRole(request, ParseUtils.getUserContext(client), listener);
            } catch (Exception e) {
                logger.error(e);
                listener.onFailure(e);
            }
            return;
        }
        if (pluginIndices < indices.length && otherIndicesAreReadable == false) {
            actionListener.onFailure(new IllegalArgumentException("A search cannot include both plugin indices and other indices"));
            return;
        }
        Optional<String> refused = PluginIndexSearchCheck.refusedPart(request.source());
        if (refused.isPresent()) {
            actionListener
                .onFailure(
                    new IllegalArgumentException(
                        "This search does not accept "
                            + refused.get()
                            + ". It accepts the source fields "
                            + PluginIndexSearchCheck.ACCEPTED_FIELDS_TEXT
                            + ", with core queries and aggregations that read no other documents"
                    )
                );
            return;
        }
        search(request, resourceType, actionListener);
    }

    /**
     * Tells whether an index name or pattern is one of the system indices that this plugin registers.
     *
     * @param index index name or pattern from a search request
     * @return true when a registered system index pattern matches it
     */
    static boolean isPluginIndex(String index) {
        return TimeSeriesAnalyticsPlugin.SYSTEM_INDICES.keySet().stream().anyMatch(pattern -> Regex.simpleMatch(pattern, index));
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
                pluginClient.search(request, actionListener);
            } else {
                // The target can be a caller-owned custom result index, which the plugin does not
                // register as a system index and so cannot reach as its own subject. Access is
                // narrowed by the backend role filter that validateRole adds to the query.
                try (ThreadContext.StoredContext context = client.threadPool().getThreadContext().stashContext()) {
                    validateRole(request, user, listener);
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
