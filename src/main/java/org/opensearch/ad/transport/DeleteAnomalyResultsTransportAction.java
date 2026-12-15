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

import static org.opensearch.ad.constant.ADCommonMessages.FAIL_TO_DELETE_AD_RESULT;
import static org.opensearch.ad.constant.ADCommonName.AD_RESOURCE_TYPE;
import static org.opensearch.ad.indices.ADIndexManagement.ALL_AD_RESULTS_INDEX_PATTERN;
import static org.opensearch.ad.settings.AnomalyDetectorSettings.AD_FILTER_BY_BACKEND_ROLES;
import static org.opensearch.timeseries.util.RestHandlerUtils.wrapRestActionListener;

import java.util.Optional;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.common.settings.Settings;
import org.opensearch.commons.authuser.User;
import org.opensearch.core.action.ActionListener;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.index.reindex.DeleteByQueryAction;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.security.spi.resources.client.ResourceSharingClient;
import org.opensearch.tasks.Task;
import org.opensearch.timeseries.resources.ResourceSharingClientAccessor;
import org.opensearch.timeseries.util.ParseUtils;
import org.opensearch.timeseries.util.PluginClient;
import org.opensearch.timeseries.util.PluginIndexSearchCheck;
import org.opensearch.timeseries.util.PluginIndices;
import org.opensearch.transport.TransportService;
import org.opensearch.transport.client.Client;

public class DeleteAnomalyResultsTransportAction extends HandledTransportAction<DeleteByQueryRequest, BulkByScrollResponse> {

    private final Client client;
    private final PluginClient pluginClient;
    private final ClusterService clusterService;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private volatile Boolean filterEnabled;
    private final boolean shouldUseResourceAuthz;
    private static final Logger logger = LogManager.getLogger(DeleteAnomalyResultsTransportAction.class);

    @Inject
    public DeleteAnomalyResultsTransportAction(
        TransportService transportService,
        ActionFilters actionFilters,
        Settings settings,
        ClusterService clusterService,
        Client client,
        PluginClient pluginClient,
        IndexNameExpressionResolver indexNameExpressionResolver
    ) {
        super(DeleteAnomalyResultsAction.NAME, transportService, actionFilters, DeleteByQueryRequest::new);
        this.client = client;
        this.pluginClient = pluginClient;
        this.clusterService = clusterService;
        this.indexNameExpressionResolver = indexNameExpressionResolver;
        this.shouldUseResourceAuthz = ParseUtils.shouldUseResourceAuthz(AD_RESOURCE_TYPE);
        filterEnabled = AD_FILTER_BY_BACKEND_ROLES.get(settings);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(AD_FILTER_BY_BACKEND_ROLES, it -> filterEnabled = it);
    }

    @Override
    protected void doExecute(Task task, DeleteByQueryRequest request, ActionListener<BulkByScrollResponse> actionListener) {
        ActionListener<BulkByScrollResponse> listener = wrapRestActionListener(actionListener, FAIL_TO_DELETE_AD_RESULT);
        // The plugin runs this delete, so it reads only the default result indices and a query that reads no other documents.
        PluginIndices.Scope scope;
        try {
            scope = PluginIndices
                .scope(clusterService.state(), indexNameExpressionResolver, request.indices(), Set.of(ALL_AD_RESULTS_INDEX_PATTERN));
        } catch (RuntimeException e) {
            listener.onFailure(e);
            return;
        }
        if (scope != PluginIndices.Scope.PLUGIN) {
            listener.onFailure(new IllegalArgumentException("This delete accepts only the default result indices"));
            return;
        }
        Optional<String> refused = PluginIndexSearchCheck.refusedPart(request.getSearchRequest().source());
        if (refused.isPresent()) {
            listener.onFailure(new IllegalArgumentException("The delete query part [" + refused.get() + "] is not accepted"));
            return;
        }
        delete(request, listener);
    }

    public void delete(DeleteByQueryRequest request, ActionListener<BulkByScrollResponse> listener) {
        User user = ParseUtils.getUserContext(client);
        try {
            validateRole(request, user, listener);
        } catch (Exception e) {
            logger.error(e);
            listener.onFailure(e);
        }
    }

    private void validateRole(DeleteByQueryRequest request, User user, ActionListener<BulkByScrollResponse> listener) {
        if (user == null || (!filterEnabled && !shouldUseResourceAuthz)) {
            // Case 1: user == null when 1. Security is disabled. 2. When user is super-admin
            // Case 2: If Security is enabled and filter is disabled and resource-sharing is also disabled, proceed with search.
            pluginClient.execute(DeleteByQueryAction.INSTANCE, request, listener);
        } else {
            try {
                // Security is enabled and resource sharing access control is enabled
                if (shouldUseResourceAuthz) {
                    addAccessibleConfigsFilterAndDelete(request.getSearchRequest(), listener);
                    return;
                }
                // Security is enabled and backend role filter is enabled
                if (filterEnabled) {
                    ParseUtils.addUserBackendRolesFilter(user, request.getSearchRequest().source());
                }
                pluginClient.execute(DeleteByQueryAction.INSTANCE, request, listener);
            } catch (Exception e) {
                listener.onFailure(e);
            }
        }
    }

    private void addAccessibleConfigsFilterAndDelete(SearchRequest request, ActionListener<BulkByScrollResponse> listener) {
        logger.debug("Filtering result by accessible resources");
        ResourceSharingClient resourceSharingClient = ResourceSharingClientAccessor.getInstance().getResourceSharingClient();
        SearchSourceBuilder searchSourceBuilder = request.source();
        resourceSharingClient.getAccessibleResourceIds(AD_RESOURCE_TYPE, ActionListener.wrap(configIds -> {
            searchSourceBuilder.query(mergeWithAccessFilter(searchSourceBuilder.query(), configIds));
            pluginClient.execute(DeleteByQueryAction.INSTANCE, request, listener);
        }, failure -> {
            // do nothing to the source or return empty set?
            searchSourceBuilder.query(QueryBuilders.boolQuery().mustNot(QueryBuilders.matchAllQuery()));
            pluginClient.execute(DeleteByQueryAction.INSTANCE, request, listener);
        }));
    }

    public static QueryBuilder mergeWithAccessFilter(QueryBuilder existing, Set<String> configIds) {
        QueryBuilder accessFilter = (configIds == null || configIds.isEmpty())
            ? QueryBuilders.boolQuery().mustNot(QueryBuilders.matchAllQuery()) // deny-all
            : QueryBuilders.termsQuery("detector_id", configIds); // allow listed detector_ids

        if (existing == null)
            return QueryBuilders.boolQuery().filter(accessFilter);
        if (existing instanceof BoolQueryBuilder) {
            ((BoolQueryBuilder) existing).filter(accessFilter);
            return existing;
        }
        return QueryBuilders.boolQuery().must(existing).filter(accessFilter);
    }

}
