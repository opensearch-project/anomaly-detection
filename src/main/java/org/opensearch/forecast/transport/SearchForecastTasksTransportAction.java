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

package org.opensearch.forecast.transport;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.forecast.constant.ForecastCommonName;
import org.opensearch.forecast.indices.ForecastIndex;
import org.opensearch.forecast.transport.handler.ForecastSearchHandler;
import org.opensearch.tasks.Task;
import org.opensearch.transport.TransportService;

public class SearchForecastTasksTransportAction extends HandledTransportAction<SearchRequest, SearchResponse> {
    private ForecastSearchHandler searchHandler;

    @Inject
    public SearchForecastTasksTransportAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ForecastSearchHandler searchHandler
    ) {
        super(SearchForecastTasksAction.NAME, transportService, actionFilters, SearchRequest::new);
        this.searchHandler = searchHandler;
    }

    @Override
    protected void doExecute(Task task, SearchRequest request, ActionListener<SearchResponse> listener) {
        if (request.indices() == null || request.indices().length == 0) {
            // A request without indices, such as one from the node client, searches this action's own index and
            // returns no hits when that index does not exist.
            request.indices(ForecastIndex.STATE.getIndexName()).indicesOptions(IndicesOptions.lenientExpandOpen());
        }
        searchHandler.searchCallerSource(request, ForecastCommonName.FORECAST_RESOURCE_TYPE, listener);
    }
}
