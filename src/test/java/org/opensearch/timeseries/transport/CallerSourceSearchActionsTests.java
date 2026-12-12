/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.transport.SearchADTasksTransportAction;
import org.opensearch.ad.transport.SearchAnomalyDetectorTransportAction;
import org.opensearch.ad.transport.handler.ADSearchHandler;
import org.opensearch.core.action.ActionListener;
import org.opensearch.forecast.constant.ForecastCommonName;
import org.opensearch.forecast.transport.SearchForecastTasksTransportAction;
import org.opensearch.forecast.transport.SearchForecasterTransportAction;
import org.opensearch.forecast.transport.handler.ForecastSearchHandler;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.TransportService;

/** The search actions whose source the caller sends pass it to the handler that picks the client by index. */
public class CallerSourceSearchActionsTests extends OpenSearchTestCase {

    @SuppressWarnings("unchecked")
    public void testEachSearchActionUsesTheCallerSourceSearch() {
        ADSearchHandler adHandler = mock(ADSearchHandler.class);
        ForecastSearchHandler forecastHandler = mock(ForecastSearchHandler.class);
        TransportService transportService = mock(TransportService.class);
        ActionFilters filters = mock(ActionFilters.class);
        SearchRequest request = new SearchRequest("index");
        ActionListener<SearchResponse> listener = mock(ActionListener.class);

        new SearchAnomalyDetectorTransportAction(transportService, filters, adHandler) {
            {
                doExecute(mock(Task.class), request, listener);
            }
        };
        new SearchADTasksTransportAction(transportService, filters, adHandler) {
            {
                doExecute(mock(Task.class), request, listener);
            }
        };
        new SearchForecasterTransportAction(transportService, filters, forecastHandler) {
            {
                doExecute(mock(Task.class), request, listener);
            }
        };
        new SearchForecastTasksTransportAction(transportService, filters, forecastHandler) {
            {
                doExecute(mock(Task.class), request, listener);
            }
        };

        verify(adHandler, org.mockito.Mockito.times(2))
            .searchCallerSource(same(request), same(ADCommonName.AD_RESOURCE_TYPE), same(listener));
        verify(forecastHandler, org.mockito.Mockito.times(2))
            .searchCallerSource(same(request), same(ForecastCommonName.FORECAST_RESOURCE_TYPE), same(listener));
        verify(adHandler, never()).search(any(), any(), any());
        verify(forecastHandler, never()).search(any(), any(), any());
    }
}
