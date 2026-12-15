/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.transport;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.transport.SearchADTasksTransportAction;
import org.opensearch.ad.transport.SearchAnomalyDetectorTransportAction;
import org.opensearch.ad.transport.handler.ADSearchHandler;
import org.opensearch.core.action.ActionListener;
import org.opensearch.forecast.constant.ForecastCommonName;
import org.opensearch.forecast.indices.ForecastIndex;
import org.opensearch.forecast.transport.SearchForecastTasksTransportAction;
import org.opensearch.forecast.transport.SearchForecasterTransportAction;
import org.opensearch.forecast.transport.handler.ForecastSearchHandler;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.timeseries.transport.handler.SearchHandler;
import org.opensearch.transport.TransportService;

/** The search actions whose source the caller sends pass it to the handler that picks the client by index. */
public class CallerSourceSearchActionsTests extends OpenSearchTestCase {

    /** One search action, the handler it uses, and the resource type and default index it passes. */
    private record Case(String name, HandledTransportAction<SearchRequest, SearchResponse> action, SearchHandler handler, String type,
        String defaultIndex) {
    }

    @SuppressWarnings("unchecked")
    public void testEachSearchActionUsesTheCallerSourceSearchWithItsDefaultIndex() {
        TransportService transportService = mock(TransportService.class);
        ActionFilters filters = mock(ActionFilters.class);
        when(filters.filters()).thenReturn(new ActionFilter[0]);
        ADSearchHandler adHandler = mock(ADSearchHandler.class);
        ForecastSearchHandler forecastHandler = mock(ForecastSearchHandler.class);
        List<Case> cases = List
            .of(
                new Case(
                    "detectors",
                    new SearchAnomalyDetectorTransportAction(transportService, filters, adHandler),
                    adHandler,
                    ADCommonName.AD_RESOURCE_TYPE,
                    ADCommonName.CONFIG_INDEX
                ),
                new Case(
                    "detector tasks",
                    new SearchADTasksTransportAction(transportService, filters, adHandler),
                    adHandler,
                    ADCommonName.AD_RESOURCE_TYPE,
                    ADCommonName.DETECTION_STATE_INDEX
                ),
                new Case(
                    "forecasters",
                    new SearchForecasterTransportAction(transportService, filters, forecastHandler),
                    forecastHandler,
                    ForecastCommonName.FORECAST_RESOURCE_TYPE,
                    ForecastCommonName.CONFIG_INDEX
                ),
                new Case(
                    "forecast tasks",
                    new SearchForecastTasksTransportAction(transportService, filters, forecastHandler),
                    forecastHandler,
                    ForecastCommonName.FORECAST_RESOURCE_TYPE,
                    ForecastIndex.STATE.getIndexName()
                )
            );
        for (Case c : cases) {
            // A request with indices and one without both go to the caller source search with the default index.
            for (SearchRequest request : List.of(new SearchRequest("index"), new SearchRequest())) {
                ActionListener<SearchResponse> listener = mock(ActionListener.class);
                c.action().execute(mock(Task.class), request, listener);
                verify(c.handler()).searchCallerSource(same(request), same(c.type()), eq(c.defaultIndex()), same(listener));
            }
        }
        verify(adHandler, never()).search(any(), any(), any());
        verify(forecastHandler, never()).search(any(), any(), any());
        verify(adHandler, never()).searchCallerSource(any(), anyString(), any(ActionListener.class));
        verify(forecastHandler, never()).searchCallerSource(any(), anyString(), any(ActionListener.class));
    }
}
