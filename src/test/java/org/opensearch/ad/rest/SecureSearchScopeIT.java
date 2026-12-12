/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.ad.rest;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.message.BasicHeader;
import org.junit.After;
import org.junit.Before;
import org.opensearch.ad.AnomalyDetectorRestTestCase;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.RestClient;
import org.opensearch.commons.rest.SecureRestClientBuilder;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.TimeSeriesAnalyticsPlugin;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

/**
 * The search and delete APIs of the plugin accept on its own indices only a source that reads no other documents, and
 * search other indices with the caller's permissions.
 */
public class SecureSearchScopeIT extends AnomalyDetectorRestTestCase {
    private static final String CALLER = "search_scope_caller";
    private static final String CALLER_ROLE = "search_scope_caller_role";
    private static final String RESULT_PREFIX = "opensearch-ad-plugin-result-scope";
    private static final String LOOKUP_REFUSED = "terms query with a lookup";

    private RestClient callerClient;
    private String otherIndex;
    private String sourceIndex;

    @Override
    @Before
    public void setUp() throws Exception {
        if (!isHttps()) {
            throw new IllegalArgumentException("Secure Tests are running but HTTPS is not set");
        }
        super.setUp();
        long id = System.nanoTime();
        otherIndex = "search-scope-other-" + id;
        sourceIndex = "search-scope-source-" + id;
        put("/" + otherIndex + "/_doc/1?refresh=true", "{\"ids\":[\"visible\",\"hidden\"]}");
        put("/" + sourceIndex, "{\"mappings\":{\"properties\":{\"timestamp\":{\"type\":\"date\"},\"value\":{\"type\":\"double\"}}}}");
        put("/" + sourceIndex + "/_doc/1?refresh=true", "{\"timestamp\":" + System.currentTimeMillis() + ",\"value\":1}");
        // An existing detector makes the config index exist, so an accepted search returns 200.
        createDetector(null);

        // The caller holds the plugin permissions and may read only the plugin indices and the custom result indices
        // that this test creates, with document level security, field level security and a masked field on those.
        TestHelpers
            .makeRequest(
                client(),
                "PUT",
                "/_opendistro/_security/api/roles/" + CALLER_ROLE,
                null,
                TestHelpers
                    .toHttpEntity(
                        "{\"cluster_permissions\":[\"cluster:admin/opendistro/ad/*\",\"cluster:admin/plugin/forecast/*\"],"
                            + "\"index_permissions\":[{\"index_patterns\":[\".opendistro-anomaly-*\",\".opensearch-forecast*\"],"
                            + "\"allowed_actions\":[\"indices:data/read*\",\"indices:admin/mappings/get\",\"indices_monitor\"]},"
                            + "{\"index_patterns\":[\""
                            + RESULT_PREFIX
                            + "*\"],\"dls\":\"{\\\"term\\\":{\\\"detector_id\\\":\\\"visible\\\"}}\","
                            + "\"fls\":[\"~error\"],\"masked_fields\":[\"model_id\"],"
                            + "\"allowed_actions\":[\"indices:data/read*\",\"indices:admin/mappings/get\",\"indices_monitor\"]}]}"
                    ),
                ImmutableList.of(new BasicHeader(HttpHeaders.USER_AGENT, "Kibana"))
            );
        String password = generatePassword(CALLER);
        createUser(CALLER, password, new ArrayList<>());
        createRoleMapping(CALLER_ROLE, new ArrayList<>(Arrays.asList(CALLER)));
        callerClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), CALLER, password)
            .setSocketTimeout(60000)
            .build();
    }

    @After
    public void tearDownCaller() throws IOException {
        if (callerClient != null) {
            callerClient.close();
        }
        if (!isHttps()) {
            return;
        }
        try {
            deleteUser(CALLER);
        } catch (ResponseException e) {
            // setUp failed before the user was created
        }
        for (String path : new String[] {
            "/_opendistro/_security/api/rolesmapping/" + CALLER_ROLE,
            "/_opendistro/_security/api/roles/" + CALLER_ROLE }) {
            try {
                EntityUtils
                    .consume(
                        TestHelpers
                            .makeRequest(
                                client(),
                                "DELETE",
                                path,
                                null,
                                "",
                                ImmutableList.of(new BasicHeader(HttpHeaders.USER_AGENT, "Kibana"))
                            )
                            .getEntity()
                    );
            } catch (ResponseException e) {
                // not created
            }
        }
    }

    public void testTheCallerCannotReadTheOtherIndexDirectly() throws IOException {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> TestHelpers.makeRequest(callerClient, "POST", "/" + otherIndex + "/_search", ImmutableMap.of(), "{}", null)
        );
        assertEquals(RestStatus.FORBIDDEN.getStatus(), e.getResponse().getStatusLine().getStatusCode());
    }

    /** A terms lookup into an index the caller cannot read is refused by every search and delete API of the plugin. */
    public void testALookupIntoAnotherIndexIsRefused() throws IOException {
        String lookup = "{\"query\":{\"bool\":{\"filter\":[{\"terms\":{\"detector_id\":{\"index\":\""
            + otherIndex
            + "\",\"id\":\"1\",\"path\":\"ids\"}}}]}}}";
        String ad = TimeSeriesAnalyticsPlugin.AD_BASE_DETECTORS_URI;
        String forecast = TimeSeriesAnalyticsPlugin.FORECAST_FORECASTERS_URI;
        for (String[] call : List
            .of(
                new String[] { "POST", ad + "/_search" },
                new String[] { "POST", ad + "/tasks/_search" },
                new String[] { "POST", ad + "/results/_search" },
                new String[] { "DELETE", ad + "/results" },
                new String[] { "POST", forecast + "/_search" },
                new String[] { "POST", forecast + "/tasks/_search" }
            )) {
            String what = call[0] + " " + call[1];
            ResponseException e = expectThrows(
                ResponseException.class,
                what,
                () -> TestHelpers.makeRequest(callerClient, call[0], call[1], ImmutableMap.of(), lookup, null)
            );
            assertEquals(what + ": " + e.getMessage(), RestStatus.BAD_REQUEST.getStatus(), e.getResponse().getStatusLine().getStatusCode());
            assertTrue(what + ": " + e.getMessage(), e.getMessage().contains(LOOKUP_REFUSED));
        }
    }

    /** The query shapes that OpenSearch Dashboards sends still work. */
    public void testTheDashboardsSearchesAreAccepted() throws IOException {
        String configs = "{\"from\":0,\"size\":10,\"query\":{\"bool\":{\"must\":[{\"query_string\":{\"default_field\":\"name\","
            + "\"query\":\"*\"}}]}},\"sort\":[{\"name.keyword\":{\"order\":\"asc\"}}]}";
        Response response = TestHelpers
            .makeRequest(
                callerClient,
                "POST",
                TimeSeriesAnalyticsPlugin.AD_BASE_DETECTORS_URI + "/_search",
                ImmutableMap.of(),
                configs,
                null
            );
        assertEquals(RestStatus.OK.getStatus(), response.getStatusLine().getStatusCode());

        String results = "{\"size\":0,\"query\":{\"bool\":{\"filter\":[{\"range\":{\"execution_end_time\":{\"gte\":0}}}]}},"
            + "\"aggs\":{\"by_detector\":{\"terms\":{\"field\":\"detector_id\"},\"aggs\":{\"max_grade\":{\"max\":"
            + "{\"field\":\"anomaly_grade\"}}}}}}";
        response = TestHelpers
            .makeRequest(
                callerClient,
                "POST",
                TimeSeriesAnalyticsPlugin.AD_BASE_DETECTORS_URI + "/results/_search",
                ImmutableMap.of(),
                results,
                null
            );
        assertEquals(RestStatus.OK.getStatus(), response.getStatusLine().getStatusCode());
    }

    /**
     * A search of only custom result indices runs as the caller, so document level security, field level security and
     * field masking on those indices apply to it.
     */
    @SuppressWarnings("unchecked")
    public void testACustomResultIndexSearchAppliesTheCallerSecurity() throws Exception {
        // With resource sharing the caller cannot see the detector that names the custom result index.
        assumeFalse("covers the deployment without resource sharing", isResourceSharingFeatureEnabled());
        String resultIndex = RESULT_PREFIX + System.nanoTime();
        createDetector(resultIndex);
        for (String detector : new String[] { "visible", "hidden" }) {
            TestHelpers
                .makeRequest(
                    client(),
                    "POST",
                    "/" + resultIndex + "/_doc?refresh=true",
                    ImmutableMap.of(),
                    TestHelpers
                        .toHttpEntity(
                            String
                                .format(
                                    Locale.ROOT,
                                    "{\"detector_id\":\"%s\",\"anomaly_grade\":0.5,\"error\":\"e-%s\",\"model_id\":\"m-%s\","
                                        + "\"execution_end_time\":%d}",
                                    detector,
                                    detector,
                                    detector,
                                    System.currentTimeMillis()
                                )
                        ),
                    null
                );
        }

        Response response = TestHelpers
            .makeRequest(
                callerClient,
                "POST",
                TimeSeriesAnalyticsPlugin.AD_BASE_DETECTORS_URI + "/results/_search/" + resultIndex,
                ImmutableMap.of("only_query_custom_result_index", "true"),
                "{\"query\":{\"match_all\":{}}}",
                null
            );
        Map<String, Object> hits = (Map<String, Object>) entityAsMap(response).get("hits");
        List<Map<String, Object>> found = (List<Map<String, Object>>) hits.get("hits");
        assertEquals(hits.toString(), 1, found.size());
        Map<String, Object> source = (Map<String, Object>) found.get(0).get("_source");
        assertEquals("visible", source.get("detector_id"));
        assertFalse(source.toString(), source.containsKey("error"));
        assertNotNull(source.get("model_id"));
        assertNotEquals("m-visible", source.get("model_id"));
    }

    private void put(String path, String body) throws IOException {
        TestHelpers.makeRequest(client(), "PUT", path, ImmutableMap.of(), TestHelpers.toHttpEntity(body), null);
    }

    private void createDetector(String resultIndex) throws IOException {
        String detector = String
            .format(
                Locale.ROOT,
                "{\"name\":\"search-scope-%d\",\"time_field\":\"timestamp\",\"indices\":[\"%s\"],"
                    + "\"feature_attributes\":[{\"feature_name\":\"max_value\",\"feature_enabled\":true,"
                    + "\"aggregation_query\":{\"max_value\":{\"max\":{\"field\":\"value\"}}}}],"
                    + "\"detection_interval\":{\"period\":{\"interval\":1,\"unit\":\"Minutes\"}},"
                    + "\"window_delay\":{\"period\":{\"interval\":1,\"unit\":\"Minutes\"}}%s}",
                System.nanoTime(),
                sourceIndex,
                resultIndex == null ? "" : ",\"result_index\":\"" + resultIndex + "\""
            );
        Response response = TestHelpers
            .makeRequest(
                client(),
                "POST",
                TimeSeriesAnalyticsPlugin.AD_BASE_DETECTORS_URI + "?refresh=true",
                ImmutableMap.of(),
                TestHelpers.toHttpEntity(detector),
                null
            );
        assertNotNull(entityAsMap(response).get("_id"));
    }
}
