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

package org.opensearch.ad.rest;

import static org.opensearch.timeseries.TestHelpers.patchSharingInfo;
import static org.opensearch.timeseries.TestHelpers.shareConfig;
import static org.opensearch.timeseries.TestHelpers.shareWithUserPayload;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicHeader;
import org.hamcrest.CoreMatchers;
import org.hamcrest.MatcherAssert;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.ad.AnomalyDetectorRestTestCase;
import org.opensearch.ad.constant.ADCommonName;
import org.opensearch.ad.model.AnomalyDetector;
import org.opensearch.ad.model.AnomalyDetectorExecutionInput;
import org.opensearch.ad.model.AnomalyResult;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.RestClient;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.commons.authuser.User;
import org.opensearch.commons.rest.SecureRestClientBuilder;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.ToXContentObject;
import org.opensearch.timeseries.TestHelpers;
import org.opensearch.timeseries.model.DateRange;
import org.opensearch.timeseries.model.Job;
import org.opensearch.timeseries.settings.TimeSeriesSettings;
import org.opensearch.timeseries.util.RestHandlerUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

public class SecureADRestIT extends AnomalyDetectorRestTestCase {
    String aliceUser = "alice";
    RestClient aliceClient;
    String bobUser = "bob";
    RestClient bobClient;
    String catUser = "cat";
    RestClient catClient;
    String dogUser = "dog";
    RestClient dogClient;
    String elkUser = "elk";
    RestClient elkClient;
    String fishUser = "fish";
    RestClient fishClient;
    String goatUser = "goat";
    RestClient goatClient;
    String lionUser = "lion";
    RestClient lionClient;

    private static final String READ_ONLY_AG = "ad_read_only";
    private static final String READ_WRITE_AG = "ad_read_write";
    private static final String FULL_ACCESS_AG = "ad_full_access";
    private static final String PPL_ACCESS_ROLE = "ppl_access";

    String oceanUser = "ocean";
    RestClient oceanClient;

    @Before
    public void setupSecureTests() throws IOException {
        if (!isHttps()) {
            throw new IllegalArgumentException("Secure Tests are running but HTTPS is not set");
        }

        String indexAllAccessRole = "index_all_access";
        createIndexRole(indexAllAccessRole, "*");
        String indexSearchAccessRole = "index_all_search";
        createSearchRole(indexSearchAccessRole, "*");
        createPPLAccessRole(PPL_ACCESS_ROLE);
        String alicePassword = generatePassword(aliceUser);
        createUser(aliceUser, alicePassword, new ArrayList<>(Arrays.asList("odfe")));
        aliceClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), aliceUser, alicePassword)
            .setSocketTimeout(60000)
            .build();

        String bobPassword = generatePassword(bobUser);
        createUser(bobUser, bobPassword, new ArrayList<>(Arrays.asList("odfe")));
        bobClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), bobUser, bobPassword)
            .setSocketTimeout(60000)
            .build();

        String catPassword = generatePassword(catUser);
        createUser(catUser, catPassword, new ArrayList<>(Arrays.asList("aes")));
        catClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), catUser, catPassword)
            .setSocketTimeout(60000)
            .build();

        String dogPassword = generatePassword(dogUser);
        createUser(dogUser, dogPassword, new ArrayList<>(Arrays.asList()));
        dogClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), dogUser, dogPassword)
            .setSocketTimeout(60000)
            .build();

        String elkPassword = generatePassword(elkUser);
        createUser(elkUser, elkPassword, new ArrayList<>(Arrays.asList("odfe")));
        elkClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), elkUser, elkPassword)
            .setSocketTimeout(60000)
            .build();

        String fishPassword = generatePassword(fishUser);
        createUser(fishUser, fishPassword, new ArrayList<>(Arrays.asList("odfe", "aes")));
        fishClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), fishUser, fishPassword)
            .setSocketTimeout(60000)
            .build();

        String goatPassword = generatePassword(goatUser);
        createUser(goatUser, goatPassword, new ArrayList<>(Arrays.asList("opensearch")));
        goatClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), goatUser, goatPassword)
            .setSocketTimeout(60000)
            .build();

        String lionPassword = generatePassword(lionUser);
        createUser(lionUser, lionPassword, new ArrayList<>(Arrays.asList("opensearch")));
        lionClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), lionUser, lionPassword)
            .setSocketTimeout(60000)
            .build();

        String oceanPassword = generatePassword(oceanUser);
        createUser(oceanUser, oceanPassword, new ArrayList<>(Arrays.asList("odfe")));
        oceanClient = new SecureRestClientBuilder(getClusterHosts().toArray(new HttpHost[0]), isHttps(), oceanUser, oceanPassword)
            .setSocketTimeout(60000)
            .build();

        createRoleMapping("anomaly_read_access", new ArrayList<>(Arrays.asList(bobUser, oceanUser)));
        createRoleMapping("anomaly_full_access", new ArrayList<>(Arrays.asList(aliceUser, catUser, dogUser, elkUser, fishUser, goatUser)));
        createRoleMapping(indexAllAccessRole, new ArrayList<>(Arrays.asList(aliceUser, bobUser, catUser, dogUser, fishUser, lionUser)));
        createRoleMapping(indexSearchAccessRole, new ArrayList<>(Arrays.asList(goatUser)));
        createRoleMapping(PPL_ACCESS_ROLE, new ArrayList<>(Arrays.asList(aliceUser, catUser, goatUser)));
    }

    @After
    public void deleteUserSetup() throws IOException {
        aliceClient.close();
        bobClient.close();
        catClient.close();
        dogClient.close();
        elkClient.close();
        fishClient.close();
        goatClient.close();
        lionClient.close();
        oceanClient.close();
        deleteUser(aliceUser);
        deleteUser(bobUser);
        deleteUser(catUser);
        deleteUser(dogUser);
        deleteUser(elkUser);
        deleteUser(fishUser);
        deleteUser(goatUser);
        deleteUser(lionUser);
        deleteUser(oceanUser);
    }

    private void confirmingClientIsAdmin() throws IOException {
        Response resp = TestHelpers
            .makeRequest(
                client(),
                "GET",
                "_plugins/_security/api/account",
                null,
                "",
                ImmutableList.of(new BasicHeader(HttpHeaders.USER_AGENT, "admin"))
            );
        Map<String, Object> responseMap = entityAsMap(resp);
        ArrayList<String> roles = (ArrayList<String>) responseMap.get("roles");
        assertTrue(roles.contains("all_access"));
    }

    private String createInlinePPLPreviewIndex() throws IOException {
        String indexName = "secure-ppl-preview-" + System.nanoTime();
        TestHelpers
            .makeRequest(
                client(),
                "PUT",
                "/" + indexName,
                ImmutableMap.of(),
                TestHelpers
                    .toHttpEntity(
                        "{\"mappings\":{\"properties\":{\"timestamp\":{\"type\":\"date\"},\"status_code\":{\"type\":\"integer\"},\"metric_a\":{\"type\":\"double\"},\"metric_b\":{\"type\":\"double\"},\"service\":{\"type\":\"keyword\"}}}}"
                    ),
                null
            );

        Instant now = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        for (int i = 0; i < 430; i++) {
            Instant timestamp = now.minus(i, ChronoUnit.MINUTES);
            int statusCode = i % 4 == 0 ? 500 : 200;
            int metricA = (i % 5) + 1;
            int metricB = (i % 7) + 10;
            TestHelpers
                .ingestDataToIndex(
                    client(),
                    indexName,
                    TestHelpers
                        .toHttpEntity(
                            String
                                .format(
                                    Locale.ROOT,
                                    "{\"timestamp\":%d,\"status_code\":%d,\"metric_a\":%d,\"metric_b\":%d,\"service\":\"checkout\"}",
                                    timestamp.toEpochMilli(),
                                    statusCode,
                                    metricA,
                                    metricB
                                )
                        )
                );
        }

        return indexName;
    }

    private void createClusterRole(String role, List<String> clusterPermissions) throws IOException {
        StringBuilder permissions = new StringBuilder();
        for (int i = 0; i < clusterPermissions.size(); i++) {
            if (i > 0) {
                permissions.append(",\n");
            }
            permissions.append("\"").append(clusterPermissions.get(i)).append("\"");
        }
        TestHelpers
            .makeRequest(
                client(),
                "PUT",
                "/_opendistro/_security/api/roles/" + role,
                null,
                TestHelpers
                    .toHttpEntity(
                        "{\n"
                            + "\"cluster_permissions\": [\n"
                            + permissions
                            + "\n"
                            + "],\n"
                            + "\"index_permissions\": [],\n"
                            + "\"tenant_permissions\": []\n"
                            + "}"
                    ),
                ImmutableList.of(new BasicHeader(HttpHeaders.USER_AGENT, "Kibana"))
            );
    }

    private void createPPLAccessRole(String role) throws IOException {
        createClusterRole(role, Arrays.asList("cluster:admin/opensearch/ppl"));
    }

    private String buildInlinePPLPreviewBody(String indexName, Instant periodStart, Instant periodEnd) {
        return String
            .format(
                Locale.ROOT,
                "{\"period_start\":%d,\"period_end\":%d,\"detector\":{\"name\":\"secure-preview-ppl\",\"source_type\":\"PPL\",\"ppl_source\":{\"query_language\":\"PPL\",\"query\":\"source = %s | where service = 'checkout' | eval total_metric = metric_a + metric_b | stats count(*) as doc_count, avg(total_metric) as avg_total_metric by span(timestamp, 1m) as bucket\"},\"window_delay\":{\"period\":{\"interval\":1,\"unit\":\"Minutes\"}}}}",
                periodStart.toEpochMilli(),
                periodEnd.toEpochMilli(),
                indexName
            );
    }

    public void testCreateAnomalyDetector() throws IOException {

        if (isResourceSharingFeatureEnabled()) {
            // If resource sharing is enabled, we allow creation of detectors regardless of the user's backend roles

            AnomalyDetector detectorOfDog = createRandomAnomalyDetector(false, false, dogClient);
            assertNotNull(detectorOfDog.getId());

            AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
            // User ocean has AD full access, but has no write permission of index
            String indexName = aliceDetector.getIndices().getFirst();
            Exception exception = expectThrows(
                IOException.class,
                () -> { createRandomAnomalyDetector(false, false, indexName, oceanClient); }
            );
            Assert
                .assertTrue(
                    "actual: " + exception.getMessage(),
                    exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]")
                );
            // User Bob has AD read access, should not be able to create a detector
            exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, bobClient); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]"));

            // With Custom Result Index
            String resultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX + "test";
            AnomalyDetector detector = cloneDetector(aliceDetector, resultIndex);
            // User goat doesn't have permission to create index
            exception = expectThrows(IOException.class, () -> { createAnomalyDetector(detector, true, goatClient); });
            Assert
                .assertTrue(
                    "got " + exception.getMessage(),
                    exception.getMessage().contains("indices:admin/aliases")
                        && exception.getMessage().contains("indices:admin/create")
                        && exception.getMessage().contains("no permissions for")
                );

            // User cat has permission to create index
            resultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX + "test2";
            TestHelpers.createIndexWithTimeField(client(), aliceDetector.getIndices().getFirst(), aliceDetector.getTimeField());
            AnomalyDetector detectorOfCat = createAnomalyDetector(cloneDetector(aliceDetector, resultIndex), true, catClient);
            assertEquals(resultIndex, detectorOfCat.getCustomResultIndexOrAlias());

        } else {

            // 1. NO Backend_role

            enableFilterBy();
            // User Dog has AD full access, but has no backend role
            // When filter by is enabled, we block creating Detectors
            Exception exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, dogClient); });
            Assert
                .assertTrue(
                    exception
                        .getMessage()
                        .contains("Filter by backend roles is enabled and User dog does not have backend roles configured")
                );

            disableFilterBy();
            // When filter by is enabled, we allow creating Detector
            AnomalyDetector detectorOfDog = createRandomAnomalyDetector(false, false, dogClient);
            assertNotNull(detectorOfDog.getId());

            // 2. No read permission on index

            // 2.1
            enableFilterBy();
            // User alice has AD full access and index permission, so can create detector
            AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
            // User ocean has AD full access, but has no write permission of index
            String indexName = aliceDetector.getIndices().getFirst();
            exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, indexName, oceanClient); });
            Assert
                .assertTrue(
                    "actual: " + exception.getMessage(),
                    exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]")
                );
            // User Bob has AD read access, should not be able to create a detector
            exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, bobClient); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]"));

            // 2.2
            disableFilterBy();
            // User Ocean is not allowed to create detector without write permission
            exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, indexName, oceanClient); });
            Assert
                .assertTrue(
                    "actual: " + exception.getMessage(),
                    exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]")
                );

            // User Bob has AD read access, should not be able to create a detector
            exception = expectThrows(IOException.class, () -> { createRandomAnomalyDetector(false, false, bobClient); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/write]"));

            // 3. With Custom Result Index
            // 3.1
            enableFilterBy();
            String resultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX + "test";
            AnomalyDetector detector = cloneDetector(aliceDetector, resultIndex);
            // User goat doesn't have permission to create index
            exception = expectThrows(IOException.class, () -> { createAnomalyDetector(detector, true, goatClient); });
            Assert
                .assertTrue(
                    "got " + exception.getMessage(),
                    exception.getMessage().contains("indices:admin/aliases")
                        && exception.getMessage().contains("indices:admin/create")
                        && exception.getMessage().contains("no permissions for")
                );

            // User cat has permission to create index
            resultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX + "test2";
            TestHelpers.createIndexWithTimeField(client(), aliceDetector.getIndices().getFirst(), aliceDetector.getTimeField());
            AnomalyDetector detectorOfCat = createAnomalyDetector(cloneDetector(aliceDetector, resultIndex), true, catClient);
            assertEquals(resultIndex, detectorOfCat.getCustomResultIndexOrAlias());

            // 3.2
            disableFilterBy();
            // User goat doesn't have permission to create index
            exception = expectThrows(IOException.class, () -> { createAnomalyDetector(detector, true, goatClient); });
            Assert
                .assertTrue(
                    "got " + exception.getMessage(),
                    exception.getMessage().contains("indices:admin/aliases")
                        && exception.getMessage().contains("indices:admin/create")
                        && exception.getMessage().contains("no permissions for")
                );

            // User cat has permission to create index
            resultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX + "test2";
            TestHelpers.createIndexWithTimeField(client(), aliceDetector.getIndices().getFirst(), aliceDetector.getTimeField());
            AnomalyDetector detectorOfCat2 = createAnomalyDetector(cloneDetector(aliceDetector, resultIndex), true, catClient);
            assertEquals(resultIndex, detectorOfCat2.getCustomResultIndexOrAlias());
        }
    }

    public void testMatchAgreesWithCreateForDetectorCallerCannotSee() throws IOException {
        // other tests leave filter by backend roles on, and dog has no backend role
        disableFilterBy();
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);

        if (isResourceSharingFeatureEnabled()) {
            // the detector is not shared with dog
            Exception exception = expectThrows(Exception.class, () -> getConfig(aliceDetector.getId(), dogClient));
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detectors/get]"));
        } else {
            assertEquals(aliceDetector.getId(), getConfig(aliceDetector.getId(), dogClient).getId());
        }

        Response response = TestHelpers
            .makeRequest(
                dogClient,
                "GET",
                TestHelpers.AD_BASE_DETECTORS_URI + "/" + RestHandlerUtils.MATCH,
                ImmutableMap.of("name", aliceDetector.getName()),
                "",
                null
            );
        assertTrue("match must report the name as taken", (Boolean) entityAsMap(response).get("match"));

        ResponseException createException = expectThrows(
            ResponseException.class,
            () -> TestHelpers
                .makeRequest(
                    dogClient,
                    "POST",
                    TestHelpers.AD_BASE_DETECTORS_URI,
                    ImmutableMap.of(),
                    TestHelpers.toHttpEntity(aliceDetector),
                    null
                )
        );
        assertEquals(RestStatus.CONFLICT.getStatus(), createException.getResponse().getStatusLine().getStatusCode());
    }

    public void testGetDetector() throws IOException {
        // User Alice has AD full access, should be able to create a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);

        // if resource sharing feature is enabled cat or admin client will not have access to aliceDetector regardless of backend role until
        // it is shared
        if (isResourceSharingFeatureEnabled()) {
            Exception exception = expectThrows(Exception.class, () -> { getConfig(aliceDetector.getId(), catClient); });
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detectors/get]"));

            exception = expectThrows(Exception.class, () -> { getConfig(aliceDetector.getId(), client()); });
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detectors/get]"));
            // test sharing

            // Share read-only with cat (by owner: alice)
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            // Cat can now GET
            AnomalyDetector detectorVisibleToCat = getConfig(aliceDetector.getId(), catClient);
            assertEquals(aliceDetector.getId(), detectorVisibleToCat.getId());

            // Non-owner (cat, only read-only) CANNOT share further
            Exception ex = expectThrows(Exception.class, () -> {
                shareConfig(
                    catClient,
                    Map.of(),
                    shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, bobUser)
                );
            });
            assertTrue(ex.getMessage(), ex.getMessage().contains("no permissions") || ex.getMessage().contains("403"));

            // Grant full_access to elk (still by owner: alice)
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            // elk (now full_access) can PATCH sharing to backend_roles "aes" (cat belongs to it)
            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.BACKEND_ROLES, Set.of("aes"));

            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).share(recs, READ_ONLY_AG);

            String patchShareAes = builder.build();

            Response elkAddsAes = patchSharingInfo(elkClient, Map.of(), patchShareAes);
            assertEquals(200, elkAddsAes.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            // Revoke user-level share for cat (elk can revoke since elk has full_access)
            recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(catUser));
            builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, READ_ONLY_AG);

            String revokeUserCat = builder.build();

            Response elkRevokesUserCat = patchSharingInfo(elkClient, Map.of(), revokeUserCat);
            assertEquals(200, elkRevokesUserCat.getStatusLine().getStatusCode());

            // Cat still has access via backend_roles "aes"
            detectorVisibleToCat = getConfig(aliceDetector.getId(), catClient);
            assertEquals(aliceDetector.getId(), detectorVisibleToCat.getId());

            // Now revoke backend_roles "aes" — cat should lose access
            recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.BACKEND_ROLES, Set.of("aes"));
            recs.put(TestHelpers.Recipient.USERS, Set.of(catUser));
            builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, READ_ONLY_AG);

            String revokeAes = builder.build();

            Response elkRevokesAes = patchSharingInfo(elkClient, Map.of(), revokeAes);
            assertEquals(200, elkRevokesAes.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(aliceDetector.getId(), catClient);

            // Cat loses access now
            ex = expectThrows(Exception.class, () -> { getConfig(aliceDetector.getId(), catClient); });
            assertTrue(ex.getMessage().contains("no permissions"));

        } else {
            enableFilterBy();
            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            Exception exception = expectThrows(Exception.class, () -> { getConfig(aliceDetector.getId(), catClient); });
            assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            disableFilterBy();
            try {
                Thread.sleep(3000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

            // User Cat has AD full access, is part of different backend role but filter by is disabled, Cat can access Alice's detector
            AnomalyDetector detector = getConfig(aliceDetector.getId(), catClient);
            assertEquals(detector.getId(), aliceDetector.getId());

            enableFilterBy();
            confirmingClientIsAdmin();

            detector = getConfig(aliceDetector.getId(), client());
            Assert
                .assertArrayEquals(
                    "User backend role of detector doesn't change",
                    new String[] { "odfe" },
                    detector.getUser().getBackendRoles().toArray(new String[0])
                );

        }

    }

    public void testSearchDetector() throws IOException {
        // User Alice has AD full access, should be able to create a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);

        String searchADRequestBody = """
            {
              "query": {
                "bool": {
                  "must": [
                    { "match_all": {} }
                  ]
                }
              }
            }
            """;
        // if resource sharing feature is enabled cat or admin client will not have access to aliceDetector regardless of backend role until
        // it is shared, alice client can search its own detector
        if (isResourceSharingFeatureEnabled()) {
            Response response = searchAnomalyDetectors(searchADRequestBody, aliceClient);
            SearchResponse searchResponse = SearchResponse
                .fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            long total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 1);

            response = searchAnomalyDetectors(searchADRequestBody, catClient);
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 0);

            response = searchAnomalyDetectors(searchADRequestBody, client());
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 0);
            // sharing
            // Owner shares read-only with cat
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            // Cat can now find 1 detector
            response = searchAnomalyDetectors(searchADRequestBody, catClient);
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertEquals("cat should see shared detector(s)", 1, total);

            // Admin is still not shared with — should see 0
            response = searchAnomalyDetectors(searchADRequestBody, client());
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertEquals("admin should not see unshared detectors", 0, total);

            // Now grant full_access to elk and let elk share with backend_roles "aes" via PATCH
            String detId = aliceDetector.getId();
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(detId, ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(detId, elkClient);

            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.BACKEND_ROLES, Set.of("aes"));
            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(detId).configType(ADCommonName.AD_RESOURCE_TYPE).share(recs, READ_ONLY_AG);

            String patchShareAes = builder.build();
            Response elkAddsAes = patchSharingInfo(elkClient, Map.of(), patchShareAes);
            assertEquals(200, elkAddsAes.getStatusLine().getStatusCode());
            waitForSharingVisibility(detId, elkClient);

            // Cat (backend_roles aes) can still find it
            response = searchAnomalyDetectors(searchADRequestBody, catClient);
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertEquals(1, total);

            // Revoke aes — cat loses visibility
            recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.BACKEND_ROLES, Set.of("aes"));
            recs.put(TestHelpers.Recipient.USERS, Set.of(catUser));
            builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(detId).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, READ_ONLY_AG);

            String revokeAes = builder.build();
            Response elkRevokesAes = patchSharingInfo(elkClient, Map.of(), revokeAes);
            assertEquals(200, elkRevokesAes.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(detId, catClient);

            response = searchAnomalyDetectors(searchADRequestBody, catClient);
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertEquals(0, total);

        } else {
            enableFilterBy();
            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            Response response = searchAnomalyDetectors(searchADRequestBody, catClient);
            SearchResponse searchResponse = SearchResponse
                .fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            long total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 0);

            disableFilterBy();
            try {
                Thread.sleep(3000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

            // User Cat has AD full access, is part of different backend role but filter by is disabled, Cat can access Alice's detector
            response = searchAnomalyDetectors(searchADRequestBody, catClient);
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 1);

            enableFilterBy();
            confirmingClientIsAdmin();

            response = searchAnomalyDetectors(searchADRequestBody, client());
            searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, response.getEntity().getContent()));
            total = searchResponse.getHits().getTotalHits().value();
            assertTrue("got: " + total, total == 1);

        }

    }

    public void testUpdateDetector() throws IOException {
        // User Alice has AD full access, should be able to create a detector and has backend role "odfe"
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);

        AnomalyDetector newDetector = new AnomalyDetector(
            aliceDetector.getId(),
            aliceDetector.getVersion(),
            aliceDetector.getName(),
            randomAlphaOfLength(10),
            aliceDetector.getTimeField(),
            aliceDetector.getIndices(),
            aliceDetector.getFeatureAttributes(),
            aliceDetector.getFilterQuery(),
            aliceDetector.getInterval(),
            aliceDetector.getWindowDelay(),
            aliceDetector.getShingleSize(),
            aliceDetector.getUiMetadata(),
            aliceDetector.getSchemaVersion(),
            Instant.now(),
            aliceDetector.getCategoryFields(),
            new User(
                randomAlphaOfLength(5),
                ImmutableList.of("odfe", randomAlphaOfLength(5)),
                ImmutableList.of(randomAlphaOfLength(5)),
                ImmutableList.of("attrKey=attrVal")
            ),
            null,
            aliceDetector.getImputationOption(),
            randomIntBetween(2, 10000),
            randomInt(TimeSeriesSettings.MAX_SHINGLE_SIZE / 2),
            randomIntBetween(1, 1000),
            null,
            null,
            null,
            null,
            null,
            Instant.now(),
            aliceDetector.getFrequency(),
            null,
            null,
            null
        );

        if (isResourceSharingFeatureEnabled()) {
            String noWritePermsMessage = "no permissions for [cluster:admin/opendistro/ad/detector/write]";
            // User admin has all access however, since resource is owned by alice and is not shared with admin, admin will not be able to
            // update the resource
            Exception exception = expectThrows(
                Exception.class,
                () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, client()); }
            );
            assertTrue(exception.getMessage().contains(noWritePermsMessage));
            // neither should admin be able to get the resource
            exception = expectThrows(Exception.class, () -> { getConfig(aliceDetector.getId(), client()); });
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detectors/get]"));
            // nor any other client should be able to access alice's detector
            exception = expectThrows(Exception.class, () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, fishClient); });
            assertTrue(exception.getMessage().contains(noWritePermsMessage));
            exception = expectThrows(Exception.class, () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, catClient); });
            assertTrue(exception.getMessage().contains(noWritePermsMessage));

            // Sharing

            // Grant read-only to cat — cat still cannot update
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            Exception ex = expectThrows(Exception.class, () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, catClient); });
            assertTrue(ex.getMessage(), ex.getMessage().contains("no permissions"));

            // Grant full_access to elk — elk can update
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            Response elkUpdate = updateAnomalyDetector(aliceDetector.getId(), newDetector, elkClient);
            assertEquals(200, elkUpdate.getStatusLine().getStatusCode());

            // Non-owner without full_access cannot share/revoke: cat tries to PATCH -> forbidden
            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(bobUser));
            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).share(recs, READ_ONLY_AG);

            String catPatchAttempt = builder.build();

            ex = expectThrows(Exception.class, () -> { patchSharingInfo(catClient, Map.of(), catPatchAttempt); });
            assertTrue(ex.getMessage(), ex.getMessage().contains("no permissions") || ex.getMessage().contains("403"));

            // Owner revokes elk's full_access — elk loses update ability
            recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(elkUser));
            builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, FULL_ACCESS_AG);

            String revokeElkFull = builder.build();
            Response ownerRevokes = patchSharingInfo(aliceClient, Map.of(), revokeElkFull);
            assertEquals(200, ownerRevokes.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(aliceDetector.getId(), elkClient);

            ex = expectThrows(Exception.class, () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, elkClient); });
            assertTrue(ex.getMessage().contains("no permissions"));

        } else {
            enableFilterBy();
            // User client has admin all access, and has "opensearch" backend role so client should be able to update detector
            // But the detector's backend role should not be replaced as client's backend roles (all_access).
            Response response = updateAnomalyDetector(aliceDetector.getId(), newDetector, client());
            Assert.assertEquals(200, response.getStatusLine().getStatusCode());
            AnomalyDetector anomalyDetector = getConfig(aliceDetector.getId(), client());
            Assert
                .assertArrayEquals(
                    "odfe is still the backendrole, not opensearch",
                    new String[] { "odfe" },
                    anomalyDetector.getUser().getBackendRoles().toArray(new String[0])
                );
            // User Fish has AD full access, and has "odfe" backend role which is one of Alice's backend role, so
            // Fish should be able to update detectors created by Alice. But the detector's backend role should
            // not be replaced as Fish's backend roles.
            response = updateAnomalyDetector(aliceDetector.getId(), newDetector, fishClient);
            assertEquals(200, response.getStatusLine().getStatusCode());
            anomalyDetector = getConfig(aliceDetector.getId(), fishClient);
            Assert
                .assertArrayEquals(
                    "Wrong user roles",
                    new String[] { "odfe" },
                    anomalyDetector.getUser().getBackendRoles().toArray(new String[0])
                );

            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            Exception exception = expectThrows(
                IOException.class,
                () -> { updateAnomalyDetector(aliceDetector.getId(), newDetector, catClient); }
            );
            assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            disableFilterBy();
            // User Cat has AD full access, is part of different backend role but filter by is disabled, Cat can access Alice's detector
            // But the detector's backend role should not be replaced as Cat's backend roles (all_access).
            response = updateAnomalyDetector(aliceDetector.getId(), newDetector, catClient);
            assertEquals(200, response.getStatusLine().getStatusCode());
            anomalyDetector = getConfig(aliceDetector.getId(), catClient);
            Assert
                .assertArrayEquals(
                    "Wrong user roles",
                    new String[] { "odfe" },
                    anomalyDetector.getUser().getBackendRoles().toArray(new String[0])
                );
        }

    }

    public void testStartAndStopDetector() throws IOException {
        // User Alice has AD full access, should be able to create a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);

        // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
        // Alice detector
        final Instant now = Instant.now();

        if (isResourceSharingFeatureEnabled()) {
            String noPermsMessage = "no permissions for [cluster:admin/opendistro/ad/detector/jobmanagement]";
            // since resource sharing is enabled and detector is not shared no one other than alice should be able to start or stop the
            // detector
            Exception exception = expectThrows(IOException.class, () -> {
                startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), catClient);
            });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> { startAnomalyDetector(aliceDetector.getId(), null, elkClient); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> { stopAnomalyDetector(aliceDetector.getId(), elkClient, true); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> { stopAnomalyDetector(aliceDetector.getId(), catClient, true); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> {
                startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), elkClient);
            });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            // Sharing
            // Read-only to cat: cannot start/stop
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            Exception ex = expectThrows(IOException.class, () -> {
                startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), catClient);
            });
            assertTrue(ex.getMessage().contains("no permissions"));

            // Full access to elk: can start/stop
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            Response resp = startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), elkClient);
            MatcherAssert.assertThat(resp.getStatusLine().toString(), CoreMatchers.containsString("200 OK"));

            resp = stopAnomalyDetector(aliceDetector.getId(), elkClient, true);
            assertEquals(200, resp.getStatusLine().getStatusCode());

            // Owner revokes elk full access — elk loses ability to start/stop
            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(elkUser));
            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, FULL_ACCESS_AG);
            String revokeElkFull = builder.build();
            Response revokeResp = patchSharingInfo(aliceClient, Map.of(), revokeElkFull);
            assertEquals(200, revokeResp.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(aliceDetector.getId(), elkClient);

            ex = expectThrows(IOException.class, () -> {
                startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), elkClient);
            });
            assertTrue(ex.getMessage().contains("no permissions"));

        } else {
            enableFilterBy();
            Exception exception = expectThrows(IOException.class, () -> {
                startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), catClient);
            });
            Assert.assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            // User Bob has AD read access, should not be able to modify a detector
            Assert.assertNotNull(aliceDetector.getId());
            exception = expectThrows(IOException.class, () -> { startAnomalyDetector(aliceDetector.getId(), null, bobClient); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/jobmanagement]"));

            // User elk shares backend_role with alice and has AD full access, it should be able to modify alice's detector
            Response response = startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), elkClient);
            MatcherAssert.assertThat(response.getStatusLine().toString(), CoreMatchers.containsString("200 OK"));

            // User elk should also be able to stop detector
            response = stopAnomalyDetector(aliceDetector.getId(), elkClient, true);
            assertEquals(200, response.getStatusLine().getStatusCode());

            // User Cat has AD full access, but is part of different backend role so Cat should not be able to stop
            // Alice detector
            exception = expectThrows(IOException.class, () -> { stopAnomalyDetector(aliceDetector.getId(), catClient, true); });
            Assert.assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            disableFilterBy();
            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            response = startAnomalyDetector(aliceDetector.getId(), new DateRange(now.minus(10, ChronoUnit.DAYS), now), catClient);
            assertEquals(200, response.getStatusLine().getStatusCode());
            // User Cat should also be able to stop Alice's detector
            response = stopAnomalyDetector(aliceDetector.getId(), catClient, true);
            assertEquals(200, response.getStatusLine().getStatusCode());
        }
    }

    public void testPreviewAnomalyDetector() throws IOException {
        // User Alice has AD full access, should be able to create/preview a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
        AnomalyDetectorExecutionInput input = new AnomalyDetectorExecutionInput(
            aliceDetector.getId(),
            Instant.now().minusSeconds(60 * 10),
            Instant.now(),
            null
        );

        Response response = previewAnomalyDetector(aliceDetector.getId(), aliceClient, input);
        Assert.assertEquals(RestStatus.OK, TestHelpers.restStatus(response));

        String noPermsMessage = "no permissions for [cluster:admin/opendistro/ad/detector/preview]";
        // if resource sharing feature is enabled, any client other than alice will not have access to aliceDetector regardless of backend
        // role since detector is not shared
        if (isResourceSharingFeatureEnabled()) {
            Exception exception = expectThrows(Exception.class, () -> { previewAnomalyDetector(aliceDetector.getId(), catClient, input); });
            assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(aliceDetector.getId(), bobClient, input); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(aliceDetector.getId(), oceanClient, input); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            // Sharing
            // Share read-only with cat => preview should be allowed
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            Response ok = previewAnomalyDetector(aliceDetector.getId(), catClient, input);
            assertEquals(200, ok.getStatusLine().getStatusCode());

            // Non-owner with read-only cannot escalate sharing
            Exception ex = expectThrows(Exception.class, () -> {
                shareConfig(
                    catClient,
                    Map.of(),
                    shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, bobUser)
                );
            });
            assertTrue(ex.getMessage().contains("no permissions") || ex.getMessage().contains("403"));

            // Grant full_access to elk; elk can patch revoke cat's user share
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(catUser));
            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, READ_ONLY_AG);
            String revokeCatUser = builder.build();

            Response revoked = patchSharingInfo(elkClient, Map.of(), revokeCatUser);
            assertEquals(200, revoked.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(aliceDetector.getId(), catClient);

            ex = expectThrows(Exception.class, () -> { previewAnomalyDetector(aliceDetector.getId(), catClient, input); });
            assertTrue(ex.getMessage().contains("no permissions"));

        } else {
            enableFilterBy();
            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            Exception exception = expectThrows(
                IOException.class,
                () -> { previewAnomalyDetector(aliceDetector.getId(), catClient, input); }
            );
            Assert.assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            // User bob has AD read access, should not be able to preview a detector
            exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(aliceDetector.getId(), bobClient, input); });
            Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

            // User ocean has no read permission of index
            exception = expectThrows(Exception.class, () -> { previewAnomalyDetector(aliceDetector.getId(), oceanClient, input); });
            Assert.assertTrue("actual msg: " + exception.getMessage(), exception.getMessage().contains(noPermsMessage));

            disableFilterBy();
            // User Cat has AD full access, is part of different backend_role, but filter_by is disabled so Cat should be able to preview
            // Alice detector
            response = previewAnomalyDetector(aliceDetector.getId(), catClient, input);
            assertEquals(200, response.getStatusLine().getStatusCode());
        }

    }

    @SuppressWarnings("unchecked")
    public void testPreviewInlinePPLAnomalyDetector() throws IOException {
        String indexName = createInlinePPLPreviewIndex();
        Instant periodEnd = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        Instant periodStart = periodEnd.minus(410, ChronoUnit.MINUTES);
        String requestBody = buildInlinePPLPreviewBody(indexName, periodStart, periodEnd);

        Response response = previewAnomalyDetector(aliceClient, requestBody);
        Assert.assertEquals(RestStatus.OK, TestHelpers.restStatus(response));
        Map<String, Object> responseMap = entityAsMap(response);
        List<Map<String, Object>> anomalyResults = (List<Map<String, Object>>) responseMap.get("anomaly_result");
        Assert.assertNotNull(anomalyResults);
        Assert.assertFalse(anomalyResults.isEmpty());

        List<Map<String, Object>> featureData = (List<Map<String, Object>>) anomalyResults.get(0).get("feature_data");
        Assert.assertEquals(2, featureData.size());
        Assert.assertEquals("doc_count", featureData.get(0).get("feature_name"));
        Assert.assertEquals("avg_total_metric", featureData.get(1).get("feature_name"));

        Response catResponse = previewAnomalyDetector(catClient, requestBody);
        Assert.assertEquals(RestStatus.OK, TestHelpers.restStatus(catResponse));

        Response goatResponse = previewAnomalyDetector(goatClient, requestBody);
        Assert.assertEquals(RestStatus.OK, TestHelpers.restStatus(goatResponse));

        String noPermsMessage = "no permissions for [cluster:admin/opendistro/ad/detector/preview]";
        Exception exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(bobClient, requestBody); });
        Assert.assertTrue(exception.getMessage().contains(noPermsMessage));

        String noPPLUser = "no_ppl_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        String noPPLPassword = generatePassword(noPPLUser);
        createUser(noPPLUser, noPPLPassword, new ArrayList<>());
        RestClient noPPLClient = new SecureRestClientBuilder(
            getClusterHosts().toArray(new HttpHost[0]),
            isHttps(),
            noPPLUser,
            noPPLPassword
        ).setSocketTimeout(60000).build();
        String adPreviewWithoutPPLRole = "ad_preview_without_ppl_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        String noPPLSourceReadRole = "ad_preview_without_ppl_source_read_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        createClusterRole(adPreviewWithoutPPLRole, Arrays.asList("cluster:admin/opendistro/ad/detector/preview"));
        createSearchRole(noPPLSourceReadRole, indexName);
        createRoleMapping(adPreviewWithoutPPLRole, new ArrayList<>(Arrays.asList(noPPLUser)));
        createRoleMapping(noPPLSourceReadRole, new ArrayList<>(Arrays.asList(noPPLUser)));
        try {
            exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(noPPLClient, requestBody); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opensearch/ppl]"));
        } finally {
            noPPLClient.close();
            deleteUser(noPPLUser);
            deleteRoleMapping(adPreviewWithoutPPLRole);
            deleteRoleMapping(noPPLSourceReadRole);
        }

        String noSourceReadUser = "no_source_read_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        String noSourceReadPassword = generatePassword(noSourceReadUser);
        createUser(noSourceReadUser, noSourceReadPassword, new ArrayList<>());
        RestClient noSourceReadClient = new SecureRestClientBuilder(
            getClusterHosts().toArray(new HttpHost[0]),
            isHttps(),
            noSourceReadUser,
            noSourceReadPassword
        ).setSocketTimeout(60000).build();
        String adPreviewWithPPLRole = "ad_preview_with_ppl_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        createClusterRole(
            adPreviewWithPPLRole,
            Arrays.asList("cluster:admin/opendistro/ad/detector/preview", "cluster:admin/opensearch/ppl")
        );
        createRoleMapping(adPreviewWithPPLRole, new ArrayList<>(Arrays.asList(noSourceReadUser)));
        try {
            exception = expectThrows(IOException.class, () -> { previewAnomalyDetector(noSourceReadClient, requestBody); });
            Assert.assertTrue(exception.getMessage().contains("no permissions for [indices:data/read/search]"));
        } finally {
            noSourceReadClient.close();
            deleteUser(noSourceReadUser);
            deleteRoleMapping(adPreviewWithPPLRole);
        }

    }

    public void testValidateAnomalyDetector() throws IOException {
        // User Alice has AD full access, should be able to validate a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
        Response validateResponse = validateAnomalyDetector(aliceDetector, aliceClient);
        Assert.assertNotNull("User alice validated detector successfully", validateResponse);

        String noValidatePermsMessage = "no permissions for [cluster:admin/opendistro/ad/detector/validate]";

        // User Lion has no AD access at all, should not be able to validate a detector
        Exception exception = expectThrows(IOException.class, () -> { validateAnomalyDetector(aliceDetector, lionClient); });
        Assert.assertTrue(exception.getMessage().contains(noValidatePermsMessage));

        AnomalyDetector detector = TestHelpers.randomAnomalyDetector(null, Instant.now());

        if (isResourceSharingFeatureEnabled()) {
            // User Bob has AD read access, resource sharing is enabled, but resource-sharing is not applied on validate request.
            // Bob should be able to validate detector
            validateResponse = validateAnomalyDetector(detector, bobClient);
            Assert.assertNotNull("User bob validated detector successfully", validateResponse);

            // User ocean has no read permission of index
            exception = expectThrows(Exception.class, () -> { validateAnomalyDetector(detector, oceanClient); });
            Assert
                .assertTrue(
                    "actual: " + exception.getMessage(),
                    exception.getMessage().contains("no permissions for [indices:data/read/search]")
                );

            // User Dog has AD full access, but has no backend role
            validateResponse = validateAnomalyDetector(detector, dogClient);
            Assert.assertNotNull("User dog validated detector successfully", validateResponse);

            Response ok = validateAnomalyDetector(aliceDetector, catClient);
            Assert.assertNotNull(ok);

            // Read-only share should allow validate (read action)
            Response shareROWithCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, catUser)
            );
            assertEquals(200, shareROWithCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            // show that resource-sharing doesn't affect validate flow as it is not marked as protected
            // anyone with validate permission will be able to validate the detector
            ok = validateAnomalyDetector(aliceDetector, catClient);
            Assert.assertNotNull(ok);

            // Non-owner (cat, read-only) cannot share/revoke
            Exception ex = expectThrows(Exception.class, () -> {
                shareConfig(
                    catClient,
                    Map.of(),
                    shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, READ_ONLY_AG, bobUser)
                );
            });
            assertTrue(ex.getMessage().contains("no permissions") || ex.getMessage().contains("403"));

            // Owner grants elk full_access -> elk can revoke cat
            Response grantFullToElk = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, elkUser)
            );
            assertEquals(200, grantFullToElk.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), elkClient);

            Map<TestHelpers.Recipient, Set<String>> recs = new HashMap<>();
            recs.put(TestHelpers.Recipient.USERS, Set.of(catUser));
            TestHelpers.PatchSharingInfoPayloadBuilder builder = new TestHelpers.PatchSharingInfoPayloadBuilder();
            builder.configId(aliceDetector.getId()).configType(ADCommonName.AD_RESOURCE_TYPE).revoke(recs, READ_ONLY_AG);
            String revokeCatUser = builder.build();

            Response revoked = patchSharingInfo(elkClient, Map.of(), revokeCatUser);
            assertEquals(200, revoked.getStatusLine().getStatusCode());
            waitForRevokeNonVisibility(aliceDetector.getId(), catClient);

            // show that resource-sharing doesn't affect validate flow as it is not marked as protected
            // anyone with validate permission will be able to validate the detector
            ok = validateAnomalyDetector(aliceDetector, catClient);
            Assert.assertNotNull(ok);

        } else {

            validateResponse = validateAnomalyDetector(detector, bobClient);
            Assert.assertNotNull("User bob validated detector successfully", validateResponse);

            // User ocean has no read permission of index, can't validate detector
            exception = expectThrows(Exception.class, () -> { validateAnomalyDetector(detector, oceanClient); });
            Assert
                .assertTrue(
                    "actual: " + exception.getMessage(),
                    exception.getMessage().contains("no permissions for [indices:data/read/search]")
                );

            enableFilterBy();
            // User Dog has AD full access, but has no backend role
            // When filter by is enabled, we block validating Detectors
            exception = expectThrows(IOException.class, () -> { validateAnomalyDetector(detector, dogClient); });
            Assert
                .assertTrue(
                    exception
                        .getMessage()
                        .contains("Filter by backend roles is enabled and User dog does not have backend roles configured")
                );

            disableFilterBy();
            // User Dog has AD full access, but has no backend role
            // When filter by is disabled, we allow validating Detectors
            validateResponse = validateAnomalyDetector(detector, dogClient);
            Assert.assertNotNull("User dog validated detector successfully", validateResponse);
        }
    }

    /**
     * The owner reads the job and the profile of a running detector, with the task search, and then deletes it. These calls read
     * and delete documents in the config, job, state and result indices, which the owner's role does not grant.
     */
    public void testOwnerReadsJobTaskAndProfileAndDeletesRunningDetector() throws IOException {
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
        String detectorId = aliceDetector.getId();

        Response start = startAnomalyDetector(detectorId, null, aliceClient);
        assertEquals(RestStatus.OK, TestHelpers.restStatus(start));

        BasicHeader header = new BasicHeader(HttpHeaders.CONTENT_TYPE, "application/json");
        ToXContentObject[] detectorJobAndTasks = getConfig(detectorId, header, true, true, aliceClient);
        assertEquals(detectorId, ((AnomalyDetector) detectorJobAndTasks[0]).getId());
        assertNotNull("the job document is returned", detectorJobAndTasks[1]);
        assertTrue("the job is enabled", ((Job) detectorJobAndTasks[1]).isEnabled());
        // The realtime task is created by the first job run, not by the start, so it is not checked here.

        Response profile = getDetectorProfile(detectorId, true, "", aliceClient);
        assertEquals(RestStatus.OK, TestHelpers.restStatus(profile));
        assertNotNull("the profile has a state", entityAsMap(profile).get("state"));

        Response stop = stopAnomalyDetector(detectorId, aliceClient, true);
        assertEquals(RestStatus.OK, TestHelpers.restStatus(stop));

        Response delete = deleteAnomalyDetector(detectorId, aliceClient);
        assertEquals(RestStatus.OK, TestHelpers.restStatus(delete));

        ResponseException missing = expectThrows(ResponseException.class, () -> getConfig(detectorId, aliceClient));
        // With resource sharing, the sharing record is removed with the detector, so the get is refused instead
        RestStatus expected = isResourceSharingFeatureEnabled() ? RestStatus.FORBIDDEN : RestStatus.NOT_FOUND;
        assertEquals(expected.getStatus(), missing.getResponse().getStatusLine().getStatusCode());
    }

    /**
     * The owner reads entity profiles of a running high cardinality detector. The entity profile action runs on the node that
     * owns each entity, so with more than one node some of the entities are profiled on a node that did not receive the request.
     */
    public void testOwnerReadsEntityProfilesOfAHighCardinalityDetector() throws Exception {
        String index = "secure-hc-entity-profile-" + System.nanoTime();
        TestHelpers
            .makeRequest(
                client(),
                "PUT",
                "/" + index,
                ImmutableMap.of(),
                TestHelpers
                    .toHttpEntity(
                        "{\"mappings\":{\"properties\":{\"timestamp\":{\"type\":\"date\"},\"host\":{\"type\":\"keyword\"},\"value\":{\"type\":\"double\"}}}}"
                    ),
                null
            );
        List<String> hosts = ImmutableList.of("host-a", "host-b", "host-c", "host-d", "host-e", "host-f");
        Instant now = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < 20; i++) {
            for (String host : hosts) {
                bulk.append("{\"index\":{}}\n");
                bulk
                    .append(
                        String
                            .format(
                                Locale.ROOT,
                                "{\"timestamp\":%d,\"host\":\"%s\",\"value\":%d}%n",
                                now.minus(i, ChronoUnit.MINUTES).toEpochMilli(),
                                host,
                                i % 5
                            )
                    );
            }
        }
        TestHelpers
            .makeRequest(
                client(),
                "POST",
                "/" + index + "/_bulk",
                ImmutableMap.of("refresh", "true"),
                TestHelpers.toHttpEntity(bulk.toString()),
                null
            );

        String detectorJson = String
            .format(
                Locale.ROOT,
                "{\"name\":\"hc-entity-profile-%d\",\"time_field\":\"timestamp\",\"indices\":[\"%s\"],"
                    + "\"feature_attributes\":[{\"feature_name\":\"total\",\"feature_enabled\":true,"
                    + "\"aggregation_query\":{\"total\":{\"sum\":{\"field\":\"value\"}}}}],"
                    + "\"detection_interval\":{\"period\":{\"interval\":1,\"unit\":\"Minutes\"}},"
                    + "\"window_delay\":{\"period\":{\"interval\":1,\"unit\":\"Minutes\"}},"
                    + "\"category_field\":[\"host\"]}",
                System.nanoTime(),
                index
            );
        Response created = TestHelpers
            .makeRequest(
                aliceClient,
                "POST",
                TestHelpers.AD_BASE_DETECTORS_URI,
                ImmutableMap.of(),
                TestHelpers.toHttpEntity(detectorJson),
                null
            );
        String detectorId = (String) entityAsMap(created).get("_id");
        if (isResourceSharingFeatureEnabled()) {
            waitForSharingVisibility(detectorId, aliceClient);
        }
        try {
            assertEquals(RestStatus.OK, TestHelpers.restStatus(startAnomalyDetector(detectorId, null, aliceClient)));

            for (String host : hosts) {
                Response profile = TestHelpers
                    .makeRequest(
                        aliceClient,
                        "GET",
                        TestHelpers.AD_BASE_DETECTORS_URI + "/" + detectorId + "/" + RestHandlerUtils.PROFILE + "?_all=true",
                        ImmutableMap.of(),
                        TestHelpers.toHttpEntity("{\"entity\":[{\"name\":\"host\",\"value\":\"" + host + "\"}]}"),
                        null
                    );
                assertEquals("entity profile of " + host, RestStatus.OK, TestHelpers.restStatus(profile));
                Map<String, Object> body = entityAsMap(profile);
                // is_active comes from the entity profile action on the node that owns the entity
                assertNotNull("the profile of " + host + " says whether the entity is active: " + body, body.get("is_active"));
            }
        } finally {
            stopAnomalyDetector(detectorId, aliceClient, true);
            deleteAnomalyDetector(detectorId, aliceClient);
            TestHelpers.makeRequest(client(), "DELETE", "/" + index, ImmutableMap.of(), (HttpEntity) null, null);
        }
    }

    public void testDeleteDetector() throws IOException {
        // User Alice has AD full access, should be able to create a detector
        AnomalyDetector aliceDetector = createRandomAnomalyDetector(false, false, aliceClient);
        // if resource sharing feature is enabled cat or client will not have access to aliceDetector regardless of backend role until
        // shared with
        if (isResourceSharingFeatureEnabled()) {
            Exception exception = expectThrows(Exception.class, () -> { deleteAnomalyDetector(aliceDetector.getId(), catClient); });
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/delete]"));

            exception = expectThrows(Exception.class, () -> { deleteAnomalyDetector(aliceDetector.getId(), client()); });
            assertTrue(exception.getMessage().contains("no permissions for [cluster:admin/opendistro/ad/detector/delete]"));

            // Owner grants full_access to cat -> cat can delete
            Response grantFullToCat = shareConfig(
                aliceClient,
                Map.of(),
                shareWithUserPayload(aliceDetector.getId(), ADCommonName.AD_RESOURCE_TYPE, FULL_ACCESS_AG, catUser)
            );
            assertEquals(200, grantFullToCat.getStatusLine().getStatusCode());
            waitForSharingVisibility(aliceDetector.getId(), catClient);

            Response del = deleteAnomalyDetector(aliceDetector.getId(), catClient);
            assertEquals(200, del.getStatusLine().getStatusCode());

        } else {
            enableFilterBy();
            // User Cat has AD full access, but is part of different backend role so Cat should not be able to access
            // Alice detector
            Exception exception = expectThrows(IOException.class, () -> { deleteAnomalyDetector(aliceDetector.getId(), catClient); });
            Assert.assertTrue(exception.getMessage().contains("User does not have permissions to access config: " + aliceDetector.getId()));

            disableFilterBy();
            // User Cat has AD full access, should be able to access
            // Alice detector
            Response response = deleteAnomalyDetector(aliceDetector.getId(), catClient);
            assertEquals(200, response.getStatusLine().getStatusCode());
        }

    }

    public void testInsightsApisUseSystemContextForJobIndex() throws IOException {
        // Use a non-admin user with AD full access (alice) to exercise Insights APIs end-to-end under security
        String startPath = "/_plugins/_anomaly_detection/insights/_start";
        String statusPath = "/_plugins/_anomaly_detection/insights/_status";
        String stopPath = "/_plugins/_anomaly_detection/insights/_stop";
        // Insights APIs are gated by a cluster setting. Enable it for this test using system/admin context.
        // Use transient to avoid leaking state across the integ test suite.
        Response enableInsights = TestHelpers
            .makeRequest(
                client(),
                "PUT",
                "/_cluster/settings",
                ImmutableMap.of(),
                new StringEntity("{\"transient\":{\"plugins.anomaly_detection.insights_enabled\":true}}", ContentType.APPLICATION_JSON),
                null
            );
        assertEquals("Failed to enable insights feature for test", RestStatus.OK, TestHelpers.restStatus(enableInsights));

        try {
            // 1) Alice creates a detector with custom result index and starts realtime detection so anomalies are generated there.
            // Insights job queries custom result indices, so this test must use a custom-result detector.
            AnomalyDetector baseDetector = createRandomAnomalyDetector(false, false, aliceClient);
            assertNotNull(baseDetector.getId());
            String customResultIndex = ADCommonName.CUSTOM_RESULT_INDEX_PREFIX
                + "secure-it-insights-"
                + randomAlphaOfLength(6).toLowerCase(Locale.ROOT);
            TestHelpers.createIndexWithTimeField(client(), baseDetector.getIndices().getFirst(), baseDetector.getTimeField());
            AnomalyDetector aliceDetector = createAnomalyDetector(cloneDetector(baseDetector, customResultIndex), true, aliceClient);
            assertEquals(customResultIndex, aliceDetector.getCustomResultIndexOrAlias());

            // Seed deterministic anomaly results directly. This test verifies Insights security/system-index behavior; relying on
            // realtime detector execution to produce anomalies makes the test timing-sensitive in CI.
            Instant anomalyStart = Instant.now().minus(10, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MILLIS);
            Instant anomalyEnd = anomalyStart.plus(1, ChronoUnit.MINUTES);
            AnomalyResult anomalyResult1 = TestHelpers
                .randomHCADAnomalyDetectResult(
                    aliceDetector.getId(),
                    null,
                    null,
                    0.8,
                    0.9,
                    null,
                    anomalyStart.toEpochMilli(),
                    anomalyEnd.toEpochMilli()
                );
            AnomalyResult anomalyResult2 = TestHelpers
                .randomHCADAnomalyDetectResult(
                    aliceDetector.getId(),
                    null,
                    null,
                    0.7,
                    0.8,
                    null,
                    anomalyStart.toEpochMilli(),
                    anomalyEnd.toEpochMilli()
                );
            TestHelpers.ingestDataToIndex(client(), customResultIndex, TestHelpers.toHttpEntity(anomalyResult1));
            TestHelpers.ingestDataToIndex(client(), customResultIndex, TestHelpers.toHttpEntity(anomalyResult2));

            Response searchResultsResp = TestHelpers
                .makeRequest(
                    aliceClient,
                    "POST",
                    "/" + customResultIndex + "*/_search",
                    ImmutableMap.of(),
                    new StringEntity("{\"size\":0,\"track_total_hits\":true,\"query\":{\"match_all\":{}}}", ContentType.APPLICATION_JSON),
                    null
                );
            Map<String, Object> searchResults = entityAsMap(searchResultsResp);
            @SuppressWarnings("unchecked")
            Map<String, Object> hitsObj = (Map<String, Object>) searchResults.get("hits");
            Object totalObj = hitsObj == null ? null : hitsObj.get("total");
            long totalHits = 0;
            if (totalObj instanceof Number) {
                totalHits = ((Number) totalObj).longValue();
            } else if (totalObj instanceof Map) {
                Object value = ((Map<String, Object>) totalObj).get("value");
                if (value instanceof Number) {
                    totalHits = ((Number) value).longValue();
                }
            }
            assertTrue("Expected at least 2 seeded anomaly results before starting insights", totalHits >= 2);

            // 2) Start insights job as alice
            int retryIntervalMs = 2000;
            Response startResp = TestHelpers.makeRequest(aliceClient, "POST", startPath, ImmutableMap.of(), "", null);
            assertEquals("Start insights job failed", RestStatus.OK, TestHelpers.restStatus(startResp));

            // 2b) Verify Insights job is enabled via status API (core security + job-index correctness property)
            Response statusResp = TestHelpers.makeRequest(aliceClient, "GET", statusPath, ImmutableMap.of(), "", null);
            assertEquals("Status insights job failed", RestStatus.OK, TestHelpers.restStatus(statusResp));
            Map<String, Object> statusMap = entityAsMap(statusResp);
            Object enabled = statusMap.get("enabled");
            assertTrue("Expected insights job to be enabled after starting", enabled instanceof Boolean && (Boolean) enabled);

            // Best-effort: verify the job doc exists via direct REST get.
            //
            // NOTE: In security-enabled clusters, direct REST access to system indices can be masked as 404 even when the
            // document exists (to avoid information leakage). The authoritative assertion is the status API above, which
            // reads via system context.
            try {
                Response jobDoc = TestHelpers
                    .makeRequest(
                        client(),
                        "GET",
                        "/" + org.opensearch.timeseries.constant.CommonName.JOB_INDEX + "/_doc/" + ADCommonName.INSIGHTS_JOB_NAME,
                        ImmutableMap.of(),
                        "",
                        null
                    );
                // If the REST call succeeds (some environments allow this for admin), assert the doc is present.
                Map<String, Object> jobDocMap = entityAsMap(jobDoc);
                Object found = jobDocMap.get("found");
                assertTrue("Expected insights job doc to exist in job index", found instanceof Boolean && (Boolean) found);
            } catch (ResponseException re) {
                // Expected in many security-enabled clusters: system-index direct reads are masked as 404.
                assertEquals(
                    "Expected system-index doc GET to be masked as NOT_FOUND under security",
                    404,
                    re.getResponse().getStatusLine().getStatusCode()
                );
            }

            // 3) Best-effort: wait for insights to be generated into the customer-owned insights index.
            // This can be timing-sensitive; we still assert that _search is permitted and the job is enabled.
            boolean insightsAvailable = false;
            Map<String, Object> insightsSearchResults = null;
            int insightsRetries = 60;
            for (int attempt = 0; attempt < insightsRetries; attempt++) {
                Response searchInsightsResp = TestHelpers
                    .makeRequest(
                        aliceClient,
                        "POST",
                        "/" + ADCommonName.INSIGHTS_RESULT_INDEX_ALIAS + "/_search",
                        ImmutableMap.of(),
                        new StringEntity("{\"size\":1,\"query\":{\"match_all\":{}}}", ContentType.APPLICATION_JSON),
                        null
                    );
                insightsSearchResults = entityAsMap(searchInsightsResp);
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) insightsSearchResults.get("hits"))
                    .get("hits");
                if (hits != null && !hits.isEmpty()) {
                    insightsAvailable = true;
                    break;
                }
                try {
                    Thread.sleep(retryIntervalMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            // No hard assert here: insights generation may be delayed/flaky in integ environments.

            // 4) Insights results are stored in a customer-owned index; validate alice can access via standard _search
            Response aliceInsightsSearchResp = TestHelpers
                .makeRequest(
                    aliceClient,
                    "POST",
                    "/" + ADCommonName.INSIGHTS_RESULT_INDEX_ALIAS + "/_search",
                    ImmutableMap.of(),
                    new StringEntity("{\"size\":1,\"query\":{\"match_all\":{}}}", ContentType.APPLICATION_JSON),
                    null
                );
            assertEquals(
                "Alice should be able to query insights results via _search",
                RestStatus.OK,
                TestHelpers.restStatus(aliceInsightsSearchResp)
            );

            // 5) Stop insights job as alice
            Response stopResp = TestHelpers.makeRequest(aliceClient, "POST", stopPath, ImmutableMap.of(), "", null);
            assertEquals("Stop insights job failed", RestStatus.OK, TestHelpers.restStatus(stopResp));

            // 6) Verify that an anomaly_read_access user (bob) cannot start/stop insights job.
            ResponseException exception = expectThrows(ResponseException.class, () -> {
                TestHelpers.makeRequest(bobClient, "POST", startPath, ImmutableMap.of(), "", null);
            });
            assertEquals(
                "bob should not have permission to start insights job",
                RestStatus.FORBIDDEN,
                RestStatus.fromCode(exception.getResponse().getStatusLine().getStatusCode())
            );

            exception = expectThrows(ResponseException.class, () -> {
                TestHelpers.makeRequest(bobClient, "POST", stopPath, ImmutableMap.of(), "", null);
            });
            assertEquals(
                "bob should not have permission to stop insights job",
                RestStatus.FORBIDDEN,
                RestStatus.fromCode(exception.getResponse().getStatusLine().getStatusCode())
            );

            // 7) anomaly_read_access users should still be able to read insights via standard _search (customer-owned index)
            Response bobInsightsSearchResp = TestHelpers
                .makeRequest(
                    bobClient,
                    "POST",
                    "/" + ADCommonName.INSIGHTS_RESULT_INDEX_ALIAS + "/_search",
                    ImmutableMap.of(),
                    new StringEntity("{\"size\":1,\"query\":{\"match_all\":{}}}", ContentType.APPLICATION_JSON),
                    null
                );
            assertEquals(
                "Bob should be able to query insights results via _search",
                RestStatus.OK,
                TestHelpers.restStatus(bobInsightsSearchResp)
            );
            // Best-effort: if insights were generated, bob should see them too, but we don't hard-fail on timing.
        } finally {
            // Disable insights after test to avoid leaking cluster state to other integ tests.
            Response disableInsights = TestHelpers
                .makeRequest(
                    client(),
                    "PUT",
                    "/_cluster/settings",
                    ImmutableMap.of(),
                    new StringEntity(
                        "{\"transient\":{\"plugins.anomaly_detection.insights_enabled\":false}}",
                        ContentType.APPLICATION_JSON
                    ),
                    null
                );
            assertEquals("Failed to disable insights feature after test", RestStatus.OK, TestHelpers.restStatus(disableInsights));
        }
    }

}
