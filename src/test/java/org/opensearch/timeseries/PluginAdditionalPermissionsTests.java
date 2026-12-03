/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.test.OpenSearchTestCase;

/** Checks the grants in plugin-additional-permissions.yml that the delete config action needs. */
public class PluginAdditionalPermissionsTests extends OpenSearchTestCase {

    @SuppressWarnings("unchecked")
    public void testTheResultIndicesGrantDeleteAndBulk() throws Exception {
        Map<String, Object> permissions;
        try (InputStream in = getClass().getClassLoader().getResourceAsStream("plugin-additional-permissions.yml")) {
            assertNotNull("the permissions file is packaged", in);
            permissions = XContentHelper.convertToMap(XContentType.YAML.xContent(), in, true);
        }
        List<Map<String, Object>> indexPermissions = (List<Map<String, Object>>) permissions.get("index_permissions");
        // The result indices that users name cannot be system indices, so deleting a config's results needs a grant.
        for (String pattern : List.of("opensearch-ad-plugin-result*", "opensearch-forecast-result*")) {
            List<String> actions = indexPermissions
                .stream()
                .filter(grant -> ((List<String>) grant.get("index_patterns")).contains(pattern))
                .flatMap(grant -> ((List<String>) grant.get("allowed_actions")).stream())
                .toList();
            assertTrue(pattern + " grants delete: " + actions, actions.contains("indices:data/write/delete*"));
            assertTrue(pattern + " grants bulk: " + actions, actions.contains("indices:data/write/bulk*"));
        }
    }
}
