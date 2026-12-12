/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.transport.handler;

/** Gives tests in other packages access to the package-private parts of {@link SearchHandler}. */
public final class SearchHandlerTestAccess {

    private SearchHandlerTestAccess() {}

    /**
     * Tells whether an index name or pattern is one of the plugin's system indices.
     *
     * @param index index name or pattern
     * @return the result of {@link SearchHandler#isPluginIndex(String)}
     */
    public static boolean isPluginIndex(String index) {
        return SearchHandler.isPluginIndex(index);
    }
}
