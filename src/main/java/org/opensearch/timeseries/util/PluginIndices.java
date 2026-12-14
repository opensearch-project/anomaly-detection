/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.timeseries.util;

import java.util.Arrays;
import java.util.Collection;

import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.common.regex.Regex;

/**
 * Finds whether the indices of a request are system indices that this plugin registers. Names, aliases and patterns are
 * resolved to concrete indices first, so an alias or a pattern counts by the indices it reads.
 */
public final class PluginIndices {

    /** Where the indices of a request are. */
    public enum Scope {
        /** Every index is a system index of this plugin. */
        PLUGIN,
        /** No index is a system index of this plugin. */
        OTHER,
        /** Some indices are system indices of this plugin and some are not. */
        MIXED
    }

    /** Expands every name a search can read, including closed and hidden indices and data streams. */
    private static final IndicesOptions ALL_INDICES = IndicesOptions.lenientExpandHidden();

    private PluginIndices() {}

    /**
     * Finds the scope of the given index expressions.
     *
     * @param state cluster state that resolves the expressions
     * @param resolver resolver of index expressions
     * @param expressions index names, aliases or patterns of a request; null or empty means all indices
     * @param patterns system index patterns that count as plugin indices
     * @return the scope; when nothing resolves, {@link Scope#PLUGIN} only if every expression is a plugin index name
     */
    public static Scope scope(ClusterState state, IndexNameExpressionResolver resolver, String[] expressions, Collection<String> patterns) {
        String[] concrete = concreteIndices(state, resolver, expressions);
        if (concrete.length == 0) {
            boolean named = expressions != null
                && expressions.length > 0
                && Arrays
                    .stream(expressions)
                    .allMatch(expression -> Metadata.ALL.equals(expression) == false && matches(patterns, expression));
            return named ? Scope.PLUGIN : Scope.OTHER;
        }
        long plugin = Arrays.stream(concrete).filter(index -> isPluginIndex(state, patterns, index)).count();
        if (plugin == concrete.length) {
            return Scope.PLUGIN;
        }
        return plugin == 0 ? Scope.OTHER : Scope.MIXED;
    }

    /**
     * Resolves index expressions to the concrete indices that a search of them can read.
     *
     * @param state cluster state that resolves the expressions
     * @param resolver resolver of index expressions
     * @param expressions index names, aliases or patterns; null or empty means all indices
     * @return the concrete index names
     */
    public static String[] concreteIndices(ClusterState state, IndexNameExpressionResolver resolver, String[] expressions) {
        return concreteIndices(state, resolver, expressions, ALL_INDICES);
    }

    /**
     * Resolves index expressions to the open concrete indices, including hidden ones, that a search runs on.
     *
     * @param state cluster state that resolves the expressions
     * @param resolver resolver of index expressions
     * @param expressions index names, aliases or patterns; null or empty means all indices
     * @return the open concrete index names
     */
    public static String[] openIndices(ClusterState state, IndexNameExpressionResolver resolver, String[] expressions) {
        return concreteIndices(state, resolver, expressions, IndicesOptions.lenientExpandOpenHidden());
    }

    private static String[] concreteIndices(
        ClusterState state,
        IndexNameExpressionResolver resolver,
        String[] expressions,
        IndicesOptions options
    ) {
        String[] names = expressions == null || expressions.length == 0 ? new String[] { Metadata.ALL } : expressions;
        // The plugin resolves the names for its own check, so the caller gets no system index access warning.
        return resolver.concreteIndexNamesWithSystemIndexAccess(state, new SearchRequest(names).indicesOptions(options));
    }

    private static boolean isPluginIndex(ClusterState state, Collection<String> patterns, String index) {
        IndexMetadata metadata = state.metadata().index(index);
        return metadata != null && metadata.isSystem() && matches(patterns, index);
    }

    private static boolean matches(Collection<String> patterns, String name) {
        return patterns.stream().anyMatch(pattern -> Regex.simpleMatch(pattern, name));
    }
}
