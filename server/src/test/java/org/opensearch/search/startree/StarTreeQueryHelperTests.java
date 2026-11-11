/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.search.startree;

import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.SearchContextAggregations;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.AliasFilter;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.ShardSearchRequest;
import org.opensearch.search.slice.SliceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StarTreeQueryHelperTests extends OpenSearchTestCase {

    /** A context that star-tree supports, apart from the request it is given. */
    private static SearchContext contextWithRequest(ShardSearchRequest request) {
        SearchContext context = mock(SearchContext.class);
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.isCompositeIndexPresent()).thenReturn(true);
        when(context.mapperService()).thenReturn(mapperService);
        when(context.aggregations()).thenReturn(mock(SearchContextAggregations.class));
        when(context.request()).thenReturn(request);
        // A request without min_score: Mockito would otherwise answer 0 for the boxed score
        when(context.minimumScore()).thenReturn(null);
        when(context.terminateAfter()).thenReturn(SearchContext.DEFAULT_TERMINATE_AFTER);
        return context;
    }

    private static ShardSearchRequest requestWith(AliasFilter aliasFilter) {
        ShardSearchRequest request = mock(ShardSearchRequest.class);
        when(request.getAliasFilter()).thenReturn(aliasFilter);
        return request;
    }

    public void testContextWithoutARequestIsSupported() {
        assertTrue(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(null)));
    }

    public void testAliasWithoutAFilterIsSupported() {
        assertTrue(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(requestWith(null))));
        assertTrue(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(requestWith(new AliasFilter(null, "plain")))));
    }

    public void testFilteredAliasIsNotSupported() {
        AliasFilter filtered = new AliasFilter(QueryBuilders.termQuery("f", "v"), "filtered");
        assertFalse(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(requestWith(filtered))));
    }

    /** The star-tree pre-computes whole segments, so it cannot apply a minimum score. */
    public void testMinScoreIsNotSupported() {
        SearchContext context = contextWithRequest(null);
        when(context.minimumScore()).thenReturn(1.0f);
        assertFalse(StarTreeQueryHelper.isStarTreeSupported(context));
    }

    /** The star-tree pre-computes whole segments, so it cannot stop after a number of documents. */
    public void testTerminateAfterIsNotSupported() {
        SearchContext context = contextWithRequest(null);
        when(context.terminateAfter()).thenReturn(10);
        assertFalse(StarTreeQueryHelper.isStarTreeSupported(context));
    }

    /** The star-tree pre-computes whole segments, so it cannot keep only one slice's documents. */
    public void testSliceIsNotSupported() {
        ShardSearchRequest request = requestWith(null);
        when(request.source()).thenReturn(new SearchSourceBuilder().slice(new SliceBuilder(0, 2)));
        assertFalse(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(request)));
        when(request.source()).thenReturn(new SearchSourceBuilder());
        assertTrue(StarTreeQueryHelper.isStarTreeSupported(contextWithRequest(request)));
    }

    /**
     * A stream search is not answered by the star-tree: its terms aggregators flush per segment and do not pre-compute
     * with the star-tree, while their metric sub-aggregations leave their work to it, so the buckets would come back empty.
     * The same context without stream search is the control.
     */
    public void testStreamSearchIsNotSupported() {
        assertTrue("a regular search", StarTreeQueryHelper.isStarTreeSupported(context(false)));
        assertFalse("a stream search", StarTreeQueryHelper.isStarTreeSupported(context(true)));
    }

    private static SearchContext context(boolean streamSearch) {
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.isCompositeIndexPresent()).thenReturn(true);
        SearchContext context = mock(SearchContext.class);
        when(context.aggregations()).thenReturn(mock(SearchContextAggregations.class));
        when(context.mapperService()).thenReturn(mapperService);
        // A mock returns 0 for a Float, which is a minimum score; a request without one has none
        when(context.minimumScore()).thenReturn(null);
        when(context.terminateAfter()).thenReturn(SearchContext.DEFAULT_TERMINATE_AFTER);
        when(context.isStreamSearch()).thenReturn(streamSearch);
        return context;
    }
}
