package com.netflix.evcache.pool;

import java.util.List;

import net.spy.memcached.MemcachedNode;

/**
 * Supplies an {@link EVCacheKeyRouter} for each EVCacheClient (one per server group). Register
 * with {@link EVCacheClientPoolManager#setKeyRouterProvider}. Works with every connection factory
 * (binary, ascii, and subclasses such as TLS-enabled ones), because the factories delegate locator
 * creation to {@link EVCacheRoutedNodeLocator#forClient}.
 */
public interface EVCacheKeyRouterProvider {

    /** @return a router for {@code client}'s server group, or null to keep the default ketama locator */
    EVCacheKeyRouter routerFor(EVCacheClient client, List<MemcachedNode> nodes);
}
