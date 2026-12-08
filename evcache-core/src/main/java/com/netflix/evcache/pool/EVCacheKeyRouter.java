package com.netflix.evcache.pool;

import java.util.List;

import net.spy.memcached.MemcachedNode;

/**
 * Decides which memcached node(s) of one server group handle a key.
 *
 * <p>Without a router, EVCache places keys on a ketama ring built from the server group's node
 * addresses. A router lets an external topology source (for example a published vnode-to-node
 * map) place keys instead, and lets writes reach more than one node while data moves between
 * nodes, so the destination stays current until it takes over.
 *
 * <p>Routers are created per {@link EVCacheClient} (one server group) by an
 * {@link EVCacheKeyRouterProvider} registered on the {@link EVCacheClientPoolManager}.
 * Implementations are called on the request path and must be fast and thread-safe.
 */
public interface EVCacheKeyRouter {

    /**
     * The node that serves reads for {@code key}, and receives its writes. Must be one of the
     * nodes passed to the provider or to {@link #nodesChanged}.
     */
    MemcachedNode primary(String key);

    /**
     * Nodes other than {@link #primary} that must also receive writes for {@code key}; empty
     * when no data is moving. EVCache only calls this for write operations; see
     * {@code EVCacheConnection} for how each write type is replicated.
     */
    List<MemcachedNode> extraWriteNodes(String key);

    /** The connection's node list changed (spymemcached reconnect / node replacement). */
    void nodesChanged(List<MemcachedNode> nodes);
}
