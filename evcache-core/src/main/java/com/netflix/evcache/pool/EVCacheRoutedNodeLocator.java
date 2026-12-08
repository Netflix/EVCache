package com.netflix.evcache.pool;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import net.spy.memcached.EVCacheMemcachedNodeROImpl;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;

/** A spymemcached {@link NodeLocator} that delegates placement to an {@link EVCacheKeyRouter}. */
public class EVCacheRoutedNodeLocator implements NodeLocator {

    private final EVCacheKeyRouter router;
    private final Map<MemcachedNode, MemcachedNode> readOnlyView; // null unless this is a read-only copy
    private volatile List<MemcachedNode> nodes;

    public EVCacheRoutedNodeLocator(EVCacheKeyRouter router, List<MemcachedNode> nodes) {
        this(router, nodes, null);
    }

    private EVCacheRoutedNodeLocator(EVCacheKeyRouter router, List<MemcachedNode> nodes, Map<MemcachedNode, MemcachedNode> readOnlyView) {
        this.router = router;
        this.nodes = Collections.unmodifiableList(new ArrayList<MemcachedNode>(nodes));
        this.readOnlyView = readOnlyView;
    }

    /**
     * Locator for {@code client}: the registered router's, or {@code defaultLocator} when no
     * provider is registered or it declines this server group. Connection factories call this from
     * {@code createLocator} so routing works the same for every protocol and factory subclass.
     */
    public static NodeLocator forClient(EVCacheClient client, List<MemcachedNode> nodes, NodeLocator defaultLocator) {
        final EVCacheKeyRouterProvider provider = client.getPool().getEVCacheClientPoolManager().getKeyRouterProvider();
        if (provider == null) return defaultLocator;
        final EVCacheKeyRouter router = provider.routerFor(client, nodes);
        return router == null ? defaultLocator : new EVCacheRoutedNodeLocator(router, nodes);
    }

    public EVCacheKeyRouter getRouter() {
        return router;
    }

    @Override
    public MemcachedNode getPrimary(String key) {
        final MemcachedNode node = router.primary(key);
        if (readOnlyView == null) return node;
        final MemcachedNode ro = readOnlyView.get(node);
        return ro != null ? ro : node;
    }

    @Override
    public Iterator<MemcachedNode> getSequence(String key) {
        final MemcachedNode primary = getPrimary(key);
        final List<MemcachedNode> rest = new ArrayList<MemcachedNode>(nodes);
        rest.remove(primary);
        return rest.iterator();
    }

    @Override
    public Collection<MemcachedNode> getAll() {
        return nodes;
    }

    @Override
    public NodeLocator getReadonlyCopy() {
        final Map<MemcachedNode, MemcachedNode> ro = new IdentityHashMap<MemcachedNode, MemcachedNode>();
        final List<MemcachedNode> roNodes = new ArrayList<MemcachedNode>(nodes.size());
        for (MemcachedNode n : nodes) {
            final MemcachedNode r = new EVCacheMemcachedNodeROImpl(n);
            ro.put(n, r);
            roNodes.add(r);
        }
        return new EVCacheRoutedNodeLocator(router, roNodes, ro);
    }

    @Override
    public void updateLocator(List<MemcachedNode> newNodes) {
        this.nodes = Collections.unmodifiableList(new ArrayList<MemcachedNode>(newNodes));
        router.nodesChanged(newNodes);
    }

    @Override
    public String toString() {
        return "EVCacheRoutedNodeLocator [router=" + router + ", nodes=" + nodes.size() + "]";
    }
}
