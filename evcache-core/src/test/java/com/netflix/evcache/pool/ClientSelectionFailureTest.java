package com.netflix.evcache.pool;

import com.netflix.archaius.DefaultPropertyFactory;
import com.netflix.archaius.api.Property;
import com.netflix.archaius.config.DefaultSettableConfig;
import com.netflix.evcache.EVCache;
import com.netflix.evcache.EVCacheException;
import com.netflix.evcache.metrics.EVCacheMetricsFactory;
import com.netflix.evcache.util.EVCacheConfig;
import com.netflix.spectator.api.DefaultRegistry;
import com.netflix.spectator.api.Spectator;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

public class ClientSelectionFailureTest {
    private static final AtomicInteger SEQUENCE = new AtomicInteger();
    private final List<EVCacheClientPool> pools = new ArrayList<>();
    private DefaultSettableConfig properties;
    private EVCacheClientPoolManager manager;
    private DefaultRegistry registry;

    @BeforeMethod
    public void setup() {
        properties = new DefaultSettableConfig();
        EVCacheConfig config = new EVCacheConfig(new DefaultPropertyFactory(properties));
        manager = mock(EVCacheClientPoolManager.class);
        when(manager.getEVCacheConfig()).thenReturn(config);
        when(manager.getDefaultReadTimeout()).thenReturn(config.getPropertyRepository()
                .get("test.read.timeout", Integer.class).orElse(750));
        registry = new DefaultRegistry();
        Spectator.globalRegistry().add(registry);
    }

    @AfterMethod
    public void cleanup() {
        for (EVCacheClientPool pool : pools) pool.shutdown();
        pools.clear();
        Spectator.globalRegistry().remove(registry);
    }

    private EVCacheClientPool pool(int size) {
        String app = "SELECTION_TEST_" + SEQUENCE.incrementAndGet();
        properties.setProperty(app + ".EVCacheClientPool.poolSize", size);
        ThreadPoolExecutor executor = mock(ThreadPoolExecutor.class);
        when(executor.getQueue()).thenReturn(new LinkedBlockingQueue<Runnable>());
        EVCacheClientPool pool = new EVCacheClientPool(app, ignored -> Collections.emptyMap(), executor, manager, false);
        when(manager.getEVCacheClientPool(app)).thenReturn(pool);
        when(manager.getExistingEVCacheClientPool(app)).thenReturn(pool);
        pools.add(pool);
        return pool;
    }

    private EVCache cache(EVCacheClientPool pool, boolean exceptions) {
        return new EVCache.Builder().setAppName(pool.getAppName()).setPoolManager(manager)
                .disableRetry().setExceptionThrowing(exceptions).build();
    }

    private static String tag(com.netflix.spectator.api.Id id, String key) {
        for (com.netflix.spectator.api.Tag tag : id.tags()) {
            if (key.equals(tag.key())) return tag.value();
        }
        return null;
    }

    private long count(EVCacheClientPool pool, String call, String reason) {
        return registry.counters().filter(c -> EVCacheMetricsFactory.FAST_FAIL.equals(c.id().name())
                && pool.getAppName().equals(tag(c.id(), EVCacheMetricsFactory.CACHE))
                && call.equals(tag(c.id(), EVCacheMetricsFactory.CALL_TAG))
                && reason.equals(tag(c.id(), EVCacheMetricsFactory.FAILURE_REASON)))
                .mapToLong(c -> c.count()).sum();
    }

    private static void field(EVCacheClientPool pool, String name, Object value) throws Exception {
        Field field = EVCacheClientPool.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(pool, value);
    }

    @SuppressWarnings("unchecked")
    private static void clients(EVCacheClientPool pool, boolean write, EVCacheClient client) throws Exception {
        Field field = EVCacheClientPool.class.getDeclaredField(write
                ? "memcachedWriteInstancesByServerGroup" : "memcachedReadInstancesByServerGroup");
        field.setAccessible(true);
        ((Map<ServerGroup, List<EVCacheClient>>) field.get(pool)).put(
                new ServerGroup("GLOBAL", "test-asg"), Collections.singletonList(client));
        if (write) {
            java.lang.reflect.Method rebuild = EVCacheClientPool.class.getDeclaredMethod("setupAllEVCacheWriteClientsArray");
            rebuild.setAccessible(true);
            rebuild.invoke(pool);
        }
    }

    @Test
    public void disabledPoolUsesSpecificReasonAcrossReadWriteAndAsync() throws Exception {
        EVCacheClientPool pool = pool(0);
        EVCache cache = cache(pool, false);
        assertNull(cache.get("key"));
        assertTrue(cache.getBulk("key").isEmpty());
        assertNull(cache.getAsync("key").get());
        assertNotNull(cache.set("key", "value"));
        for (String call : new String[] {"GET", "BULK", "COMPLETABLE_FUTURE_GET", "SET"}) {
            assertEquals(count(pool, call, "poolDisabled"), 1L);
            assertEquals(count(pool, call, "nullClient"), 0L);
            assertEquals(count(pool, call, "noAccessibleAsg"), 0L);
        }
    }

    @Test
    public void enabledPoolWithNoAsgsUsesNoAccessibleAsg() throws Exception {
        EVCacheClientPool pool = pool(1);
        assertNull(cache(pool, false).get("key"));
        assertNotNull(cache(pool, false).set("key", "value"));
        assertEquals(count(pool, "GET", "noAccessibleAsg"), 1L);
        assertEquals(count(pool, "SET", "noAccessibleAsg"), 1L);
        assertEquals(count(pool, "GET", "poolDisabled"), 0L);
    }

    @Test
    public void writeOnlyAsgIsInaccessibleForReadsButNotWrites() throws Exception {
        EVCacheClientPool pool = pool(1);
        EVCacheClient client = mock(EVCacheClient.class);
        clients(pool, true, client);
        assertNull(pool.getEVCacheClientForRead());
        assertEquals(pool.getClientSelectionFailureReason(false), "noAccessibleAsg");
        assertEquals(pool.getEVCacheClientForWrite(), new EVCacheClient[] {client});
        assertEquals(pool.getClientSelectionFailureReason(true), "nullClient");
    }

    @Test
    public void staleReadSelectionWithEligibleAsgRetainsNullClient() throws Exception {
        EVCacheClientPool pool = pool(1);
        clients(pool, false, mock(EVCacheClient.class));
        // Read map has a client but the fallback iterator still has no entries.
        assertNull(cache(pool, false).get("key"));
        assertEquals(count(pool, "GET", "nullClient"), 1L);
        assertEquals(count(pool, "GET", "noAccessibleAsg"), 0L);
    }

    @Test
    public void duetCapacityIsConsideredAndHealthyFallbackIsSelectable() throws Exception {
        EVCacheClientPool primary = pool(0);
        EVCacheClientPool duet = pool(1);
        field(primary, "duetClientPool", duet);
        assertEquals(primary.getClientSelectionFailureReason(false), "noAccessibleAsg");
        EVCacheClient client = mock(EVCacheClient.class);
        clients(duet, false, client);
        assertEquals(primary.getClientSelectionFailureReason(false), "nullClient");
        when(client.getServerGroup()).thenReturn(new ServerGroup("GLOBAL", "test-asg"));
        field(duet, "memcachedFallbackReadInstances", new com.netflix.evcache.util.ServerGroupCircularIterator(
                Collections.singleton(new ServerGroup("GLOBAL", "test-asg"))));
        assertSame(primary.getEVCacheClientForRead(), client);
    }

    @Test
    public void allDisabledDuetsUsePoolDisabled() throws Exception {
        EVCacheClientPool primary = pool(0);
        field(primary, "duetClientPool", pool(0));
        assertEquals(primary.getClientSelectionFailureReason(false), "poolDisabled");
        assertEquals(primary.getClientSelectionFailureReason(true), "poolDisabled");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void cloneWritesContributeOnlyToWriteSelection() throws Exception {
        EVCacheClientPool primary = pool(0);
        EVCacheClientPool clone = pool(1);
        Property<Set<String>> cloneWrites = mock(Property.class);
        when(cloneWrites.get()).thenReturn(Collections.singleton(clone.getAppName()));
        field(primary, "cloneWrite", cloneWrites);
        assertEquals(primary.getClientSelectionFailureReason(false), "poolDisabled");
        assertEquals(primary.getClientSelectionFailureReason(true), "noAccessibleAsg");
        clients(clone, true, mock(EVCacheClient.class));
        assertEquals(primary.getClientSelectionFailureReason(true), "nullClient");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void diagnosticLookupDoesNotInitializeMissingClone() throws Exception {
        EVCacheClientPool primary = pool(0);
        Property<Set<String>> cloneWrites = mock(Property.class);
        when(cloneWrites.get()).thenReturn(Collections.singleton("MISSING_CLONE"));
        field(primary, "cloneWrite", cloneWrites);
        assertEquals(primary.getClientSelectionFailureReason(true), "nullClient");
        verify(manager).getExistingEVCacheClientPool("MISSING_CLONE");
        verify(manager, never()).getEVCacheClientPool("MISSING_CLONE");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void eligibleLocalAsgSkipsAlternateDiagnostics() throws Exception {
        EVCacheClientPool primary = pool(1);
        clients(primary, true, mock(EVCacheClient.class));
        Property<Set<String>> cloneWrites = mock(Property.class);
        field(primary, "cloneWrite", cloneWrites);
        assertEquals(primary.getClientSelectionFailureReason(true), "nullClient");
        verify(cloneWrites, never()).get();
    }

    @Test
    public void changingPoolSizeDoesNotReuseOldReasonCounter() throws Exception {
        EVCacheClientPool pool = pool(0);
        EVCache cache = cache(pool, false);
        assertNull(cache.get("key"));
        properties.setProperty(pool.getAppName() + ".EVCacheClientPool.poolSize", 1);
        assertNull(cache.get("key"));
        properties.setProperty(pool.getAppName() + ".EVCacheClientPool.poolSize", 0);
        assertNull(cache.get("key"));
        assertEquals(count(pool, "GET", "poolDisabled"), 2L);
        assertEquals(count(pool, "GET", "noAccessibleAsg"), 1L);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void diagnosticFailureRetainsNullClientAndDoesNotThrow() throws Exception {
        EVCacheClientPool pool = pool(0);
        Property<Set<String>> cloneWrites = mock(Property.class);
        when(cloneWrites.get()).thenThrow(new IllegalStateException("configuration unavailable"));
        field(pool, "cloneWrite", cloneWrites);
        assertEquals(pool.getClientSelectionFailureReason(true), "nullClient");
    }

    @Test
    public void exceptionBehaviorIsPreserved() throws Exception {
        for (int size : new int[] {0, 1}) {
            EVCacheClientPool pool = pool(size);
            EVCache cache = cache(pool, true);
            expectThrows(EVCacheException.class, () -> cache.get("key"));
            expectThrows(EVCacheException.class, () -> cache.set("key", "value"));
            expectThrows(java.util.concurrent.ExecutionException.class, () -> cache.getAsync("key").get());
        }
    }
}
