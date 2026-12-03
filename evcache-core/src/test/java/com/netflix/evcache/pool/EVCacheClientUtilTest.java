package com.netflix.evcache.pool;

import static org.mockito.Matchers.any;
import static org.mockito.Matchers.anyBoolean;
import static org.mockito.Matchers.anyInt;
import static org.mockito.Matchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import com.netflix.evcache.EVCacheKey;
import com.netflix.evcache.EVCacheLatch;
import com.netflix.evcache.EVCacheLatch.Policy;
import com.netflix.evcache.operation.EVCacheLatchImpl;
import com.netflix.evcache.operation.PendingWrite;
import com.netflix.evcache.util.KeyHasher.HashingAlgorithm;

import net.spy.memcached.CachedData;
import net.spy.memcached.transcoders.Transcoder;

public class EVCacheClientUtilTest {

    private static final String APP = "EVCACHE_TEST";
    private static final int TTL = 60;
    private static final CachedData VALUE = new CachedData(0, "value".getBytes(StandardCharsets.UTF_8), CachedData.MAX_SIZE);

    /**
     * One copy (server group) of the cache, without a server: ADD answers at once, SET returns a real write future that the
     * test answers later. Like EVCacheMemcachedClient, a write-only copy does not add its future to the latch.
     */
    private static EVCacheClient copy(boolean writeOnly, boolean hasTheKey, List<PendingWrite> sets) throws Exception {
        EVCacheClient client = mock(EVCacheClient.class);
        when(client.isInWriteOnly()).thenReturn(writeOnly);
        when(client.getHashingAlgorithm()).thenReturn(HashingAlgorithm.NO_HASHING);
        when(client.add(anyString(), anyInt(), any(CachedData.class), any(EVCacheLatch.class)))
                .thenReturn(CompletableFuture.completedFuture(!hasTheKey));      // ADD is refused where the key already is
        when(client.get(anyString(), any(Transcoder.class), anyBoolean(), anyBoolean())).thenReturn(hasTheKey ? VALUE : null);
        when(client.set(anyString(), any(CachedData.class), anyInt(), any(EVCacheLatch.class))).thenAnswer(invocation -> {
            PendingWrite set = new PendingWrite();
            sets.add(set);
            if (!writeOnly) {
                ((EVCacheLatchImpl) invocation.getArguments()[3]).addFuture(set.future());
            }
            return set.future();
        });
        return client;
    }

    @DataProvider
    public Object[][] policies() {
        return new Object[][] {
            // policy, replies the repair waits for over three read copies
            { Policy.ONE, 1 },
            { Policy.QUORUM, 2 },
            { Policy.ALL_MINUS_1, 2 },
            { Policy.ALL, 3 },
        };
    }

    /**
     * A deploy: three read copies, and three write-only copies of the new generation. The first copy takes the ADD and the
     * second already has the key, so add() repairs it by setting the second copy's value on every copy. Only the read copies'
     * replies reach the repair's latch, so it must not wait for more than three.
     */
    @Test(dataProvider = "policies")
    public void theRepairOfASplitAddWaitsOnlyForTheReadCopies(Policy policy, int expected) throws Exception {
        List<PendingWrite> sets = new ArrayList<>();
        EVCacheClient[] copies = {
            copy(false, false, sets), copy(false, true, sets), copy(false, false, sets),
            copy(true, false, sets), copy(true, false, sets), copy(true, false, sets),
        };
        EVCacheKey key = new EVCacheKey(APP, "key", "key", HashingAlgorithm.NO_HASHING, null, null, null);

        EVCacheLatch latch = new EVCacheClientUtil(APP, 10).add(key, VALUE, null, TTL, policy, copies, 3, true);

        assertEquals(sets.size(), 6, "the repair sets the value on every copy");
        for (PendingWrite set : sets) {
            set.stored();                                       // every copy answers
        }
        assertTrue(latch.await(2, TimeUnit.SECONDS), policy + ": the repair's latch opens once every copy has answered");
        assertEquals(latch.getExpectedCompleteCount(), expected, policy + ": replies the repair waits for");
    }
}
