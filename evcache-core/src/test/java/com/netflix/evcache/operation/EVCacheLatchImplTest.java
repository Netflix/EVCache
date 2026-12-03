package com.netflix.evcache.operation;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import java.util.concurrent.TimeUnit;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import com.netflix.evcache.EVCacheLatch.Policy;

public class EVCacheLatchImplTest {

    @DataProvider
    public Object[][] repliesToWaitFor() {
        return new Object[][] {
            // policy, copies, replies the latch waits for
            { Policy.NONE, 3, 0 },
            { Policy.ONE, 3, 1 },
            { Policy.QUORUM, 1, 1 },
            { Policy.QUORUM, 2, 1 },
            { Policy.QUORUM, 3, 2 },    // the example in EVCacheLatch.Policy's Javadoc
            { Policy.QUORUM, 4, 3 },
            { Policy.QUORUM, 5, 3 },
            { Policy.QUORUM, 6, 4 },
            { Policy.QUORUM, 9, 5 },
            { Policy.ALL_MINUS_1, 3, 2 },
            { Policy.ALL_MINUS_1, 6, 5 },
            { Policy.ALL, 3, 3 },
            { Policy.QUORUM, 0, 0 },    // no copy to write to
        };
    }

    @Test(dataProvider = "repliesToWaitFor")
    public void theLatchWaitsForTheRepliesItsPolicyAsksFor(Policy policy, int copies, int expected) {
        EVCacheLatchImpl latch = new EVCacheLatchImpl(policy, copies, "evcache_test");

        assertEquals(latch.getExpectedCompleteCount(), expected, policy + " over " + copies + " copies");
        assertEquals(latch.getExpectedSuccessCount(), expected, policy + " over " + copies + " copies");
        assertEquals(latch.getPendingCount(), expected, policy + " over " + copies + " copies");
    }

    /** The count is set when the latch is built, before any future is added, so it must come from the number of copies. */
    @Test
    public void aQuorumLatchOverThreeCopiesStaysClosedUntilTheSecondCopyAnswers() throws Exception {
        EVCacheLatchImpl latch = new EVCacheLatchImpl(Policy.QUORUM, 3, "evcache_test");
        assertTrue(latch.getAllFutures().isEmpty(), "no future is added while the latch is built");
        int countWhenBuilt = latch.getExpectedCompleteCount();
        PendingWrite[] copies = { new PendingWrite(), new PendingWrite(), new PendingWrite() };
        for (PendingWrite copy : copies) {
            latch.addFuture(copy.future());
        }
        assertEquals(latch.getExpectedCompleteCount(), countWhenBuilt, "adding the futures does not change the count");

        copies[0].stored();
        assertFalse(latch.await(500, TimeUnit.MILLISECONDS), "one reply out of three is not a quorum");
        assertEquals(latch.getSuccessCount(), 1);

        copies[1].stored();
        assertTrue(latch.await(5, TimeUnit.SECONDS), "two replies out of three are a quorum");
    }
}
