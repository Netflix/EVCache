package net.spy.memcached;

import net.spy.memcached.ops.CASOperation;
import net.spy.memcached.ops.ConcatenationOperation;
import net.spy.memcached.ops.DeleteOperation;
import net.spy.memcached.ops.MutatorOperation;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationStatus;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.ops.TouchOperation;

/**
 * How a write is replicated to an extra write node (a destination that is being filled):
 * <ul>
 *   <li>set: replicated as the same set;</li>
 *   <li>delete: replicated as delete;</li>
 *   <li>add, replace, cas, append/prepend, incr/decr: replicated as a delete (invalidate). Replaying
 *       them on a node that may not hold the key yet would diverge from the primary; the data mover
 *       copies the primary's resulting value instead;</li>
 *   <li>touch: not replicated (the operation does not expose its expiration); the destination may
 *       expire a touched key earlier than the primary, which costs a miss, never a wrong value.</li>
 * </ul>
 */
final class EVCacheWriteFanout {

    private EVCacheWriteFanout() {}

    static boolean isWrite(Operation o) {
        return o instanceof StoreOperation || o instanceof CASOperation || o instanceof DeleteOperation
                || o instanceof MutatorOperation || o instanceof ConcatenationOperation || o instanceof TouchOperation;
    }

    /** @return the operation to send to an extra write node, or null to send nothing */
    static Operation copyFor(String key, Operation o, OperationFactory ops) {
        if (o instanceof StoreOperation) {
            final StoreOperation s = (StoreOperation) o;
            // The binary StoreOperationImpl also implements CASOperation; only a non-zero CAS value
            // makes it a real compare-and-set.
            final boolean cas = o instanceof CASOperation && ((CASOperation) o).getCasValue() != 0;
            if (s.getStoreType() == StoreType.set && !cas) {
                return ops.store(StoreType.set, key, s.getFlags(), s.getExpiration(), s.getData(), NOOP_STORE);
            }
            return ops.delete(key, NOOP_DELETE);
        }
        if (o instanceof DeleteOperation || o instanceof CASOperation
                || o instanceof MutatorOperation || o instanceof ConcatenationOperation) {
            return ops.delete(key, NOOP_DELETE);
        }
        return null; // touch
    }

    private static final StoreOperation.Callback NOOP_STORE = new StoreOperation.Callback() {
        @Override public void gotData(String key, long cas) {}
        @Override public void receivedStatus(OperationStatus status) {}
        @Override public void complete() {}
    };

    private static final DeleteOperation.Callback NOOP_DELETE = new DeleteOperation.Callback() {
        @Override public void gotData(long cas) {}
        @Override public void receivedStatus(OperationStatus status) {}
        @Override public void complete() {}
    };
}
