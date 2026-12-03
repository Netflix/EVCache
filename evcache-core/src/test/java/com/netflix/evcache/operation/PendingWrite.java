package com.netflix.evcache.operation;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.OperationStatus;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.protocol.ascii.AsciiOperationFactory;

/**
 * A real spymemcached write future that has not been answered yet, set up the way EVCacheMemcachedClient sets one up before it
 * sends the operation. {@link #stored()} completes it the way spymemcached does, which notifies its listeners: the latch, once
 * the future has been added to it.
 */
public final class PendingWrite {

    private static final ExecutorService LISTENERS = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "pending-write-listener");
        thread.setDaemon(true);
        return thread;
    });

    private static final StoreOperation.Callback NO_CALLBACK = new StoreOperation.Callback() {
        @Override public void gotData(String key, long cas) { }
        @Override public void receivedStatus(OperationStatus status) { }
        @Override public void complete() { }
    };

    private final CountDownLatch answered = new CountDownLatch(1);
    private final OperationFuture<Boolean> future;

    public PendingWrite() {
        future = new OperationFuture<>("key", answered, 5000, LISTENERS);
        future.setOperation(new AsciiOperationFactory().store(StoreType.set, "key", 0, 60, new byte[] {1}, NO_CALLBACK));
    }

    public OperationFuture<Boolean> future() {
        return future;
    }

    /** The copy answers STORED. */
    public void stored() {
        future.set(Boolean.TRUE, new OperationStatus(true, "STORED"));
        answered.countDown();
        future.signalComplete();
    }
}
