package com.hup.dualwrite;

import com.hup.cluster.ClusterOperations;
import com.hup.metrics.ProxyMetrics;
import com.hup.protocol.v1.MessageTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Persistent retry queue for failed secondary writes during dual-write phases.
 * <p>
 * Current implementation uses an in-memory {@link ConcurrentLinkedQueue}.
 * A production deployment would back this with RocksDB or similar durable storage
 * to survive proxy restarts without losing pending retries.
 * <p>
 * A single daemon thread drains the queue, retrying entries with exponential backoff.
 * Failed retries are re-enqueued with an incremented attempt count.
 */
public class RetryQueue {

    private static final Logger LOG = LoggerFactory.getLogger(RetryQueue.class);

    private final ClusterOperations secondaryClient;
    private final ProxyMetrics metrics;
    private final int maxDepth;
    private final long initialBackoffMs;
    private final long maxBackoffMs;

    private final ConcurrentLinkedQueue<RetryEntry> queue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger depth = new AtomicInteger();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread retryThread;

    /**
     * @param secondaryClient the cluster to retry writes against
     * @param metrics         metrics collector for recording retry outcomes
     * @param maxDepth        maximum queue depth; entries are dropped with a warning beyond this
     * @param initialBackoffMs base backoff delay for the first retry
     * @param maxBackoffMs    maximum backoff delay cap
     */
    public RetryQueue(ClusterOperations secondaryClient, ProxyMetrics metrics,
                      int maxDepth, long initialBackoffMs, long maxBackoffMs) {
        this.secondaryClient = secondaryClient;
        this.metrics = metrics;
        this.maxDepth = maxDepth;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
    }

    /**
     * Enqueue a failed secondary write for retry.
     * If the queue exceeds {@code maxDepth}, the entry is dropped and a warning is logged.
     */
    public void enqueue(RetryEntry entry) {
        int currentDepth = depth.get();
        if (currentDepth >= maxDepth) {
            LOG.warn("Retry queue at max depth {} — dropping entry: {}", maxDepth, entry);
            metrics.recordSecondaryWriteFailure("secondary", "dropped");
            return;
        }
        queue.offer(entry);
        int newDepth = depth.incrementAndGet();
        LOG.debug("Enqueued retry entry (depth={}): {}", newDepth, entry);
    }

    /**
     * Start the background retry drain thread.
     */
    public void start() {
        if (!running.compareAndSet(false, true)) {
            LOG.warn("Retry queue drain thread already running");
            return;
        }
        retryThread = new Thread(this::drainLoop, "hup-retry-drain");
        retryThread.setDaemon(true);
        retryThread.start();
        LOG.info("Retry queue drain thread started");
    }

    /**
     * Stop the background retry drain thread gracefully.
     */
    public void stop() {
        running.set(false);
        Thread t = retryThread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        LOG.info("Retry queue drain thread stopped. Remaining entries: {}", depth.get());
    }

    /**
     * Returns the current number of entries in the retry queue.
     */
    public int depth() {
        return depth.get();
    }

    /**
     * Returns the age in milliseconds of the oldest entry in the queue,
     * or 0 if the queue is empty.
     */
    public long oldestEntryAge() {
        RetryEntry head = queue.peek();
        if (head == null) {
            return 0;
        }
        return head.ageMs();
    }

    // ── Internal drain loop ─────────────────────────────────────────

    private void drainLoop() {
        LOG.info("Retry drain loop started");
        while (running.get()) {
            RetryEntry entry = queue.poll();
            if (entry == null) {
                try {
                    Thread.sleep(50); // idle poll interval
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                continue;
            }
            depth.decrementAndGet();

            long backoff = computeBackoff(entry.attemptCount());
            if (backoff > 0) {
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    // Re-enqueue before breaking so we don't lose this entry
                    reEnqueue(entry);
                    break;
                }
            }

            try {
                executeRetry(entry);
                LOG.debug("Retry succeeded after {} attempts: {}", entry.attemptCount() + 1, entry);
            } catch (Exception e) {
                LOG.warn("Retry failed (attempt {}): {} — {}", entry.attemptCount() + 1, entry, e.getMessage());
                metrics.recordSecondaryWriteFailure("secondary", "retry_failed");
                reEnqueue(entry.withIncrementedAttempt());
            }
        }
        LOG.info("Retry drain loop exiting");
    }

    private void reEnqueue(RetryEntry entry) {
        int currentDepth = depth.get();
        if (currentDepth >= maxDepth) {
            LOG.error("Retry queue full on re-enqueue — permanently dropping entry: {}", entry);
            metrics.recordSecondaryWriteFailure("secondary", "dropped");
            return;
        }
        queue.offer(entry);
        depth.incrementAndGet();
    }

    /**
     * Compute exponential backoff: min(initialBackoffMs * 2^attemptCount, maxBackoffMs).
     */
    private long computeBackoff(int attemptCount) {
        if (attemptCount <= 0) {
            return 0;
        }
        long backoff = initialBackoffMs * (1L << Math.min(attemptCount, 30));
        return Math.min(backoff, maxBackoffMs);
    }

    /**
     * Execute the correct cluster operation based on the entry's message type.
     */
    private void executeRetry(RetryEntry entry) {
        int msgType = entry.messageType();
        switch (msgType) {
            case MessageTypes.MAP_PUT -> secondaryClient.mapPut(
                    entry.mapName(), entry.keyData(), entry.valueData(), entry.ttlMs());

            case MessageTypes.MAP_SET -> secondaryClient.mapSet(
                    entry.mapName(), entry.keyData(), entry.valueData(), entry.ttlMs());

            case MessageTypes.MAP_REMOVE -> secondaryClient.mapRemove(
                    entry.mapName(), entry.keyData());

            case MessageTypes.MAP_DELETE -> secondaryClient.mapDelete(
                    entry.mapName(), entry.keyData());

            case MessageTypes.MAP_PUT_IF_ABSENT -> secondaryClient.mapPutIfAbsent(
                    entry.mapName(), entry.keyData(), entry.valueData(), entry.ttlMs());

            case MessageTypes.MAP_REPLACE -> secondaryClient.mapReplace(
                    entry.mapName(), entry.keyData(), entry.valueData());

            case MessageTypes.MAP_REPLACE_IF_SAME -> secondaryClient.mapReplaceIfSame(
                    entry.mapName(), entry.keyData(), entry.valueData(), entry.valueData());

            case MessageTypes.MAP_REMOVE_IF_SAME -> secondaryClient.mapRemoveIfSame(
                    entry.mapName(), entry.keyData(), entry.valueData());

            case MessageTypes.MAP_CLEAR -> secondaryClient.mapClear(entry.mapName());

            default -> LOG.warn("Unknown message type for retry: 0x{}", Integer.toHexString(msgType));
        }
    }
}
