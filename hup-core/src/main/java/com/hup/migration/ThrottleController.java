package com.hup.migration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rate limiter for migration using a token-bucket approach.
 *
 * <p>The controller enforces a maximum throughput of {@code entriesPerSecond}
 * by tracking the time of the last batch and sleeping if necessary to maintain
 * the target rate. Thread-safe for use by multiple migration worker threads.</p>
 */
public class ThrottleController {

    private static final Logger LOG = LoggerFactory.getLogger(ThrottleController.class);

    private volatile int entriesPerSecond;
    private long lastBatchTimeNanos;
    private int tokensBorrowed;

    /**
     * Create a new throttle controller.
     *
     * @param entriesPerSecond maximum entries per second (0 or negative = unlimited)
     */
    public ThrottleController(int entriesPerSecond) {
        this.entriesPerSecond = entriesPerSecond;
        this.lastBatchTimeNanos = System.nanoTime();
        this.tokensBorrowed = 0;
    }

    /**
     * Block until a token is available for the next entry.
     * Call this once per entry (or once per batch with {@link #awaitBatch(int)}).
     */
    public synchronized void await() {
        awaitBatch(1);
    }

    /**
     * Block until {@code count} tokens are available.
     *
     * @param count number of entries about to be processed
     */
    public synchronized void awaitBatch(int count) {
        if (entriesPerSecond <= 0) {
            return; // unlimited
        }

        tokensBorrowed += count;

        // How many nanoseconds should have elapsed for tokensBorrowed entries
        long requiredNanos = (long) tokensBorrowed * 1_000_000_000L / entriesPerSecond;
        long elapsedNanos = System.nanoTime() - lastBatchTimeNanos;
        long sleepNanos = requiredNanos - elapsedNanos;

        if (sleepNanos > 0) {
            try {
                long sleepMs = sleepNanos / 1_000_000;
                int sleepNanosRemainder = (int) (sleepNanos % 1_000_000);
                Thread.sleep(sleepMs, sleepNanosRemainder);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.debug("Throttle sleep interrupted");
            }
        }

        // Reset window periodically to avoid drift
        if (tokensBorrowed >= entriesPerSecond) {
            lastBatchTimeNanos = System.nanoTime();
            tokensBorrowed = 0;
        }
    }

    /**
     * Dynamically adjust the rate limit.
     *
     * @param entriesPerSecond new maximum entries per second (0 or negative = unlimited)
     */
    public synchronized void setRate(int entriesPerSecond) {
        LOG.info("Throttle rate changed: {} -> {} entries/sec", this.entriesPerSecond, entriesPerSecond);
        this.entriesPerSecond = entriesPerSecond;
        // Reset tracking on rate change
        this.lastBatchTimeNanos = System.nanoTime();
        this.tokensBorrowed = 0;
    }

    /**
     * Return the current rate limit.
     */
    public int getRate() {
        return entriesPerSecond;
    }
}
