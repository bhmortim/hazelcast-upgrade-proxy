package com.hup.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Periodically checks cluster connectivity and exposes health status.
 *
 * <p>A daemon thread probes both the legacy and modern clusters every 5 seconds
 * and caches the results. The monitor is safe to use even when the modern cluster
 * is not yet configured (pass {@code null}).</p>
 *
 * <p>Implements {@link Closeable} so it can be used in try-with-resources blocks
 * or shut down explicitly.</p>
 */
public class ClusterHealthMonitor implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(ClusterHealthMonitor.class);
    private static final long CHECK_INTERVAL_MS = 5_000;

    private final ClusterOperations legacy;
    private final ClusterOperations modern; // nullable

    private final AtomicBoolean legacyHealthy = new AtomicBoolean(false);
    private final AtomicBoolean modernHealthy = new AtomicBoolean(false);
    private final AtomicReference<Instant> lastLegacyCheck = new AtomicReference<>(Instant.EPOCH);
    private final AtomicReference<Instant> lastModernCheck = new AtomicReference<>(Instant.EPOCH);
    private final AtomicReference<String> legacyError = new AtomicReference<>(null);
    private final AtomicReference<String> modernError = new AtomicReference<>(null);

    private volatile boolean running;
    private Thread monitorThread;

    /**
     * Create a health monitor for the given cluster clients.
     *
     * @param legacy  the legacy 3.11 cluster client (must not be null)
     * @param modern  the modern 5.x cluster client (may be null if not yet configured)
     */
    public ClusterHealthMonitor(ClusterOperations legacy, ClusterOperations modern) {
        if (legacy == null) {
            throw new IllegalArgumentException("Legacy cluster operations must not be null");
        }
        this.legacy = legacy;
        this.modern = modern;
        start();
    }

    // ── Lifecycle ────────────────────────────────────────────────────

    private void start() {
        running = true;
        monitorThread = new Thread(this::monitorLoop, "hup-health-monitor");
        monitorThread.setDaemon(true);
        monitorThread.start();
        LOG.info("Cluster health monitor started (interval={}ms, modernConfigured={})",
                CHECK_INTERVAL_MS, modern != null);
    }

    @Override
    public void close() {
        running = false;
        if (monitorThread != null) {
            monitorThread.interrupt();
            try {
                monitorThread.join(CHECK_INTERVAL_MS * 2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.warn("Interrupted while waiting for health monitor thread to stop");
            }
            monitorThread = null;
        }
        LOG.info("Cluster health monitor stopped");
    }

    // ── Monitor loop ─────────────────────────────────────────────────

    private void monitorLoop() {
        LOG.debug("Health monitor thread running");
        while (running) {
            checkLegacy();
            checkModern();
            try {
                Thread.sleep(CHECK_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (!running) {
                    LOG.debug("Health monitor thread interrupted during shutdown");
                    break;
                }
            }
        }
        LOG.debug("Health monitor thread exiting");
    }

    private void checkLegacy() {
        try {
            boolean connected = legacy.isConnected();
            legacyHealthy.set(connected);
            legacyError.set(connected ? null : "not connected");
            lastLegacyCheck.set(Instant.now());
            if (!connected) {
                LOG.warn("Legacy cluster health check: NOT connected");
            }
        } catch (Exception e) {
            legacyHealthy.set(false);
            legacyError.set(e.getMessage());
            lastLegacyCheck.set(Instant.now());
            LOG.warn("Legacy cluster health check failed: {}", e.getMessage());
        }
    }

    private void checkModern() {
        if (modern == null) {
            modernHealthy.set(false);
            modernError.set("not configured");
            lastModernCheck.set(Instant.now());
            return;
        }
        try {
            boolean connected = modern.isConnected();
            modernHealthy.set(connected);
            modernError.set(connected ? null : "not connected");
            lastModernCheck.set(Instant.now());
            if (!connected) {
                LOG.warn("Modern cluster health check: NOT connected");
            }
        } catch (Exception e) {
            modernHealthy.set(false);
            modernError.set(e.getMessage());
            lastModernCheck.set(Instant.now());
            LOG.warn("Modern cluster health check failed: {}", e.getMessage());
        }
    }

    // ── Public health queries ────────────────────────────────────────

    /**
     * Whether the legacy cluster is currently healthy (connected and running).
     */
    public boolean isLegacyHealthy() {
        return legacyHealthy.get();
    }

    /**
     * Whether the modern cluster is currently healthy (connected and running).
     * Returns {@code false} if the modern cluster was not configured.
     */
    public boolean isModernHealthy() {
        return modernHealthy.get();
    }

    /**
     * Return a snapshot of health details for both clusters.
     * Suitable for serialization to JSON via the admin API.
     *
     * @return map containing legacy and modern health status, last check times, and any error messages
     */
    public Map<String, Object> getStatus() {
        Map<String, Object> status = new LinkedHashMap<>();

        Map<String, Object> legacyStatus = new LinkedHashMap<>();
        legacyStatus.put("healthy", legacyHealthy.get());
        legacyStatus.put("lastCheck", lastLegacyCheck.get().toString());
        String legErr = legacyError.get();
        if (legErr != null) {
            legacyStatus.put("error", legErr);
        }
        status.put("legacy", legacyStatus);

        Map<String, Object> modernStatus = new LinkedHashMap<>();
        modernStatus.put("configured", modern != null);
        modernStatus.put("healthy", modernHealthy.get());
        modernStatus.put("lastCheck", lastModernCheck.get().toString());
        String modErr = modernError.get();
        if (modErr != null) {
            modernStatus.put("error", modErr);
        }
        status.put("modern", modernStatus);

        return status;
    }
}
