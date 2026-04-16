package com.hup.migration;

import com.hup.cluster.ClusterOperations;
import com.hup.cluster.MapScanResult;
import com.hup.config.ProxyConfig;
import com.hup.metrics.ProxyMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bulk data migration engine that copies historical data from the legacy (3.11)
 * cluster to the modern (5.x) cluster.
 *
 * <p>Migration proceeds map-by-map (ordered by priority), partition-by-partition.
 * It uses {@link MigrationCheckpoint} for crash recovery and {@link ThrottleController}
 * for rate limiting. Progress is reported through {@link ProxyMetrics}.</p>
 */
public class MigrationEngine {

    private static final Logger LOG = LoggerFactory.getLogger(MigrationEngine.class);

    private final ClusterOperations legacy;
    private final ClusterOperations modern;
    private final ProxyConfig config;
    private final ProxyMetrics metrics;

    private final ThrottleController throttle;
    private final MigrationCheckpoint checkpoint;

    private volatile ExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean paused = new AtomicBoolean(false);
    private final Object pauseLock = new Object();

    /** Per-map migration counters: mapName -> entries migrated. */
    private final ConcurrentHashMap<String, AtomicLong> entriesMigrated = new ConcurrentHashMap<>();

    /**
     * Status of a single map's migration.
     */
    public record MigrationMapStatus(
            String mapName,
            int totalPartitions,
            int completedPartitions,
            long entriesMigrated,
            boolean complete
    ) {}

    public MigrationEngine(ClusterOperations legacy,
                           ClusterOperations modern,
                           ProxyConfig config,
                           ProxyMetrics metrics) {
        this.legacy = legacy;
        this.modern = modern;
        this.config = config;
        this.metrics = metrics;
        this.throttle = new ThrottleController(config.getMigration().getEntriesPerSecond());

        String checkpointPath = config.getDualWrite().getRetryPersistencePath() + "/migration-checkpoint.json";
        this.checkpoint = new MigrationCheckpoint(checkpointPath);
    }

    /**
     * Start the migration in background threads.
     * One thread per concurrent partition up to the configured limit.
     */
    public void start() {
        if (running.getAndSet(true)) {
            LOG.warn("Migration engine is already running");
            return;
        }

        paused.set(false);
        checkpoint.load();

        int concurrency = config.getMigration().getConcurrentPartitions();
        executor = Executors.newFixedThreadPool(concurrency + 1, r -> {
            Thread t = new Thread(r, "hup-migration");
            t.setDaemon(true);
            return t;
        });

        executor.submit(this::runMigration);
        LOG.info("Migration engine started with {} concurrent partition workers", concurrency);
    }

    /**
     * Stop migration gracefully, saving the checkpoint.
     */
    public void stop() {
        if (!running.getAndSet(false)) {
            return;
        }
        // Wake any paused threads
        resume();

        ExecutorService exec = this.executor;
        if (exec != null) {
            exec.shutdownNow();
            try {
                if (!exec.awaitTermination(30, TimeUnit.SECONDS)) {
                    LOG.warn("Migration executor did not terminate within 30s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        checkpoint.save();
        LOG.info("Migration engine stopped");
    }

    /**
     * Pause migration. Workers will block until {@link #resume()} is called.
     */
    public void pause() {
        paused.set(true);
        LOG.info("Migration paused");
    }

    /**
     * Resume migration after a pause.
     */
    public void resume() {
        paused.set(false);
        synchronized (pauseLock) {
            pauseLock.notifyAll();
        }
        LOG.info("Migration resumed");
    }

    public boolean isRunning() {
        return running.get();
    }

    public boolean isPaused() {
        return paused.get();
    }

    /**
     * Return current migration progress for all configured maps.
     */
    public Map<String, MigrationMapStatus> getProgress() {
        Map<String, MigrationMapStatus> progress = new HashMap<>();
        int partitionCount = getPartitionCount();

        for (ProxyConfig.MapConfig mapCfg : config.getMigration().getMaps()) {
            String mapName = mapCfg.getName();
            int completed = checkpoint.getCompletedPartitionCount(mapName);
            long migrated = entriesMigrated.getOrDefault(mapName, new AtomicLong(0)).get();
            progress.put(mapName, new MigrationMapStatus(
                    mapName, partitionCount, completed, migrated,
                    completed >= partitionCount
            ));
        }

        return progress;
    }

    /**
     * Check if all configured maps have completed migration.
     */
    public boolean isComplete() {
        int partitionCount = getPartitionCount();
        for (ProxyConfig.MapConfig mapCfg : config.getMigration().getMaps()) {
            if (checkpoint.getCompletedPartitionCount(mapCfg.getName()) < partitionCount) {
                return false;
            }
        }
        return true;
    }

    // ── Internal migration logic ────────────────────────────────────

    private void runMigration() {
        try {
            int partitionCount = getPartitionCount();
            int concurrency = config.getMigration().getConcurrentPartitions();
            Semaphore concurrencySemaphore = new Semaphore(concurrency);

            // Sort maps by priority (lower = higher priority)
            List<ProxyConfig.MapConfig> maps = config.getMigration().getMaps().stream()
                    .sorted(Comparator.comparingInt(ProxyConfig.MapConfig::getPriority))
                    .toList();

            for (ProxyConfig.MapConfig mapCfg : maps) {
                if (!running.get()) break;

                String mapName = mapCfg.getName();
                LOG.info("Starting migration for map: {} (priority {})", mapName, mapCfg.getPriority());

                for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
                    if (!running.get()) break;
                    waitWhilePaused();

                    if (checkpoint.isPartitionComplete(mapName, partitionId)) {
                        LOG.trace("Skipping already-complete partition {} for map {}", partitionId, mapName);
                        continue;
                    }

                    concurrencySemaphore.acquire();
                    final int pid = partitionId;

                    executor.submit(() -> {
                        try {
                            migratePartition(mapName, pid, partitionCount);
                        } catch (Exception e) {
                            if (running.get()) {
                                LOG.error("Error migrating partition {} of map {}", pid, mapName, e);
                            }
                        } finally {
                            concurrencySemaphore.release();
                        }
                    });
                }

                // Wait for all partition workers for this map to finish
                concurrencySemaphore.acquire(concurrency);
                concurrencySemaphore.release(concurrency);

                if (running.get()) {
                    LOG.info("Migration complete for map: {}", mapName);
                }
            }

            if (running.get()) {
                LOG.info("All map migrations complete");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.debug("Migration coordinator interrupted");
        } catch (Exception e) {
            LOG.error("Migration coordinator failed", e);
        }
    }

    private void migratePartition(String mapName, int partitionId, int totalPartitions) {
        int batchSize = config.getMigration().getBatchSize();
        int cursor = checkpoint.getCursor(mapName, partitionId);
        long partitionEntries = 0;

        LOG.debug("Migrating map={}, partition={}, startCursor={}", mapName, partitionId, cursor);

        while (running.get()) {
            waitWhilePaused();
            if (!running.get()) break;

            MapScanResult result = legacy.mapScan(mapName, partitionId, cursor, batchSize);

            if (!result.entries().isEmpty()) {
                // Build putAll batch
                Map<byte[], byte[]> batch = new HashMap<>(result.entries().size());
                for (Map.Entry<byte[], byte[]> entry : result.entries()) {
                    batch.put(entry.getKey(), entry.getValue());
                }

                modern.mapPutAll(mapName, batch);

                partitionEntries += batch.size();
                entriesMigrated.computeIfAbsent(mapName, k -> new AtomicLong(0))
                        .addAndGet(batch.size());

                throttle.awaitBatch(batch.size());
            }

            cursor = result.nextTableIndex();
            checkpoint.setCursor(mapName, partitionId, cursor);

            if (!result.hasMore()) {
                break;
            }
        }

        if (running.get()) {
            checkpoint.markPartitionComplete(mapName, partitionId);
            int completed = checkpoint.getCompletedPartitionCount(mapName);
            metrics.setMigrationProgress(mapName, completed, totalPartitions);

            LOG.debug("Partition complete: map={}, partition={}, entries={}, progress={}/{}",
                    mapName, partitionId, partitionEntries, completed, totalPartitions);
        }
    }

    private void waitWhilePaused() {
        while (paused.get() && running.get()) {
            synchronized (pauseLock) {
                try {
                    pauseLock.wait(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private int getPartitionCount() {
        try {
            return legacy.getPartitionCount();
        } catch (Exception e) {
            LOG.warn("Failed to get partition count from legacy cluster, defaulting to 271", e);
            return 271; // Hazelcast default
        }
    }
}
