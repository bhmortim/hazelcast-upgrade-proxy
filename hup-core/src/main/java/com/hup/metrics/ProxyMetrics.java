package com.hup.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Micrometer-based metrics for the Hazelcast Upgrade Proxy.
 * All metric names are prefixed with {@code hup_}.
 *
 * <p>This class creates a {@link PrometheusMeterRegistry} internally and exposes
 * a {@link #scrape()} method that returns Prometheus text format for the metrics endpoint.</p>
 */
public class ProxyMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(ProxyMetrics.class);
    private static final String PREFIX = "hup_";

    private final PrometheusMeterRegistry prometheusRegistry;

    // Gauges backed by atomic values
    private final AtomicLong retryQueueDepth = new AtomicLong(0);
    private final AtomicInteger activeClientConnections = new AtomicInteger(0);

    // Migration progress tracking: mapName -> (completed, total)
    private final ConcurrentHashMap<String, AtomicLong> migrationCompleted = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> migrationTotal = new ConcurrentHashMap<>();

    public ProxyMetrics() {
        this.prometheusRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        // Register static gauges
        prometheusRegistry.gauge(PREFIX + "retry_queue_depth", retryQueueDepth);
        prometheusRegistry.gauge(PREFIX + "active_client_connections", activeClientConnections);

        LOG.info("ProxyMetrics initialized with Prometheus registry");
    }

    // ── Operation counters ───────────────────────────────────────────

    /**
     * Record that an operation was executed.
     *
     * @param phase     current migration phase (e.g. "PASSTHROUGH", "DUAL_WRITE")
     * @param cluster   target cluster ("legacy", "modern", "both")
     * @param service   Hazelcast service name (e.g. "hz:impl:mapService")
     * @param operation operation name (e.g. "get", "put", "remove")
     * @param result    outcome ("success", "failure", "timeout")
     */
    public void recordOperation(String phase, String cluster, String service, String operation, String result) {
        Counter.builder(PREFIX + "operations_total")
                .description("Total proxy operations")
                .tag("phase", phase)
                .tag("cluster", cluster)
                .tag("service", service)
                .tag("operation", operation)
                .tag("result", result)
                .register(prometheusRegistry)
                .increment();
    }

    // ── Operation latency ────────────────────────────────────────────

    /**
     * Record operation latency.
     *
     * @param phase     current migration phase
     * @param cluster   target cluster
     * @param service   Hazelcast service name
     * @param operation operation name
     * @param nanos     elapsed time in nanoseconds
     */
    public void recordLatency(String phase, String cluster, String service, String operation, long nanos) {
        Timer.builder(PREFIX + "operation_latency")
                .description("Operation latency")
                .tag("phase", phase)
                .tag("cluster", cluster)
                .tag("service", service)
                .tag("operation", operation)
                .register(prometheusRegistry)
                .record(nanos, TimeUnit.NANOSECONDS);
    }

    // ── Dual-write secondary failure ─────────────────────────────────

    /**
     * Record a failure writing to the secondary cluster during dual-write.
     *
     * @param cluster   the secondary cluster that failed
     * @param errorType classification of the error (e.g. "timeout", "connection_lost", "rejected")
     */
    public void recordSecondaryWriteFailure(String cluster, String errorType) {
        Counter.builder(PREFIX + "secondary_write_failures_total")
                .description("Failures writing to the secondary cluster during dual-write")
                .tag("cluster", cluster)
                .tag("error_type", errorType)
                .register(prometheusRegistry)
                .increment();
    }

    // ── Retry queue depth ────────────────────────────────────────────

    /**
     * Update the current retry queue depth gauge.
     */
    public void setRetryQueueDepth(long depth) {
        retryQueueDepth.set(depth);
    }

    // ── Migration progress ───────────────────────────────────────────

    /**
     * Update migration progress for a given map.
     *
     * @param mapName   name of the map being migrated
     * @param completed number of partitions completed
     * @param total     total number of partitions to migrate
     */
    public void setMigrationProgress(String mapName, int completed, int total) {
        migrationCompleted.computeIfAbsent(mapName, name -> {
            AtomicLong val = new AtomicLong(0);
            prometheusRegistry.gauge(PREFIX + "migration_completed_partitions",
                    Tags.of("map", name), val);
            return val;
        }).set(completed);

        migrationTotal.computeIfAbsent(mapName, name -> {
            AtomicLong val = new AtomicLong(0);
            prometheusRegistry.gauge(PREFIX + "migration_total_partitions",
                    Tags.of("map", name), val);
            return val;
        }).set(total);
    }

    // ── Validation counters ──────────────────────────────────────────

    /**
     * Record a validation sample result.
     *
     * @param mapName name of the map validated
     * @param match   true if legacy and modern values matched
     */
    public void recordValidationSample(String mapName, boolean match) {
        Counter.builder(PREFIX + "validation_samples_total")
                .description("Validation sample results")
                .tag("map", mapName)
                .tag("match", String.valueOf(match))
                .register(prometheusRegistry)
                .increment();
    }

    // ── Client connections ───────────────────────────────────────────

    /**
     * Update the active client connection count gauge.
     */
    public void setActiveClientConnections(int count) {
        activeClientConnections.set(count);
    }

    // ── Exposition ───────────────────────────────────────────────────

    /**
     * Scrape all metrics in Prometheus text exposition format.
     */
    public String scrape() {
        return prometheusRegistry.scrape();
    }

    /**
     * Return the underlying Micrometer registry for custom metric registration.
     */
    public MeterRegistry getRegistry() {
        return prometheusRegistry;
    }
}
