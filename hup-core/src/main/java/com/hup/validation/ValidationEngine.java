package com.hup.validation;

import com.hup.cluster.ClusterOperations;
import com.hup.config.ProxyConfig;
import com.hup.metrics.ProxyMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Validates data consistency between the legacy and modern clusters.
 *
 * <p>Validation is performed by comparing key counts and sampling a configurable
 * fraction of keys for byte-level value comparison. Results are reported via
 * {@link ValidationReport} and recorded in {@link ProxyMetrics}.</p>
 */
public class ValidationEngine {

    private static final Logger LOG = LoggerFactory.getLogger(ValidationEngine.class);
    private static final HexFormat HEX = HexFormat.of();
    private static final int MAX_MISMATCH_KEYS_TRACKED = 100;

    private final ClusterOperations legacy;
    private final ClusterOperations modern;
    private final ProxyConfig config;
    private final ProxyMetrics metrics;

    /** Stores the most recent validation reports. */
    private volatile List<ValidationReport> latestReports = List.of();

    public ValidationEngine(ClusterOperations legacy,
                            ClusterOperations modern,
                            ProxyConfig config,
                            ProxyMetrics metrics) {
        this.legacy = legacy;
        this.modern = modern;
        this.config = config;
        this.metrics = metrics;
    }

    /**
     * Validate a single map by comparing key counts and sampling values.
     *
     * @param mapName the map to validate
     * @return a validation report with the results
     */
    public ValidationReport validateMap(String mapName) {
        LOG.info("Starting validation for map: {}", mapName);
        long startMs = System.currentTimeMillis();

        // Step 1: Compare map sizes
        int legacySize = legacy.mapSize(mapName);
        int modernSize = modern.mapSize(mapName);

        LOG.info("Map {} sizes: legacy={}, modern={}", mapName, legacySize, modernSize);

        // Step 2: Get keySet from legacy, sample sampleRate fraction
        double sampleRate = config.getValidation().getSampleRate();
        Set<byte[]> legacyKeys = legacy.mapKeySet(mapName);

        List<byte[]> sampledKeys = new ArrayList<>();
        for (byte[] key : legacyKeys) {
            if (ThreadLocalRandom.current().nextDouble() < sampleRate) {
                sampledKeys.add(key);
            }
        }

        LOG.info("Sampled {} keys out of {} for map {} (rate={})",
                sampledKeys.size(), legacyKeys.size(), mapName, sampleRate);

        // Step 3: Compare values for each sampled key
        int mismatches = 0;
        List<String> mismatchKeys = new ArrayList<>();

        for (byte[] key : sampledKeys) {
            byte[] legacyValue = legacy.mapGet(mapName, key);
            byte[] modernValue = modern.mapGet(mapName, key);

            boolean match = Arrays.equals(legacyValue, modernValue);
            metrics.recordValidationSample(mapName, match);

            if (!match) {
                mismatches++;
                if (mismatchKeys.size() < MAX_MISMATCH_KEYS_TRACKED) {
                    mismatchKeys.add(hexPrefix(key));
                }
                LOG.debug("Mismatch for map {} key {}: legacy={} bytes, modern={} bytes",
                        mapName, hexPrefix(key),
                        legacyValue == null ? "null" : legacyValue.length,
                        modernValue == null ? "null" : modernValue.length);
            }
        }

        long timestampMs = System.currentTimeMillis();
        ValidationReport report = new ValidationReport(
                mapName, legacySize, modernSize,
                sampledKeys.size(), mismatches,
                timestampMs, mismatchKeys
        );

        LOG.info("Validation complete for map {}: passing={}, mismatches={}, duration={}ms",
                mapName, report.isPassing(), mismatches, timestampMs - startMs);

        return report;
    }

    /**
     * Validate all configured maps.
     *
     * @return a list of validation reports, one per map
     */
    public List<ValidationReport> validateAll() {
        LOG.info("Starting validation for all configured maps");
        List<ValidationReport> reports = new ArrayList<>();

        for (ProxyConfig.MapConfig mapCfg : config.getMigration().getMaps()) {
            try {
                reports.add(validateMap(mapCfg.getName()));
            } catch (Exception e) {
                LOG.error("Validation failed for map: {}", mapCfg.getName(), e);
            }
        }

        this.latestReports = List.copyOf(reports);
        return reports;
    }

    /**
     * Return the most recently computed validation reports.
     */
    public List<ValidationReport> getLatestReports() {
        return latestReports;
    }

    /**
     * Check whether all latest reports are passing.
     */
    public boolean isAllPassing() {
        List<ValidationReport> reports = latestReports;
        if (reports.isEmpty()) {
            return false;
        }
        return reports.stream().allMatch(ValidationReport::isPassing);
    }

    /**
     * Hex-encode the first 8 bytes (or fewer) of a key for debug logging.
     */
    private static String hexPrefix(byte[] key) {
        if (key == null) return "null";
        int len = Math.min(key.length, 8);
        byte[] prefix = new byte[len];
        System.arraycopy(key, 0, prefix, 0, len);
        return HEX.formatHex(prefix);
    }
}
