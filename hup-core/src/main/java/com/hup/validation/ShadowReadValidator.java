package com.hup.validation;

import com.hup.cluster.ClusterOperations;
import com.hup.metrics.ProxyMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Performs shadow validation during the READ_FLIP phase.
 *
 * <p>For a configurable percentage of reads, this validator also reads from the
 * non-authoritative cluster and compares the result. Mismatches are logged and
 * recorded in metrics. The shadow read is performed asynchronously to avoid
 * adding latency to the critical path.</p>
 */
public class ShadowReadValidator {

    private static final Logger LOG = LoggerFactory.getLogger(ShadowReadValidator.class);
    private static final HexFormat HEX = HexFormat.of();

    private final ClusterOperations legacy;
    private final ClusterOperations modern;
    private final ProxyMetrics metrics;
    private final double sampleRate;

    /**
     * Create a new shadow read validator.
     *
     * @param legacy     legacy cluster operations
     * @param modern     modern cluster operations
     * @param metrics    proxy metrics for recording validation results
     * @param sampleRate fraction of reads to shadow-validate (0.0 to 1.0)
     */
    public ShadowReadValidator(ClusterOperations legacy,
                               ClusterOperations modern,
                               ProxyMetrics metrics,
                               double sampleRate) {
        this.legacy = legacy;
        this.modern = modern;
        this.metrics = metrics;
        this.sampleRate = sampleRate;
    }

    /**
     * Determine whether this read should be shadow-validated.
     * Returns true approximately {@code sampleRate} fraction of the time.
     */
    public boolean shouldShadow() {
        return sampleRate > 0.0 && ThreadLocalRandom.current().nextDouble() < sampleRate;
    }

    /**
     * Asynchronously validate a read by comparing the authoritative result with
     * the value from the other cluster.
     *
     * <p>During READ_FLIP, the authoritative source is modern. The shadow read
     * goes to legacy for comparison. Mismatches are logged at WARN level and
     * recorded in metrics.</p>
     *
     * @param mapName             the map being read
     * @param keyData             the key being read (raw bytes)
     * @param authoritativeResult the value returned by the authoritative cluster
     * @return a future that completes when the shadow read and comparison are done
     */
    public CompletableFuture<Void> validateShadow(String mapName,
                                                   byte[] keyData,
                                                   byte[] authoritativeResult) {
        return CompletableFuture.runAsync(() -> {
            try {
                // During READ_FLIP, authoritative is modern; shadow-read from legacy
                byte[] shadowResult = legacy.mapGet(mapName, keyData);

                boolean match = Arrays.equals(authoritativeResult, shadowResult);
                metrics.recordValidationSample(mapName, match);

                if (!match) {
                    String keyHex = hexPrefix(keyData);
                    LOG.warn("Shadow read mismatch for map={} key={}: authoritative={} bytes, shadow={} bytes",
                            mapName, keyHex,
                            authoritativeResult == null ? "null" : authoritativeResult.length,
                            shadowResult == null ? "null" : shadowResult.length);
                }
            } catch (Exception e) {
                LOG.debug("Shadow read failed for map={}: {}", mapName, e.getMessage());
            }
        });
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
