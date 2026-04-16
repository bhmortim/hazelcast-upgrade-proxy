package com.hup.validation;

import java.util.List;

/**
 * Result of validating data consistency between legacy and modern clusters for a single map.
 *
 * @param mapName         name of the validated map
 * @param legacyKeyCount  total key count in the legacy cluster
 * @param modernKeyCount  total key count in the modern cluster
 * @param sampleSize      number of keys sampled for value comparison
 * @param mismatches      number of sampled keys where values differ or are missing
 * @param timestampMs     epoch millis when the validation completed
 * @param mismatchKeys    hex-encoded first 8 bytes of each mismatched key (for debugging)
 */
public record ValidationReport(
        String mapName,
        int legacyKeyCount,
        int modernKeyCount,
        int sampleSize,
        int mismatches,
        long timestampMs,
        List<String> mismatchKeys
) {

    /**
     * The validation passes if there are zero mismatches and the key counts are equal.
     */
    public boolean isPassing() {
        return mismatches == 0 && legacyKeyCount == modernKeyCount;
    }
}
