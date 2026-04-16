package com.hup.cluster;

import java.util.List;
import java.util.Map;

/**
 * Result of a partition scan, used by the migration engine.
 *
 * @param nextTableIndex cursor for the next scan call (pass back to mapScan)
 * @param entries        key-value pairs retrieved in this batch
 * @param hasMore        true if more entries remain in this partition
 */
public record MapScanResult(
        int nextTableIndex,
        List<Map.Entry<byte[], byte[]>> entries,
        boolean hasMore
) {
    public static MapScanResult empty() {
        return new MapScanResult(0, List.of(), false);
    }
}
