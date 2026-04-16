package com.hup.cluster;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Cluster-neutral interface for Hazelcast operations.
 * All keys and values are raw serialized Data blobs (partition-hash + type-id + payload).
 * The proxy never deserializes application data — blobs pass through opaquely.
 */
public interface ClusterOperations {

    // ── Map CRUD ──────────────────────────────────────────────────────

    byte[] mapGet(String mapName, byte[] keyData);

    byte[] mapPut(String mapName, byte[] keyData, byte[] valueData, long ttlMs);

    byte[] mapRemove(String mapName, byte[] keyData);

    boolean mapContainsKey(String mapName, byte[] keyData);

    int mapSize(String mapName);

    boolean mapIsEmpty(String mapName);

    void mapSet(String mapName, byte[] keyData, byte[] valueData, long ttlMs);

    byte[] mapPutIfAbsent(String mapName, byte[] keyData, byte[] valueData, long ttlMs);

    byte[] mapReplace(String mapName, byte[] keyData, byte[] valueData);

    boolean mapReplaceIfSame(String mapName, byte[] keyData, byte[] oldValueData, byte[] newValueData);

    void mapDelete(String mapName, byte[] keyData);

    boolean mapRemoveIfSame(String mapName, byte[] keyData, byte[] valueData);

    void mapClear(String mapName);

    Map<byte[], byte[]> mapGetAll(String mapName, Set<byte[]> keys);

    void mapPutAll(String mapName, Map<byte[], byte[]> entries);

    Set<byte[]> mapKeySet(String mapName);

    Collection<byte[]> mapValues(String mapName);

    Set<Map.Entry<byte[], byte[]>> mapEntrySet(String mapName);

    // ── Async variants (used by dual-write executor) ─────────────────

    default CompletableFuture<byte[]> mapPutAsync(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        return CompletableFuture.supplyAsync(() -> mapPut(mapName, keyData, valueData, ttlMs));
    }

    default CompletableFuture<Void> mapSetAsync(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        return CompletableFuture.runAsync(() -> mapSet(mapName, keyData, valueData, ttlMs));
    }

    default CompletableFuture<byte[]> mapRemoveAsync(String mapName, byte[] keyData) {
        return CompletableFuture.supplyAsync(() -> mapRemove(mapName, keyData));
    }

    default CompletableFuture<Void> mapDeleteAsync(String mapName, byte[] keyData) {
        return CompletableFuture.runAsync(() -> mapDelete(mapName, keyData));
    }

    // ── Migration support ────────────────────────────────────────────

    /**
     * Scan a partition of a map, returning a batch of entries.
     * Used by the migration engine for bulk data transfer.
     *
     * @param partitionId  target partition
     * @param tableIndex   cursor from previous call (0 to start)
     * @param batchSize    max entries per batch
     */
    MapScanResult mapScan(String mapName, int partitionId, int tableIndex, int batchSize);

    // ── Metadata ─────────────────────────────────────────────────────

    int getPartitionCount();

    int getPartitionId(byte[] keyData);

    // ── Lifecycle ────────────────────────────────────────────────────

    void connect();

    void shutdown();

    boolean isConnected();
}
