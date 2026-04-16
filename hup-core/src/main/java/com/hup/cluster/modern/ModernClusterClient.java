package com.hup.cluster.modern;

import com.hup.cluster.ClusterOperations;
import com.hup.cluster.MapScanResult;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientNetworkConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.map.IMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * {@link ClusterOperations} implementation for the modern Hazelcast 5.x cluster.
 *
 * <p>All keys and values are raw {@code byte[]} blobs corresponding to Hazelcast
 * {@link Data} instances. This class wraps them in {@link HeapData} for IMap interaction
 * and unwraps with {@link HeapData#toByteArray()}.
 *
 * <p>This module uses the unshaded Hazelcast 5.5.0 client library.</p>
 */
public class ModernClusterClient implements ClusterOperations {

    private static final Logger LOG = LoggerFactory.getLogger(ModernClusterClient.class);

    private final String clusterName;
    private final List<String> addresses;
    private final int connectionTimeoutMs;

    private volatile HazelcastInstance client;

    /**
     * Create a new modern cluster client.
     *
     * @param clusterName       the 5.x cluster name
     * @param addresses         seed member addresses (host:port)
     * @param connectionTimeoutMs connection timeout in milliseconds
     */
    public ModernClusterClient(String clusterName,
                               List<String> addresses,
                               int connectionTimeoutMs) {
        this.clusterName = Objects.requireNonNull(clusterName, "clusterName");
        this.addresses = Objects.requireNonNull(addresses, "addresses");
        this.connectionTimeoutMs = connectionTimeoutMs;
    }

    // ── Lifecycle ────────────────────────────────────────────────────

    @Override
    public void connect() {
        LOG.info("Connecting to modern 5.x cluster: clusterName={}, addresses={}", clusterName, addresses);
        ClientConfig config = new ClientConfig();
        config.setClusterName(clusterName);

        ClientNetworkConfig networkConfig = config.getNetworkConfig();
        addresses.forEach(networkConfig::addAddress);
        networkConfig.setConnectionTimeout(connectionTimeoutMs);

        this.client = HazelcastClient.newHazelcastClient(config);
        LOG.info("Connected to modern 5.x cluster");
    }

    @Override
    public void shutdown() {
        HazelcastInstance c = this.client;
        if (c != null) {
            LOG.info("Shutting down modern cluster client");
            c.shutdown();
            this.client = null;
        }
    }

    @Override
    public boolean isConnected() {
        HazelcastInstance c = this.client;
        return c != null && c.getLifecycleService().isRunning();
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private HazelcastInstance requireClient() {
        HazelcastInstance c = this.client;
        if (c == null) {
            throw new IllegalStateException("Modern cluster client is not connected");
        }
        return c;
    }

    private IMap<Data, Data> getMap(String mapName) {
        return requireClient().getMap(mapName);
    }

    private static Data toData(byte[] bytes) {
        return bytes == null ? null : new HeapData(bytes);
    }

    private static byte[] fromData(Data data) {
        return data == null ? null : data.toByteArray();
    }

    // ── Map CRUD ─────────────────────────────────────────────────────

    @Override
    public byte[] mapGet(String mapName, byte[] keyData) {
        return fromData(getMap(mapName).get(toData(keyData)));
    }

    @Override
    public byte[] mapPut(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        if (ttlMs > 0) {
            return fromData(getMap(mapName).put(toData(keyData), toData(valueData), ttlMs, TimeUnit.MILLISECONDS));
        }
        return fromData(getMap(mapName).put(toData(keyData), toData(valueData)));
    }

    @Override
    public byte[] mapRemove(String mapName, byte[] keyData) {
        return fromData(getMap(mapName).remove(toData(keyData)));
    }

    @Override
    public boolean mapContainsKey(String mapName, byte[] keyData) {
        return getMap(mapName).containsKey(toData(keyData));
    }

    @Override
    public int mapSize(String mapName) {
        return getMap(mapName).size();
    }

    @Override
    public boolean mapIsEmpty(String mapName) {
        return getMap(mapName).isEmpty();
    }

    @Override
    public void mapSet(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        if (ttlMs > 0) {
            getMap(mapName).set(toData(keyData), toData(valueData), ttlMs, TimeUnit.MILLISECONDS);
        } else {
            getMap(mapName).set(toData(keyData), toData(valueData));
        }
    }

    @Override
    public byte[] mapPutIfAbsent(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        if (ttlMs > 0) {
            return fromData(getMap(mapName).putIfAbsent(toData(keyData), toData(valueData), ttlMs, TimeUnit.MILLISECONDS));
        }
        return fromData(getMap(mapName).putIfAbsent(toData(keyData), toData(valueData)));
    }

    @Override
    public byte[] mapReplace(String mapName, byte[] keyData, byte[] valueData) {
        return fromData(getMap(mapName).replace(toData(keyData), toData(valueData)));
    }

    @Override
    public boolean mapReplaceIfSame(String mapName, byte[] keyData, byte[] oldValueData, byte[] newValueData) {
        return getMap(mapName).replace(toData(keyData), toData(oldValueData), toData(newValueData));
    }

    @Override
    public void mapDelete(String mapName, byte[] keyData) {
        getMap(mapName).delete(toData(keyData));
    }

    @Override
    public boolean mapRemoveIfSame(String mapName, byte[] keyData, byte[] valueData) {
        return getMap(mapName).remove(toData(keyData), toData(valueData));
    }

    @Override
    public void mapClear(String mapName) {
        getMap(mapName).clear();
    }

    @Override
    public Map<byte[], byte[]> mapGetAll(String mapName, Set<byte[]> keys) {
        Set<Data> dataKeys = keys.stream().map(ModernClusterClient::toData).collect(Collectors.toSet());
        Map<Data, Data> result = getMap(mapName).getAll(dataKeys);
        Map<byte[], byte[]> converted = new HashMap<>(result.size());
        result.forEach((k, v) -> converted.put(fromData(k), fromData(v)));
        return converted;
    }

    @Override
    public void mapPutAll(String mapName, Map<byte[], byte[]> entries) {
        Map<Data, Data> dataEntries = new HashMap<>(entries.size());
        entries.forEach((k, v) -> dataEntries.put(toData(k), toData(v)));
        getMap(mapName).putAll(dataEntries);
    }

    @Override
    public Set<byte[]> mapKeySet(String mapName) {
        Set<Data> dataKeys = getMap(mapName).keySet();
        Set<byte[]> result = new HashSet<>(dataKeys.size());
        dataKeys.forEach(k -> result.add(fromData(k)));
        return result;
    }

    @Override
    public Collection<byte[]> mapValues(String mapName) {
        Collection<Data> dataValues = getMap(mapName).values();
        List<byte[]> result = new ArrayList<>(dataValues.size());
        dataValues.forEach(v -> result.add(fromData(v)));
        return result;
    }

    @Override
    public Set<Map.Entry<byte[], byte[]>> mapEntrySet(String mapName) {
        Set<Map.Entry<Data, Data>> dataEntries = getMap(mapName).entrySet();
        Set<Map.Entry<byte[], byte[]>> result = new HashSet<>(dataEntries.size());
        dataEntries.forEach(e -> result.add(new AbstractMap.SimpleImmutableEntry<>(
                fromData(e.getKey()), fromData(e.getValue()))));
        return result;
    }

    // ── Async variants ───────────────────────────────────────────────

    @Override
    public CompletableFuture<byte[]> mapPutAsync(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        CompletionStage<Data> stage;
        if (ttlMs > 0) {
            stage = getMap(mapName).putAsync(toData(keyData), toData(valueData), ttlMs, TimeUnit.MILLISECONDS);
        } else {
            stage = getMap(mapName).putAsync(toData(keyData), toData(valueData));
        }
        return stage.toCompletableFuture().thenApply(ModernClusterClient::fromData);
    }

    @Override
    public CompletableFuture<Void> mapSetAsync(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        CompletionStage<Void> stage;
        if (ttlMs > 0) {
            stage = getMap(mapName).setAsync(toData(keyData), toData(valueData), ttlMs, TimeUnit.MILLISECONDS);
        } else {
            stage = getMap(mapName).setAsync(toData(keyData), toData(valueData));
        }
        return stage.toCompletableFuture();
    }

    @Override
    public CompletableFuture<byte[]> mapRemoveAsync(String mapName, byte[] keyData) {
        return getMap(mapName).removeAsync(toData(keyData))
                .toCompletableFuture()
                .thenApply(ModernClusterClient::fromData);
    }

    @Override
    public CompletableFuture<Void> mapDeleteAsync(String mapName, byte[] keyData) {
        return getMap(mapName).deleteAsync(toData(keyData))
                .toCompletableFuture()
                .thenApply(ignored -> null);
    }

    // ── Migration support ────────────────────────────────────────────

    @Override
    public MapScanResult mapScan(String mapName, int partitionId, int tableIndex, int batchSize) {
        // Use entrySet() with cursor-based pagination.
        // Only partition 0 is scanned (covers the full map); others return empty.
        if (partitionId > 0) {
            return MapScanResult.empty();
        }

        IMap<Data, Data> map = getMap(mapName);
        Iterator<Map.Entry<Data, Data>> iter = map.entrySet().iterator();

        // Skip to cursor position
        for (int i = 0; i < tableIndex && iter.hasNext(); i++) {
            iter.next();
        }

        List<Map.Entry<byte[], byte[]>> entries = new ArrayList<>(batchSize);
        while (entries.size() < batchSize && iter.hasNext()) {
            Map.Entry<Data, Data> entry = iter.next();
            entries.add(new AbstractMap.SimpleImmutableEntry<>(
                    fromData(entry.getKey()), fromData(entry.getValue())));
        }

        return new MapScanResult(tableIndex + entries.size(), entries, iter.hasNext());
    }

    // ── Metadata ─────────────────────────────────────────────────────

    @Override
    public int getPartitionCount() {
        return requireClient().getPartitionService().getPartitions().size();
    }

    @Override
    public int getPartitionId(byte[] keyData) {
        return requireClient().getPartitionService()
                .getPartition(new HeapData(keyData))
                .getPartitionId();
    }
}
