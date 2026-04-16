package com.hup.cluster.legacy;

import com.hup.cluster.ClusterOperations;
import com.hup.cluster.MapScanResult;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientNetworkConfig;
import com.hazelcast.config.GroupConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.IMap;
import com.hazelcast.nio.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;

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
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * {@link ClusterOperations} implementation for the legacy Hazelcast 3.11 cluster.
 *
 * <p>All keys and values are raw {@code byte[]} blobs that correspond to Hazelcast
 * {@link Data} instances (partition-hash + type-id + payload). This class wraps them
 * in {@link HeapData} for IMap interaction and unwraps with {@link HeapData#toByteArray()}.
 *
 * <p><b>Note:</b> This module is built with the Gradle shadow plugin. The source uses
 * standard {@code com.hazelcast.*} imports which are relocated to
 * {@code com.hup.shaded.hz3.*} at build time.
 */
public class LegacyClusterClientImpl implements ClusterOperations {

    private static final Logger LOG = LoggerFactory.getLogger(LegacyClusterClientImpl.class);

    private final List<String> addresses;
    private final String groupName;
    private final String groupPassword;
    private final boolean smartRouting;
    private final int connectionTimeoutMs;

    private volatile HazelcastInstance client;

    /**
     * Create a new legacy cluster client.
     *
     * @param addresses          seed member addresses (host:port)
     * @param groupName          cluster group name
     * @param groupPassword      cluster group password
     * @param smartRouting       whether to use smart routing (direct partition connections)
     * @param connectionTimeoutMs connection timeout in milliseconds
     */
    public LegacyClusterClientImpl(List<String> addresses,
                                   String groupName,
                                   String groupPassword,
                                   boolean smartRouting,
                                   int connectionTimeoutMs) {
        this.addresses = Objects.requireNonNull(addresses, "addresses");
        this.groupName = Objects.requireNonNull(groupName, "groupName");
        this.groupPassword = Objects.requireNonNull(groupPassword, "groupPassword");
        this.smartRouting = smartRouting;
        this.connectionTimeoutMs = connectionTimeoutMs;
    }

    // ── Lifecycle ────────────────────────────────────────────────────

    @Override
    public void connect() {
        LOG.info("Connecting to legacy 3.11 cluster: addresses={}, group={}", addresses, groupName);
        ClientConfig config = new ClientConfig();
        config.setGroupConfig(new GroupConfig(groupName, groupPassword));

        ClientNetworkConfig networkConfig = config.getNetworkConfig();
        addresses.forEach(networkConfig::addAddress);
        networkConfig.setSmartRouting(smartRouting);
        networkConfig.setConnectionTimeout(connectionTimeoutMs);

        this.client = HazelcastClient.newHazelcastClient(config);
        LOG.info("Connected to legacy 3.11 cluster");
    }

    @Override
    public void shutdown() {
        HazelcastInstance c = this.client;
        if (c != null) {
            LOG.info("Shutting down legacy cluster client");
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
            throw new IllegalStateException("Legacy cluster client is not connected");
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
        Set<Data> dataKeys = keys.stream().map(LegacyClusterClientImpl::toData).collect(Collectors.toSet());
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

    // Async variants: use default implementations from ClusterOperations interface.
    // Hazelcast 3.11's ICompletableFuture does not support toCompletableFuture(),
    // so we rely on the interface defaults (CompletableFuture.supplyAsync wrappers).

    // ── Migration support ────────────────────────────────────────────

    @Override
    public MapScanResult mapScan(String mapName, int partitionId, int tableIndex, int batchSize) {
        // Hazelcast 3.11 client does not have IMap.iterator(fetchSize, partitionId).
        // Use entrySet() with cursor-based pagination. The partitionId parameter is
        // used for progress tracking by the migration engine; the actual iteration
        // covers the full map (only partition 0 is scanned, others return empty).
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
