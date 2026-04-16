package com.hup.cluster.modern;

import com.hup.cluster.ClusterOperations;
import com.hup.cluster.MapScanResult;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientNetworkConfig;
import com.hazelcast.client.impl.clientside.HazelcastClientInstanceImpl;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.codec.*;
import com.hazelcast.client.impl.spi.impl.ClientInvocation;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.*;

/**
 * {@link ClusterOperations} implementation for the modern Hazelcast 5.x cluster.
 *
 * <p>Uses Hazelcast's internal {@link ClientInvocation} and codec APIs to send/receive
 * raw {@link Data} blobs <b>without deserialization</b>.</p>
 */
public class ModernClusterClient implements ClusterOperations {

    private static final Logger LOG = LoggerFactory.getLogger(ModernClusterClient.class);

    private final String clusterName;
    private final List<String> addresses;
    private final int connectionTimeoutMs;

    private volatile HazelcastInstance client;
    private volatile HazelcastClientInstanceImpl clientImpl;

    public ModernClusterClient(String clusterName, List<String> addresses, int connectionTimeoutMs) {
        this.clusterName = Objects.requireNonNull(clusterName);
        this.addresses = Objects.requireNonNull(addresses);
        this.connectionTimeoutMs = connectionTimeoutMs;
    }

    @Override
    public void connect() {
        LOG.info("Connecting to modern 5.x cluster: clusterName={}, addresses={}", clusterName, addresses);
        ClientConfig config = new ClientConfig();
        config.setClusterName(clusterName);
        ClientNetworkConfig net = config.getNetworkConfig();
        addresses.forEach(net::addAddress);
        net.setConnectionTimeout(connectionTimeoutMs);
        this.client = HazelcastClient.newHazelcastClient(config);
        this.clientImpl = extractImpl(this.client);
        LOG.info("Connected to modern 5.x cluster");
    }

    @Override
    public void shutdown() {
        HazelcastInstance c = this.client;
        if (c != null) { c.shutdown(); this.client = null; this.clientImpl = null; }
    }

    @Override
    public boolean isConnected() {
        HazelcastInstance c = this.client;
        return c != null && c.getLifecycleService().isRunning();
    }

    // ── Internal invocation plumbing ─────────────────────────────────

    private static HazelcastClientInstanceImpl extractImpl(HazelcastInstance instance) {
        try {
            Field f = instance.getClass().getDeclaredField("client");
            f.setAccessible(true);
            return (HazelcastClientInstanceImpl) f.get(instance);
        } catch (Exception e) {
            throw new RuntimeException("Cannot access HazelcastClientInstanceImpl", e);
        }
    }

    private int partitionId(Data key) {
        return clientImpl.getClientPartitionService().getPartitionId(key);
    }

    private ClientMessage invokeOnPartition(ClientMessage req, int partitionId) {
        try {
            return new ClientInvocation(clientImpl, req, "map", partitionId).invoke().get();
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    private ClientMessage invokeOnRandom(ClientMessage req) {
        try {
            return new ClientInvocation(clientImpl, req, null).invoke().get();
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    private static Data toData(byte[] b) { return b == null ? null : new HeapData(b); }
    private static byte[] fromData(Data d) { return d == null ? null : d.toByteArray(); }
    private static long tid() { return Thread.currentThread().getId(); }

    // ── Map CRUD (raw codec, no deserialization) ─────────────────────

    @Override
    public byte[] mapGet(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapGetCodec.encodeRequest(mapName, key, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapGetCodec.decodeResponse(resp));
    }

    @Override
    public byte[] mapPut(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapPutCodec.encodeRequest(mapName, key, val, tid(), ttlMs);
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapPutCodec.decodeResponse(resp));
    }

    @Override
    public byte[] mapRemove(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapRemoveCodec.encodeRequest(mapName, key, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapRemoveCodec.decodeResponse(resp));
    }

    @Override
    public boolean mapContainsKey(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapContainsKeyCodec.encodeRequest(mapName, key, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return MapContainsKeyCodec.decodeResponse(resp);
    }

    @Override
    public int mapSize(String mapName) {
        ClientMessage req = MapSizeCodec.encodeRequest(mapName);
        return MapSizeCodec.decodeResponse(invokeOnRandom(req));
    }

    @Override
    public boolean mapIsEmpty(String mapName) {
        ClientMessage req = MapIsEmptyCodec.encodeRequest(mapName);
        return MapIsEmptyCodec.decodeResponse(invokeOnRandom(req));
    }

    @Override
    public void mapSet(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapSetCodec.encodeRequest(mapName, key, val, tid(), ttlMs);
        invokeOnPartition(req, partitionId(key));
    }

    @Override
    public byte[] mapPutIfAbsent(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapPutIfAbsentCodec.encodeRequest(mapName, key, val, tid(), ttlMs);
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapPutIfAbsentCodec.decodeResponse(resp));
    }

    @Override
    public byte[] mapReplace(String mapName, byte[] keyData, byte[] valueData) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapReplaceCodec.encodeRequest(mapName, key, val, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapReplaceCodec.decodeResponse(resp));
    }

    @Override
    public boolean mapReplaceIfSame(String mapName, byte[] keyData, byte[] oldVal, byte[] newVal) {
        Data key = toData(keyData);
        ClientMessage req = MapReplaceIfSameCodec.encodeRequest(mapName, key, toData(oldVal), toData(newVal), tid());
        return MapReplaceIfSameCodec.decodeResponse(invokeOnPartition(req, partitionId(key)));
    }

    @Override
    public void mapDelete(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapDeleteCodec.encodeRequest(mapName, key, tid());
        invokeOnPartition(req, partitionId(key));
    }

    @Override
    public boolean mapRemoveIfSame(String mapName, byte[] keyData, byte[] valueData) {
        Data key = toData(keyData);
        ClientMessage req = MapRemoveIfSameCodec.encodeRequest(mapName, key, toData(valueData), tid());
        return MapRemoveIfSameCodec.decodeResponse(invokeOnPartition(req, partitionId(key)));
    }

    @Override
    public void mapClear(String mapName) {
        ClientMessage req = MapClearCodec.encodeRequest(mapName);
        invokeOnRandom(req);
    }

    @Override
    public Map<byte[], byte[]> mapGetAll(String mapName, Set<byte[]> keys) {
        List<Data> dataKeys = new ArrayList<>(keys.size());
        keys.forEach(k -> dataKeys.add(toData(k)));
        ClientMessage req = MapGetAllCodec.encodeRequest(mapName, dataKeys);
        List<Map.Entry<Data, Data>> entries = MapGetAllCodec.decodeResponse(invokeOnRandom(req));
        Map<byte[], byte[]> result = new HashMap<>();
        for (Map.Entry<Data, Data> e : entries) {
            result.put(fromData(e.getKey()), fromData(e.getValue()));
        }
        return result;
    }

    @Override
    public void mapPutAll(String mapName, Map<byte[], byte[]> entries) {
        List<Map.Entry<Data, Data>> dataEntries = new ArrayList<>(entries.size());
        entries.forEach((k, v) -> dataEntries.add(new AbstractMap.SimpleEntry<>(toData(k), toData(v))));
        ClientMessage req = MapPutAllCodec.encodeRequest(mapName, dataEntries, false);
        invokeOnRandom(req);
    }

    @Override
    public Set<byte[]> mapKeySet(String mapName) {
        ClientMessage req = MapKeySetCodec.encodeRequest(mapName);
        Set<byte[]> result = new HashSet<>();
        MapKeySetCodec.decodeResponse(invokeOnRandom(req))
                .forEach(d -> result.add(fromData(d)));
        return result;
    }

    @Override
    public Collection<byte[]> mapValues(String mapName) {
        ClientMessage req = MapValuesCodec.encodeRequest(mapName);
        List<byte[]> result = new ArrayList<>();
        MapValuesCodec.decodeResponse(invokeOnRandom(req))
                .forEach(d -> result.add(fromData(d)));
        return result;
    }

    @Override
    public Set<Map.Entry<byte[], byte[]>> mapEntrySet(String mapName) {
        ClientMessage req = MapEntrySetCodec.encodeRequest(mapName);
        Set<Map.Entry<byte[], byte[]>> result = new HashSet<>();
        MapEntrySetCodec.decodeResponse(invokeOnRandom(req))
                .forEach(e -> result.add(new AbstractMap.SimpleImmutableEntry<>(
                        fromData(e.getKey()), fromData(e.getValue()))));
        return result;
    }

    // ── Migration support ────────────────────────────────────────────

    @Override
    public MapScanResult mapScan(String mapName, int partitionId, int tableIndex, int batchSize) {
        if (partitionId > 0) return MapScanResult.empty();
        Set<byte[]> allKeys = mapKeySet(mapName);
        List<byte[]> keyList = new ArrayList<>(allKeys);
        int end = Math.min(tableIndex + batchSize, keyList.size());
        if (tableIndex >= keyList.size()) return MapScanResult.empty();

        List<Map.Entry<byte[], byte[]>> entries = new ArrayList<>();
        for (int i = tableIndex; i < end; i++) {
            byte[] val = mapGet(mapName, keyList.get(i));
            if (val != null) entries.add(new AbstractMap.SimpleImmutableEntry<>(keyList.get(i), val));
        }
        return new MapScanResult(end, entries, end < keyList.size());
    }

    @Override
    public int getPartitionCount() {
        return clientImpl.getClientPartitionService().getPartitionCount();
    }

    @Override
    public int getPartitionId(byte[] keyData) {
        return clientImpl.getClientPartitionService().getPartitionId(new HeapData(keyData));
    }
}
