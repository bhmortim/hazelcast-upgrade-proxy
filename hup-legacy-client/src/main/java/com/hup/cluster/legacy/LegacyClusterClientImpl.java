package com.hup.cluster.legacy;

import com.hup.cluster.ClusterOperations;
import com.hup.cluster.MapScanResult;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientNetworkConfig;
import com.hazelcast.client.impl.clientside.HazelcastClientInstanceImpl;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.codec.*;
import com.hazelcast.client.spi.impl.ClientInvocation;
import com.hazelcast.config.GroupConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.nio.serialization.Data;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * {@link ClusterOperations} implementation for the legacy Hazelcast 3.11 cluster.
 *
 * <p>Uses Hazelcast's internal {@link ClientInvocation} and codec APIs to send/receive
 * raw {@link Data} blobs <b>without deserialization</b>. This is critical for a transparent
 * proxy — the proxy never needs application serialization classes on its classpath.
 *
 * <p><b>Note:</b> This module is built with the Gradle Shadow plugin. Standard
 * {@code com.hazelcast.*} imports are relocated to {@code com.hup.shaded.hz3.*} at build time.
 */
public class LegacyClusterClientImpl implements ClusterOperations {

    private static final Logger LOG = LoggerFactory.getLogger(LegacyClusterClientImpl.class);

    private final List<String> addresses;
    private final String groupName;
    private final String groupPassword;
    private final boolean smartRouting;
    private final int connectionTimeoutMs;

    private volatile HazelcastInstance client;
    private volatile HazelcastClientInstanceImpl clientImpl;

    public LegacyClusterClientImpl(List<String> addresses, String groupName, String groupPassword,
                                   boolean smartRouting, int connectionTimeoutMs) {
        this.addresses = Objects.requireNonNull(addresses);
        this.groupName = Objects.requireNonNull(groupName);
        this.groupPassword = Objects.requireNonNull(groupPassword);
        this.smartRouting = smartRouting;
        this.connectionTimeoutMs = connectionTimeoutMs;
    }

    @Override
    public void connect() {
        LOG.info("Connecting to legacy 3.11 cluster: addresses={}, group={}", addresses, groupName);
        ClientConfig config = new ClientConfig();
        config.setGroupConfig(new GroupConfig(groupName, groupPassword));
        ClientNetworkConfig net = config.getNetworkConfig();
        addresses.forEach(net::addAddress);
        net.setSmartRouting(smartRouting);
        net.setConnectionTimeout(connectionTimeoutMs);

        this.client = HazelcastClient.newHazelcastClient(config);
        this.clientImpl = extractImpl(this.client);
        LOG.info("Connected to legacy 3.11 cluster");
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
        return fromData(MapGetCodec.decodeResponse(resp).response);
    }

    @Override
    public byte[] mapPut(String mapName, byte[] keyData, byte[] valueData, long ttlMs) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapPutCodec.encodeRequest(mapName, key, val, tid(), ttlMs);
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapPutCodec.decodeResponse(resp).response);
    }

    @Override
    public byte[] mapRemove(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapRemoveCodec.encodeRequest(mapName, key, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapRemoveCodec.decodeResponse(resp).response);
    }

    @Override
    public boolean mapContainsKey(String mapName, byte[] keyData) {
        Data key = toData(keyData);
        ClientMessage req = MapContainsKeyCodec.encodeRequest(mapName, key, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return MapContainsKeyCodec.decodeResponse(resp).response;
    }

    @Override
    public int mapSize(String mapName) {
        ClientMessage req = MapSizeCodec.encodeRequest(mapName);
        ClientMessage resp = invokeOnRandom(req);
        return MapSizeCodec.decodeResponse(resp).response;
    }

    @Override
    public boolean mapIsEmpty(String mapName) {
        ClientMessage req = MapIsEmptyCodec.encodeRequest(mapName);
        ClientMessage resp = invokeOnRandom(req);
        return MapIsEmptyCodec.decodeResponse(resp).response;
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
        return fromData(MapPutIfAbsentCodec.decodeResponse(resp).response);
    }

    @Override
    public byte[] mapReplace(String mapName, byte[] keyData, byte[] valueData) {
        Data key = toData(keyData); Data val = toData(valueData);
        ClientMessage req = MapReplaceCodec.encodeRequest(mapName, key, val, tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return fromData(MapReplaceCodec.decodeResponse(resp).response);
    }

    @Override
    public boolean mapReplaceIfSame(String mapName, byte[] keyData, byte[] oldVal, byte[] newVal) {
        Data key = toData(keyData);
        ClientMessage req = MapReplaceIfSameCodec.encodeRequest(mapName, key, toData(oldVal), toData(newVal), tid());
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return MapReplaceIfSameCodec.decodeResponse(resp).response;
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
        ClientMessage resp = invokeOnPartition(req, partitionId(key));
        return MapRemoveIfSameCodec.decodeResponse(resp).response;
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
        ClientMessage resp = invokeOnRandom(req);
        MapGetAllCodec.ResponseParameters params = MapGetAllCodec.decodeResponse(resp);
        Map<byte[], byte[]> result = new HashMap<>();
        for (Map.Entry<Data, Data> e : params.response) {
            result.put(fromData(e.getKey()), fromData(e.getValue()));
        }
        return result;
    }

    @Override
    public void mapPutAll(String mapName, Map<byte[], byte[]> entries) {
        // In 3.x, MapPutAllCodec expects Collection<Entry<Data, Data>>
        List<Map.Entry<Data, Data>> dataEntries = new ArrayList<>(entries.size());
        entries.forEach((k, v) -> dataEntries.add(new AbstractMap.SimpleEntry<>(toData(k), toData(v))));
        ClientMessage req = MapPutAllCodec.encodeRequest(mapName, dataEntries);
        invokeOnRandom(req);
    }

    @Override
    public Set<byte[]> mapKeySet(String mapName) {
        ClientMessage req = MapKeySetCodec.encodeRequest(mapName);
        ClientMessage resp = invokeOnRandom(req);
        Set<byte[]> result = new HashSet<>();
        for (Data d : MapKeySetCodec.decodeResponse(resp).response) {
            result.add(fromData(d));
        }
        return result;
    }

    @Override
    public Collection<byte[]> mapValues(String mapName) {
        ClientMessage req = MapValuesCodec.encodeRequest(mapName);
        ClientMessage resp = invokeOnRandom(req);
        List<byte[]> result = new ArrayList<>();
        for (Data d : MapValuesCodec.decodeResponse(resp).response) {
            result.add(fromData(d));
        }
        return result;
    }

    @Override
    public Set<Map.Entry<byte[], byte[]>> mapEntrySet(String mapName) {
        ClientMessage req = MapEntrySetCodec.encodeRequest(mapName);
        ClientMessage resp = invokeOnRandom(req);
        Set<Map.Entry<byte[], byte[]>> result = new HashSet<>();
        for (Map.Entry<Data, Data> e : MapEntrySetCodec.decodeResponse(resp).response) {
            result.add(new AbstractMap.SimpleImmutableEntry<>(fromData(e.getKey()), fromData(e.getValue())));
        }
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
