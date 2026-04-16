package com.hup.migration;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks migration progress per map per partition. Persisted to a JSON file
 * so that migration can resume after a crash or restart.
 *
 * <p>Internal structure: for each (mapName, partitionId) pair, we track
 * whether the partition has been fully migrated and the current scan cursor.</p>
 */
public class MigrationCheckpoint {

    private static final Logger LOG = LoggerFactory.getLogger(MigrationCheckpoint.class);

    private final Path persistencePath;
    private final ObjectMapper objectMapper;

    /**
     * Key: mapName, Value: map of partitionId to partition state.
     */
    private final ConcurrentHashMap<String, ConcurrentHashMap<Integer, PartitionState>> state =
            new ConcurrentHashMap<>();

    /**
     * Create a new checkpoint tracker.
     *
     * @param persistencePath path to the checkpoint JSON file
     */
    public MigrationCheckpoint(String persistencePath) {
        this.persistencePath = Path.of(persistencePath);
        this.objectMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    }

    /**
     * Mark a partition as fully migrated and persist.
     */
    public void markPartitionComplete(String mapName, int partitionId) {
        getOrCreatePartition(mapName, partitionId).complete = true;
        save();
        LOG.debug("Partition marked complete: map={}, partition={}", mapName, partitionId);
    }

    /**
     * Check whether a partition has been fully migrated.
     */
    public boolean isPartitionComplete(String mapName, int partitionId) {
        ConcurrentHashMap<Integer, PartitionState> mapState = state.get(mapName);
        if (mapState == null) {
            return false;
        }
        PartitionState ps = mapState.get(partitionId);
        return ps != null && ps.complete;
    }

    /**
     * Get the current scan cursor for a partition.
     *
     * @return the table index cursor, or 0 if not started
     */
    public int getCursor(String mapName, int partitionId) {
        ConcurrentHashMap<Integer, PartitionState> mapState = state.get(mapName);
        if (mapState == null) {
            return 0;
        }
        PartitionState ps = mapState.get(partitionId);
        return ps != null ? ps.cursor : 0;
    }

    /**
     * Update the scan cursor for a partition.
     */
    public void setCursor(String mapName, int partitionId, int cursor) {
        getOrCreatePartition(mapName, partitionId).cursor = cursor;
    }

    /**
     * Count how many partitions have been completed for a given map.
     */
    public int getCompletedPartitionCount(String mapName) {
        ConcurrentHashMap<Integer, PartitionState> mapState = state.get(mapName);
        if (mapState == null) {
            return 0;
        }
        return (int) mapState.values().stream().filter(ps -> ps.complete).count();
    }

    /**
     * Persist the current state to disk as JSON.
     */
    public void save() {
        try {
            Path parent = persistencePath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            objectMapper.writeValue(persistencePath.toFile(), new CheckpointData(state));
            LOG.trace("Checkpoint saved to {}", persistencePath);
        } catch (IOException e) {
            LOG.error("Failed to save migration checkpoint to {}", persistencePath, e);
        }
    }

    /**
     * Load state from disk. If the file does not exist, state remains empty.
     */
    public void load() {
        if (!Files.exists(persistencePath)) {
            LOG.info("No checkpoint file found at {}, starting fresh", persistencePath);
            return;
        }
        try {
            CheckpointData data = objectMapper.readValue(persistencePath.toFile(), CheckpointData.class);
            if (data.maps != null) {
                state.clear();
                data.maps.forEach((mapName, partitions) -> {
                    ConcurrentHashMap<Integer, PartitionState> mapState = new ConcurrentHashMap<>();
                    partitions.forEach((partitionId, ps) -> mapState.put(partitionId, ps));
                    state.put(mapName, mapState);
                });
            }
            LOG.info("Checkpoint loaded from {} ({} maps)", persistencePath, state.size());
        } catch (IOException e) {
            LOG.error("Failed to load migration checkpoint from {}", persistencePath, e);
        }
    }

    /**
     * Get the set of map names tracked in this checkpoint.
     */
    public Set<String> getTrackedMaps() {
        return state.keySet();
    }

    private PartitionState getOrCreatePartition(String mapName, int partitionId) {
        return state.computeIfAbsent(mapName, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(partitionId, k -> new PartitionState());
    }

    // ── Serialization structures ────────────────────────────────────

    @JsonIgnoreProperties(ignoreUnknown = true)
    static class CheckpointData {
        @JsonProperty("maps")
        Map<String, Map<Integer, PartitionState>> maps;

        CheckpointData() {}

        CheckpointData(Map<String, ConcurrentHashMap<Integer, PartitionState>> state) {
            this.maps = new ConcurrentHashMap<>();
            state.forEach((k, v) -> this.maps.put(k, new ConcurrentHashMap<>(v)));
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    static class PartitionState {
        @JsonProperty("cursor")
        volatile int cursor;

        @JsonProperty("complete")
        volatile boolean complete;

        PartitionState() {}
    }
}
