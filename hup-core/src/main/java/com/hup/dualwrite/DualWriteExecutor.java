package com.hup.dualwrite;

import com.hup.cluster.ClusterOperations;
import com.hup.metrics.ProxyMetrics;
import com.hup.protocol.v1.MessageTypes;
import com.hup.routing.RoutingDecision;
import com.hup.routing.RoutingDecision.AuthoritativeSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

/**
 * Executes operations on two clusters concurrently during dual-write migration phases.
 * <p>
 * The primary cluster is executed synchronously (its result is the authoritative response
 * returned to the client). The secondary cluster is written to asynchronously. If the
 * secondary write fails, a {@link RetryEntry} is created and enqueued on the
 * {@link RetryQueue} for background retry with exponential backoff.
 */
public class DualWriteExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(DualWriteExecutor.class);

    private final ClusterOperations legacyClient;
    private final ClusterOperations modernClient;
    private final RetryQueue retryQueue;
    private final ProxyMetrics metrics;

    public DualWriteExecutor(ClusterOperations legacyClient, ClusterOperations modernClient,
                             RetryQueue retryQueue, ProxyMetrics metrics) {
        this.legacyClient = legacyClient;
        this.modernClient = modernClient;
        this.retryQueue = retryQueue;
        this.metrics = metrics;
    }

    /**
     * Execute a map operation that returns a Data blob (e.g. get, put, remove, replace, putIfAbsent).
     * <p>
     * The primary cluster is called synchronously. If the routing decision targets BOTH clusters,
     * the secondary is called asynchronously with failure enqueued for retry.
     *
     * @param decision   routing decision (determines primary vs secondary)
     * @param mapName    the target map name
     * @param messageType Protocol 1.0 message type constant
     * @param keyData    serialized key (may be null for bulk ops)
     * @param valueData  serialized value (may be null for reads/deletes)
     * @param extraData  extra value for CAS operations (old value for replaceIfSame)
     * @param ttl        TTL in milliseconds (0 = infinite)
     * @return the authoritative response Data blob, or null
     */
    public byte[] executeMapOperation(RoutingDecision decision, String mapName, int messageType,
                                      byte[] keyData, byte[] valueData, byte[] extraData, long ttl) {
        ClusterOperations primary = pickPrimary(decision);
        ClusterOperations secondary = pickSecondary(decision);

        // Execute on primary synchronously
        byte[] result = executeDataOperation(primary, mapName, messageType, keyData, valueData, extraData, ttl);

        // Execute on secondary asynchronously if dual-write
        if (decision.target() == RoutingDecision.Target.BOTH && secondary != null) {
            fireSecondaryAsync(secondary, secondaryClusterName(decision),
                    mapName, messageType, keyData, valueData, extraData, ttl);
        }

        return result;
    }

    /**
     * Execute a map operation that returns a boolean (e.g. containsKey, replaceIfSame, removeIfSame).
     */
    public boolean executeBooleanOperation(RoutingDecision decision, String mapName, int messageType,
                                           byte[] keyData, byte[] valueData, byte[] extraData, long ttl) {
        ClusterOperations primary = pickPrimary(decision);
        ClusterOperations secondary = pickSecondary(decision);

        boolean result = executeBooleanOp(primary, mapName, messageType, keyData, valueData, extraData);

        if (decision.target() == RoutingDecision.Target.BOTH && secondary != null) {
            fireSecondaryAsync(secondary, secondaryClusterName(decision),
                    mapName, messageType, keyData, valueData, extraData, ttl);
        }

        return result;
    }

    /**
     * Execute a map operation that returns void (e.g. set, delete, clear, putAll).
     */
    public void executeVoidOperation(RoutingDecision decision, String mapName, int messageType,
                                     byte[] keyData, byte[] valueData, byte[] extraData, long ttl) {
        ClusterOperations primary = pickPrimary(decision);
        ClusterOperations secondary = pickSecondary(decision);

        executeVoidOp(primary, mapName, messageType, keyData, valueData, ttl);

        if (decision.target() == RoutingDecision.Target.BOTH && secondary != null) {
            fireSecondaryAsync(secondary, secondaryClusterName(decision),
                    mapName, messageType, keyData, valueData, extraData, ttl);
        }
    }

    // ── Primary/secondary selection ─────────────────────────────────

    private ClusterOperations pickPrimary(RoutingDecision decision) {
        return switch (decision.authority()) {
            case LEGACY -> legacyClient;
            case MODERN -> modernClient;
            case PROXY -> legacyClient; // should not happen for data ops
        };
    }

    private ClusterOperations pickSecondary(RoutingDecision decision) {
        return switch (decision.authority()) {
            case LEGACY -> modernClient;
            case MODERN -> legacyClient;
            case PROXY -> null;
        };
    }

    private static String secondaryClusterName(RoutingDecision decision) {
        return switch (decision.authority()) {
            case LEGACY -> "modern";
            case MODERN -> "legacy";
            case PROXY -> "unknown";
        };
    }

    // ── Async secondary fire-and-forget with retry ──────────────────

    private void fireSecondaryAsync(ClusterOperations secondary, String secondaryClusterName,
                                    String mapName, int messageType,
                                    byte[] keyData, byte[] valueData, byte[] extraData, long ttl) {
        CompletableFuture.runAsync(() -> {
            try {
                executeDataOperation(secondary, mapName, messageType, keyData, valueData, extraData, ttl);
            } catch (Exception e) {
                LOG.warn("Secondary write failed for map={} msgType=0x{}: {}",
                        mapName, Integer.toHexString(messageType), e.getMessage());
                metrics.recordSecondaryWriteFailure(secondaryClusterName, "async_failure");
                retryQueue.enqueue(new RetryEntry(
                        mapName, keyData, valueData, ttl, messageType,
                        System.currentTimeMillis(), 0));
            }
        });
    }

    // ── Operation dispatch helpers ──────────────────────────────────

    /**
     * Dispatch a map operation that returns a Data blob to the given cluster.
     */
    private byte[] executeDataOperation(ClusterOperations client, String mapName, int messageType,
                                        byte[] keyData, byte[] valueData, byte[] extraData, long ttl) {
        return switch (messageType) {
            case MessageTypes.MAP_GET -> client.mapGet(mapName, keyData);

            case MessageTypes.MAP_PUT -> client.mapPut(mapName, keyData, valueData, ttl);

            case MessageTypes.MAP_REMOVE -> client.mapRemove(mapName, keyData);

            case MessageTypes.MAP_PUT_IF_ABSENT -> client.mapPutIfAbsent(mapName, keyData, valueData, ttl);

            case MessageTypes.MAP_REPLACE -> client.mapReplace(mapName, keyData, valueData);

            default -> {
                // For ops that don't naturally return data, execute as void and yield null
                executeVoidOp(client, mapName, messageType, keyData, valueData, ttl);
                yield null;
            }
        };
    }

    /**
     * Dispatch a map operation that returns a boolean.
     */
    private boolean executeBooleanOp(ClusterOperations client, String mapName, int messageType,
                                     byte[] keyData, byte[] valueData, byte[] extraData) {
        return switch (messageType) {
            case MessageTypes.MAP_CONTAINS_KEY -> client.mapContainsKey(mapName, keyData);
            case MessageTypes.MAP_IS_EMPTY -> client.mapIsEmpty(mapName);
            case MessageTypes.MAP_REPLACE_IF_SAME -> client.mapReplaceIfSame(mapName, keyData, extraData, valueData);
            case MessageTypes.MAP_REMOVE_IF_SAME -> client.mapRemoveIfSame(mapName, keyData, valueData);
            default -> false;
        };
    }

    /**
     * Dispatch a map operation that returns void.
     */
    private void executeVoidOp(ClusterOperations client, String mapName, int messageType,
                               byte[] keyData, byte[] valueData, long ttl) {
        switch (messageType) {
            case MessageTypes.MAP_SET -> client.mapSet(mapName, keyData, valueData, ttl);
            case MessageTypes.MAP_DELETE -> client.mapDelete(mapName, keyData);
            case MessageTypes.MAP_CLEAR -> client.mapClear(mapName);
            default -> LOG.warn("Unhandled void operation type: 0x{}", Integer.toHexString(messageType));
        }
    }
}
