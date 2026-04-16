package com.hup.protocol;

import com.hup.protocol.v1.MessageTypes;

import java.util.HashMap;
import java.util.Map;

import static com.hup.protocol.OperationType.*;

/**
 * Maps Protocol 1.0 message types to their operation classification
 * (READ / WRITE / READ_WRITE / LISTENER / LIFECYCLE / IDEMPOTENT_WRITE).
 *
 * Used by the routing engine to determine where each operation is sent.
 */
public final class OperationClassifier {

    private static final Map<Integer, OperationType> TYPES = new HashMap<>();

    static {
        // ── Client lifecycle ─────────────────────────────────────
        register(LIFECYCLE,
                MessageTypes.CLIENT_AUTHENTICATION,
                MessageTypes.CLIENT_AUTHENTICATION_CUSTOM,
                MessageTypes.CLIENT_ADD_MEMBERSHIP_LISTENER,
                MessageTypes.CLIENT_CREATE_PROXY,
                MessageTypes.CLIENT_DESTROY_PROXY,
                MessageTypes.CLIENT_GET_PARTITIONS,
                MessageTypes.CLIENT_REMOVE_ALL_LISTENERS,
                MessageTypes.CLIENT_PING,
                MessageTypes.CLIENT_STATISTICS,
                MessageTypes.CLIENT_ADD_DISTRIBUTED_OBJECT_LISTENER,
                MessageTypes.CLIENT_ADD_PARTITION_LOST_LISTENER,
                MessageTypes.CLIENT_REMOVE_PARTITION_LOST_LISTENER);

        // ── Map reads ────────────────────────────────────────────
        register(READ,
                MessageTypes.MAP_GET,
                MessageTypes.MAP_CONTAINS_KEY,
                MessageTypes.MAP_CONTAINS_VALUE,
                MessageTypes.MAP_IS_LOCKED,
                MessageTypes.MAP_SIZE,
                MessageTypes.MAP_IS_EMPTY,
                MessageTypes.MAP_GET_ALL,
                MessageTypes.MAP_KEY_SET,
                MessageTypes.MAP_VALUES,
                MessageTypes.MAP_ENTRY_SET);

        // ── Map writes ───────────────────────────────────────────
        register(WRITE,
                MessageTypes.MAP_SET,
                MessageTypes.MAP_DELETE,
                MessageTypes.MAP_CLEAR,
                MessageTypes.MAP_PUT_ALL,
                MessageTypes.MAP_PUT_TRANSIENT,
                MessageTypes.MAP_FLUSH,
                MessageTypes.MAP_EVICT,
                MessageTypes.MAP_EVICT_ALL,
                MessageTypes.MAP_LOAD_ALL,
                MessageTypes.MAP_SET_TTL,
                MessageTypes.MAP_LOCK,
                MessageTypes.MAP_UNLOCK,
                MessageTypes.MAP_TRY_LOCK);

        // ── Map read+write (returns old value) ───────────────────
        register(READ_WRITE,
                MessageTypes.MAP_PUT,
                MessageTypes.MAP_REMOVE,
                MessageTypes.MAP_REPLACE,
                MessageTypes.MAP_REPLACE_IF_SAME,
                MessageTypes.MAP_REMOVE_IF_SAME,
                MessageTypes.MAP_TRY_REMOVE,
                MessageTypes.MAP_TRY_PUT,
                MessageTypes.MAP_EXECUTE_ON_KEY,
                MessageTypes.MAP_EXECUTE_ON_ALL_KEYS);

        // ── Map idempotent writes ────────────────────────────────
        register(IDEMPOTENT_WRITE,
                MessageTypes.MAP_PUT_IF_ABSENT);

        // ── Map listeners ────────────────────────────────────────
        register(LISTENER,
                MessageTypes.MAP_ADD_ENTRY_LISTENER,
                MessageTypes.MAP_ADD_ENTRY_LISTENER_TO_KEY,
                MessageTypes.MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE,
                MessageTypes.MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE,
                MessageTypes.MAP_ADD_NEAR_CACHE_ENTRY_LISTENER,
                MessageTypes.MAP_REMOVE_ENTRY_LISTENER);

        // ── MultiMap ─────────────────────────────────────────────
        register(READ,
                MessageTypes.MULTIMAP_GET,
                MessageTypes.MULTIMAP_KEY_SET,
                MessageTypes.MULTIMAP_VALUES,
                MessageTypes.MULTIMAP_ENTRY_SET,
                MessageTypes.MULTIMAP_CONTAINS_KEY,
                MessageTypes.MULTIMAP_CONTAINS_VALUE,
                MessageTypes.MULTIMAP_CONTAINS_ENTRY,
                MessageTypes.MULTIMAP_SIZE);
        register(WRITE,
                MessageTypes.MULTIMAP_PUT,
                MessageTypes.MULTIMAP_REMOVE,
                MessageTypes.MULTIMAP_CLEAR);

        // ── Queue ────────────────────────────────────────────────
        register(READ,
                MessageTypes.QUEUE_SIZE,
                MessageTypes.QUEUE_PEEK);
        register(WRITE,
                MessageTypes.QUEUE_OFFER,
                MessageTypes.QUEUE_PUT,
                MessageTypes.QUEUE_CLEAR);
        register(READ_WRITE,
                MessageTypes.QUEUE_REMOVE,
                MessageTypes.QUEUE_POLL,
                MessageTypes.QUEUE_DRAIN_TO);

        // ── Topic ────────────────────────────────────────────────
        register(WRITE,
                MessageTypes.TOPIC_PUBLISH);
        register(LISTENER,
                MessageTypes.TOPIC_ADD_MESSAGE_LISTENER,
                MessageTypes.TOPIC_REMOVE_MESSAGE_LISTENER);

        // ── List ─────────────────────────────────────────────────
        register(READ,
                MessageTypes.LIST_SIZE,
                MessageTypes.LIST_CONTAINS,
                MessageTypes.LIST_GET);
        register(WRITE,
                MessageTypes.LIST_ADD,
                MessageTypes.LIST_REMOVE,
                MessageTypes.LIST_SET,
                MessageTypes.LIST_CLEAR);

        // ── Set ──────────────────────────────────────────────────
        register(READ,
                MessageTypes.SET_SIZE,
                MessageTypes.SET_CONTAINS);
        register(WRITE,
                MessageTypes.SET_ADD,
                MessageTypes.SET_REMOVE,
                MessageTypes.SET_CLEAR);

        // ── AtomicLong ───────────────────────────────────────────
        register(READ,
                MessageTypes.ATOMIC_LONG_GET);
        register(WRITE,
                MessageTypes.ATOMIC_LONG_SET);
        register(READ_WRITE,
                MessageTypes.ATOMIC_LONG_ADD_AND_GET,
                MessageTypes.ATOMIC_LONG_COMPARE_AND_SET);

        // ── ReplicatedMap ────────────────────────────────────────
        register(READ,
                MessageTypes.REPLICATED_MAP_GET,
                MessageTypes.REPLICATED_MAP_SIZE,
                MessageTypes.REPLICATED_MAP_KEY_SET,
                MessageTypes.REPLICATED_MAP_VALUES,
                MessageTypes.REPLICATED_MAP_ENTRY_SET);
        register(READ_WRITE,
                MessageTypes.REPLICATED_MAP_PUT,
                MessageTypes.REPLICATED_MAP_REMOVE);
        register(WRITE,
                MessageTypes.REPLICATED_MAP_CLEAR);

        // ── Cache (JCache) ───────────────────────────────────────
        register(READ,
                MessageTypes.CACHE_GET,
                MessageTypes.CACHE_CONTAINS_KEY,
                MessageTypes.CACHE_GET_ALL,
                MessageTypes.CACHE_SIZE);
        register(WRITE,
                MessageTypes.CACHE_PUT,
                MessageTypes.CACHE_REMOVE,
                MessageTypes.CACHE_PUT_ALL,
                MessageTypes.CACHE_CLEAR);
    }

    private static void register(OperationType type, int... messageTypes) {
        for (int mt : messageTypes) {
            TYPES.put(mt, type);
        }
    }

    /**
     * Classify a message type. Returns {@link OperationType#READ} for unknown
     * types (safe default — reads don't mutate state).
     */
    public static OperationType classify(int messageType) {
        return TYPES.getOrDefault(messageType, READ);
    }

    /**
     * Returns true if this message type represents a map operation
     * (service ID = 0x01).
     */
    public static boolean isMapOperation(int messageType) {
        return MessageTypes.serviceId(messageType) == 0x01;
    }

    private OperationClassifier() {}
}
