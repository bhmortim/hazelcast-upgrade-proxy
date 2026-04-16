package com.hup.protocol.v1;

/**
 * Hazelcast Client Protocol 1.0 message type constants.
 *
 * Encoding: (serviceId &lt;&lt; 8) | methodId
 *
 * Only the operations the proxy needs to understand are listed here.
 * Unknown types are forwarded opaquely in pass-through mode.
 */
public final class MessageTypes {

    private MessageTypes() {}

    // ── Helpers ──────────────────────────────────────────────────────

    public static int serviceId(int messageType) {
        return (messageType >> 8) & 0xFF;
    }

    public static int methodId(int messageType) {
        return messageType & 0xFF;
    }

    // ── Client service (0x00) ────────────────────────────────────────
    public static final int CLIENT_AUTHENTICATION          = 0x0002;
    public static final int CLIENT_AUTHENTICATION_CUSTOM   = 0x0003;
    public static final int CLIENT_ADD_MEMBERSHIP_LISTENER = 0x0004;
    public static final int CLIENT_CREATE_PROXY            = 0x0005;
    public static final int CLIENT_DESTROY_PROXY           = 0x0006;
    public static final int CLIENT_GET_PARTITIONS          = 0x0008;
    public static final int CLIENT_REMOVE_ALL_LISTENERS    = 0x0009;
    public static final int CLIENT_ADD_PARTITION_LOST_LISTENER = 0x000A;
    public static final int CLIENT_REMOVE_PARTITION_LOST_LISTENER = 0x000B;
    public static final int CLIENT_PING                    = 0x000D;
    public static final int CLIENT_STATISTICS              = 0x000E;
    public static final int CLIENT_ADD_DISTRIBUTED_OBJECT_LISTENER = 0x000F;

    // ── Map service (0x01) ───────────────────────────────────────────
    public static final int MAP_PUT                  = 0x0101;
    public static final int MAP_GET                  = 0x0102;
    public static final int MAP_REMOVE               = 0x0103;
    public static final int MAP_REPLACE              = 0x0104;
    public static final int MAP_REPLACE_IF_SAME      = 0x0105;
    public static final int MAP_CONTAINS_KEY         = 0x0106;
    public static final int MAP_CONTAINS_VALUE       = 0x0107;
    public static final int MAP_REMOVE_IF_SAME       = 0x0108;
    public static final int MAP_DELETE               = 0x0109;
    public static final int MAP_FLUSH                = 0x010A;
    public static final int MAP_TRY_REMOVE           = 0x010B;
    public static final int MAP_TRY_PUT              = 0x010C;
    public static final int MAP_PUT_TRANSIENT         = 0x010D;
    public static final int MAP_PUT_IF_ABSENT         = 0x010E;
    public static final int MAP_SET                  = 0x010F;
    public static final int MAP_LOCK                 = 0x0110;
    public static final int MAP_TRY_LOCK             = 0x0111;
    public static final int MAP_IS_LOCKED            = 0x0112;
    public static final int MAP_UNLOCK               = 0x0113;
    public static final int MAP_ADD_INTERCEPTOR      = 0x0114;
    public static final int MAP_REMOVE_INTERCEPTOR   = 0x0115;
    public static final int MAP_ADD_ENTRY_LISTENER_TO_KEY_WITH_PREDICATE = 0x0116;
    public static final int MAP_ADD_ENTRY_LISTENER_WITH_PREDICATE        = 0x0117;
    public static final int MAP_ADD_ENTRY_LISTENER_TO_KEY                = 0x0118;
    public static final int MAP_ADD_ENTRY_LISTENER                       = 0x0119;
    public static final int MAP_ADD_NEAR_CACHE_ENTRY_LISTENER            = 0x011A;
    public static final int MAP_REMOVE_ENTRY_LISTENER = 0x011B;
    public static final int MAP_SIZE                 = 0x011D;
    public static final int MAP_IS_EMPTY             = 0x011E;
    public static final int MAP_PUT_ALL              = 0x011F;
    public static final int MAP_CLEAR                = 0x0120;
    public static final int MAP_EXECUTE_ON_KEY       = 0x0121;
    public static final int MAP_EXECUTE_ON_ALL_KEYS  = 0x0122;
    public static final int MAP_VALUES               = 0x0127;
    public static final int MAP_ENTRY_SET            = 0x0128;
    public static final int MAP_KEY_SET              = 0x0125;
    public static final int MAP_GET_ALL              = 0x0126;
    public static final int MAP_EVICT                = 0x012A;
    public static final int MAP_EVICT_ALL            = 0x012B;
    public static final int MAP_LOAD_ALL             = 0x012C;
    public static final int MAP_SET_TTL              = 0x0136;

    // ── MultiMap service (0x02) ──────────────────────────────────────
    public static final int MULTIMAP_PUT             = 0x0201;
    public static final int MULTIMAP_GET             = 0x0202;
    public static final int MULTIMAP_REMOVE          = 0x0203;
    public static final int MULTIMAP_KEY_SET         = 0x0204;
    public static final int MULTIMAP_VALUES          = 0x0205;
    public static final int MULTIMAP_ENTRY_SET       = 0x0206;
    public static final int MULTIMAP_CONTAINS_KEY    = 0x0207;
    public static final int MULTIMAP_CONTAINS_VALUE  = 0x0208;
    public static final int MULTIMAP_CONTAINS_ENTRY  = 0x0209;
    public static final int MULTIMAP_SIZE            = 0x020A;
    public static final int MULTIMAP_CLEAR           = 0x020B;

    // ── Queue service (0x03) ─────────────────────────────────────────
    public static final int QUEUE_OFFER              = 0x0301;
    public static final int QUEUE_PUT                = 0x0302;
    public static final int QUEUE_SIZE               = 0x0303;
    public static final int QUEUE_REMOVE             = 0x0304;
    public static final int QUEUE_POLL               = 0x0305;
    public static final int QUEUE_PEEK               = 0x0308;
    public static final int QUEUE_DRAIN_TO           = 0x030B;
    public static final int QUEUE_CLEAR              = 0x030F;

    // ── Topic service (0x04) ─────────────────────────────────────────
    public static final int TOPIC_PUBLISH            = 0x0401;
    public static final int TOPIC_ADD_MESSAGE_LISTENER = 0x0402;
    public static final int TOPIC_REMOVE_MESSAGE_LISTENER = 0x0403;

    // ── List service (0x05) ──────────────────────────────────────────
    public static final int LIST_SIZE                = 0x0501;
    public static final int LIST_CONTAINS            = 0x0502;
    public static final int LIST_ADD                 = 0x0505;
    public static final int LIST_REMOVE              = 0x0506;
    public static final int LIST_GET                 = 0x050E;
    public static final int LIST_SET                 = 0x050F;
    public static final int LIST_CLEAR               = 0x0512;

    // ── Set service (0x06) ───────────────────────────────────────────
    public static final int SET_SIZE                 = 0x0601;
    public static final int SET_CONTAINS             = 0x0602;
    public static final int SET_ADD                  = 0x0605;
    public static final int SET_REMOVE               = 0x0606;
    public static final int SET_CLEAR                = 0x060B;

    // ── Lock service (0x07) ──────────────────────────────────────────
    public static final int LOCK_LOCK                = 0x0704;
    public static final int LOCK_UNLOCK              = 0x0706;
    public static final int LOCK_IS_LOCKED           = 0x0702;
    public static final int LOCK_TRY_LOCK            = 0x0705;

    // ── AtomicLong service (0x09) ────────────────────────────────────
    public static final int ATOMIC_LONG_ADD_AND_GET    = 0x0902;
    public static final int ATOMIC_LONG_GET            = 0x0905;
    public static final int ATOMIC_LONG_SET            = 0x0908;
    public static final int ATOMIC_LONG_COMPARE_AND_SET = 0x0901;

    // ── ReplicatedMap service (0x0E) ─────────────────────────────────
    public static final int REPLICATED_MAP_PUT       = 0x0E01;
    public static final int REPLICATED_MAP_GET       = 0x0E03;
    public static final int REPLICATED_MAP_REMOVE    = 0x0E05;
    public static final int REPLICATED_MAP_SIZE      = 0x0E02;
    public static final int REPLICATED_MAP_KEY_SET   = 0x0E08;
    public static final int REPLICATED_MAP_VALUES    = 0x0E09;
    public static final int REPLICATED_MAP_ENTRY_SET = 0x0E0A;
    public static final int REPLICATED_MAP_CLEAR     = 0x0E0E;

    // ── Cache / JCache service (0x13) ────────────────────────────────
    public static final int CACHE_GET                = 0x1302;
    public static final int CACHE_PUT                = 0x1304;
    public static final int CACHE_REMOVE             = 0x130A;
    public static final int CACHE_CONTAINS_KEY       = 0x1301;
    public static final int CACHE_GET_ALL            = 0x1303;
    public static final int CACHE_PUT_ALL            = 0x1318;
    public static final int CACHE_SIZE               = 0x1313;
    public static final int CACHE_CLEAR              = 0x1311;
}
