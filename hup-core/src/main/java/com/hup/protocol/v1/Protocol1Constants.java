package com.hup.protocol.v1;

/**
 * Wire constants for Hazelcast Client Protocol version 1.0 (used by 3.x clients).
 *
 * All multi-byte values are little-endian on the wire.
 */
public final class Protocol1Constants {

    private Protocol1Constants() {}

    // ── Handshake ────────────────────────────────────────────────────
    /** Three-byte handshake sent by the client immediately after TCP connect. */
    public static final byte[] HANDSHAKE = { 'C', 'B', '2' };

    // ── Header layout ────────────────────────────────────────────────
    /** Fixed header size in bytes. */
    public static final int HEADER_SIZE = 18;

    /** Offsets within the header (all relative to message start). */
    public static final int OFFSET_FRAME_SIZE    = 0;   // int32  (4 bytes)
    public static final int OFFSET_VERSION       = 4;   // uint8  (1 byte)
    public static final int OFFSET_FLAGS         = 5;   // uint8  (1 byte)
    public static final int OFFSET_TYPE          = 6;   // uint16 (2 bytes)
    public static final int OFFSET_CORRELATION   = 8;   // int32  (4 bytes)
    public static final int OFFSET_PARTITION     = 12;  // int32  (4 bytes)
    public static final int OFFSET_DATA_OFFSET   = 16;  // uint16 (2 bytes)

    // ── Protocol version ─────────────────────────────────────────────
    public static final byte VERSION = 1;

    // ── Flag bits ────────────────────────────────────────────────────
    public static final int FLAG_BEGIN    = 0x80;
    public static final int FLAG_END      = 0x40;
    public static final int FLAG_EVENT    = 0x01;
    public static final int FLAG_LISTENER = 0x02;

    /** Standard flags for a complete, unfragmented message. */
    public static final int FLAGS_COMPLETE = FLAG_BEGIN | FLAG_END;

    // ── Partition sentinel ───────────────────────────────────────────
    /** Partition ID used for non-partitioned operations. */
    public static final int PARTITION_ID_NONE = -1;

    // ── Frame size constraints ───────────────────────────────────────
    public static final int MIN_FRAME_SIZE = HEADER_SIZE;
    public static final int MAX_FRAME_SIZE = 1 << 30; // 1 GiB safety limit
}
