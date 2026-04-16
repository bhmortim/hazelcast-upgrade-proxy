package com.hup.protocol.v1;

import io.netty.buffer.ByteBuf;

import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * Sequential reader for Protocol 1.0 message payloads.
 *
 * Parameters in a Protocol 1.0 payload are packed sequentially with no
 * delimiters. The receiver knows the layout from the message type.
 *
 * Wire formats:
 *   String: int32 length + UTF-8 bytes
 *   Data:   int32 length + raw bytes  (length = -1 means null)
 *   int32:  4 bytes LE
 *   int64:  8 bytes LE
 *   bool:   1 byte (0/1)
 */
public class PayloadReader {

    private final ByteBuf buf;

    public PayloadReader(ByteBuf payload) {
        this.buf = payload.order(ByteOrder.LITTLE_ENDIAN);
    }

    /** Read a UTF-8 string (int32 length prefix + bytes). */
    public String readString() {
        int length = buf.readIntLE();
        if (length <= 0) return "";
        byte[] bytes = new byte[length];
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Read a Data blob (int32 length prefix + bytes).
     * Returns null if the length is -1 (null marker).
     */
    public byte[] readData() {
        int length = buf.readIntLE();
        if (length < 0) return null;
        if (length == 0) return new byte[0];
        byte[] data = new byte[length];
        buf.readBytes(data);
        return data;
    }

    /** Read a 32-bit signed integer (little-endian). */
    public int readInt() {
        return buf.readIntLE();
    }

    /** Read a 64-bit signed long (little-endian). */
    public long readLong() {
        return buf.readLongLE();
    }

    /** Read a boolean (single byte, 0 = false, non-zero = true). */
    public boolean readBoolean() {
        return buf.readByte() != 0;
    }

    /** Read a single byte. */
    public byte readByte() {
        return buf.readByte();
    }

    /** How many bytes remain unread. */
    public int remaining() {
        return buf.readableBytes();
    }

    /** Skip forward n bytes. */
    public void skip(int n) {
        buf.skipBytes(n);
    }
}
