package com.hup.protocol.v1;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Map;

/**
 * Sequential writer for building Protocol 1.0 message payloads.
 *
 * Mirrors {@link PayloadReader} — same wire formats.
 */
public class PayloadWriter {

    private final ByteBuf buf;

    public PayloadWriter() {
        this.buf = Unpooled.buffer(256).order(ByteOrder.LITTLE_ENDIAN);
    }

    public PayloadWriter(int initialCapacity) {
        this.buf = Unpooled.buffer(initialCapacity).order(ByteOrder.LITTLE_ENDIAN);
    }

    /** Write a UTF-8 string (int32 length prefix + bytes). */
    public PayloadWriter writeString(String value) {
        if (value == null || value.isEmpty()) {
            buf.writeIntLE(0);
        } else {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            buf.writeIntLE(bytes.length);
            buf.writeBytes(bytes);
        }
        return this;
    }

    /** Write a Data blob (int32 length prefix + bytes). Writes -1 for null. */
    public PayloadWriter writeData(byte[] data) {
        if (data == null) {
            buf.writeIntLE(-1);
        } else {
            buf.writeIntLE(data.length);
            buf.writeBytes(data);
        }
        return this;
    }

    /** Write a 32-bit signed integer. */
    public PayloadWriter writeInt(int value) {
        buf.writeIntLE(value);
        return this;
    }

    /** Write a 64-bit signed long. */
    public PayloadWriter writeLong(long value) {
        buf.writeLongLE(value);
        return this;
    }

    /** Write a boolean (single byte). */
    public PayloadWriter writeBoolean(boolean value) {
        buf.writeByte(value ? 1 : 0);
        return this;
    }

    /** Write a single byte. */
    public PayloadWriter writeByte(int value) {
        buf.writeByte(value);
        return this;
    }

    /** Write a list of Data blobs (int32 count + each blob). */
    public PayloadWriter writeDataList(Collection<byte[]> items) {
        buf.writeIntLE(items.size());
        for (byte[] item : items) {
            writeData(item);
        }
        return this;
    }

    /** Write a list of Data entry pairs (int32 count + each key/value pair). */
    public PayloadWriter writeEntryList(Collection<Map.Entry<byte[], byte[]>> entries) {
        buf.writeIntLE(entries.size());
        for (Map.Entry<byte[], byte[]> entry : entries) {
            writeData(entry.getKey());
            writeData(entry.getValue());
        }
        return this;
    }

    /** Get the payload ByteBuf for use in Protocol1Message.buildResponse(). */
    public ByteBuf buffer() {
        return buf;
    }

    /** Get the payload as a byte array. */
    public byte[] toByteArray() {
        byte[] result = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), result);
        return result;
    }
}
