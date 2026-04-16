package com.hup.protocol.v1;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.nio.ByteOrder;

import static com.hup.protocol.v1.Protocol1Constants.*;

/**
 * A parsed Hazelcast Client Protocol 1.0 message.
 *
 * Wraps a ByteBuf containing the complete message (header + payload).
 * All reads use little-endian byte order per the protocol spec.
 */
public class Protocol1Message {

    private final ByteBuf buffer;

    public Protocol1Message(ByteBuf buffer) {
        this.buffer = buffer.order(ByteOrder.LITTLE_ENDIAN);
    }

    /** Total frame size (header + payload). */
    public int frameSize() {
        return buffer.getInt(OFFSET_FRAME_SIZE);
    }

    /** Protocol version — should always be 1. */
    public byte version() {
        return buffer.getByte(OFFSET_VERSION);
    }

    /** Flags byte (BEGIN, END, EVENT, LISTENER). */
    public int flags() {
        return buffer.getByte(OFFSET_FLAGS) & 0xFF;
    }

    /** Message type = (serviceId << 8) | methodId. */
    public int messageType() {
        return buffer.getShort(OFFSET_TYPE) & 0xFFFF;
    }

    /** Correlation ID — unique per-connection request/response tracker. */
    public int correlationId() {
        return buffer.getInt(OFFSET_CORRELATION);
    }

    /** Partition ID (-1 for non-partitioned operations). */
    public int partitionId() {
        return buffer.getInt(OFFSET_PARTITION);
    }

    /** Byte offset from message start where payload data begins. */
    public int dataOffset() {
        return buffer.getShort(OFFSET_DATA_OFFSET) & 0xFFFF;
    }

    /** Payload slice (everything from dataOffset to end of frame). */
    public ByteBuf payload() {
        int start = dataOffset();
        int length = frameSize() - start;
        if (length <= 0) {
            return Unpooled.EMPTY_BUFFER;
        }
        return buffer.slice(start, length).order(ByteOrder.LITTLE_ENDIAN);
    }

    /** The entire raw message buffer (header + payload). */
    public ByteBuf rawBuffer() {
        return buffer;
    }

    public boolean isBegin() {
        return (flags() & FLAG_BEGIN) != 0;
    }

    public boolean isEnd() {
        return (flags() & FLAG_END) != 0;
    }

    public boolean isEvent() {
        return (flags() & FLAG_EVENT) != 0;
    }

    public boolean isComplete() {
        return isBegin() && isEnd();
    }

    // ── Factory methods ──────────────────────────────────────────────

    /**
     * Build a response message for a given request.
     * The response reuses the request's correlation ID and partition ID.
     */
    public static ByteBuf buildResponse(int messageType, int correlationId, int partitionId, ByteBuf payload) {
        int payloadLength = payload != null ? payload.readableBytes() : 0;
        int frameSize = HEADER_SIZE + payloadLength;

        ByteBuf buf = Unpooled.buffer(frameSize).order(ByteOrder.LITTLE_ENDIAN);
        buf.writeIntLE(frameSize);
        buf.writeByte(VERSION);
        buf.writeByte(FLAGS_COMPLETE);
        buf.writeShortLE(messageType);
        buf.writeIntLE(correlationId);
        buf.writeIntLE(partitionId);
        buf.writeShortLE(HEADER_SIZE);

        if (payload != null && payloadLength > 0) {
            buf.writeBytes(payload);
        }
        return buf;
    }

    /** Build a void response (header only, no payload). */
    public static ByteBuf buildVoidResponse(int messageType, int correlationId, int partitionId) {
        return buildResponse(messageType, correlationId, partitionId, null);
    }

    @Override
    public String toString() {
        return String.format("Protocol1Message[type=0x%04X, corr=%d, part=%d, size=%d]",
                messageType(), correlationId(), partitionId(), frameSize());
    }
}
