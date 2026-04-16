package com.hup.protocol.v1;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteOrder;
import java.util.List;

import static com.hup.protocol.v1.Protocol1Constants.*;

/**
 * Netty decoder for Hazelcast Client Protocol 1.0 messages.
 *
 * Handles the initial 3-byte "CB2" handshake, then decodes
 * length-prefixed messages with 18-byte fixed headers.
 */
public class Protocol1Decoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(Protocol1Decoder.class);

    private boolean handshakeComplete = false;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        // Phase 1: Wait for 3-byte handshake
        if (!handshakeComplete) {
            if (in.readableBytes() < 3) {
                return;
            }
            byte b0 = in.readByte();
            byte b1 = in.readByte();
            byte b2 = in.readByte();

            if (b0 != HANDSHAKE[0] || b1 != HANDSHAKE[1] || b2 != HANDSHAKE[2]) {
                log.error("Invalid handshake: expected CB2, got [{}, {}, {}]", b0, b1, b2);
                ctx.close();
                return;
            }
            handshakeComplete = true;
            log.debug("Protocol 1.0 handshake accepted from {}", ctx.channel().remoteAddress());
        }

        // Phase 2: Decode framed messages
        while (in.readableBytes() >= 4) {
            in.markReaderIndex();

            // Peek at frame size (little-endian int32 at current position)
            int frameSize = in.order(ByteOrder.LITTLE_ENDIAN).getInt(in.readerIndex());

            if (frameSize < MIN_FRAME_SIZE) {
                log.error("Frame size {} below minimum {}", frameSize, MIN_FRAME_SIZE);
                ctx.close();
                return;
            }
            if (frameSize > MAX_FRAME_SIZE) {
                log.error("Frame size {} exceeds maximum {}", frameSize, MAX_FRAME_SIZE);
                ctx.close();
                return;
            }

            // Wait for the full frame
            if (in.readableBytes() < frameSize) {
                in.resetReaderIndex();
                return;
            }

            // Extract the complete message
            ByteBuf frame = in.readRetainedSlice(frameSize);
            Protocol1Message message = new Protocol1Message(frame);
            log.trace("Decoded {}", message);
            out.add(message);
        }
    }
}
