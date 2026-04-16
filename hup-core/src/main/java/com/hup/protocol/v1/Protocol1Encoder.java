package com.hup.protocol.v1;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * Netty encoder that writes raw ByteBuf responses onto the wire.
 *
 * Response messages are pre-built using {@link Protocol1Message#buildResponse}
 * or {@link PayloadWriter}, so this encoder simply flushes the bytes.
 */
public class Protocol1Encoder extends MessageToByteEncoder<ByteBuf> {

    @Override
    protected void encode(ChannelHandlerContext ctx, ByteBuf msg, ByteBuf out) {
        out.writeBytes(msg);
    }
}
