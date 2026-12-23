package com.project.mq.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

/**
 * Recognizes the unframed eight-byte AMQP protocol header before any frame parsing.
 *
 * <p>The handler waits for all eight bytes and emits one {@link AmqpProtocolHeader},
 * including for unsupported versions so the connection layer can decide whether to
 * advertise its supported version. Bytes following the greeting in the same read are
 * forwarded unchanged to the next decoder. After the first greeting this handler removes
 * itself from the pipeline.</p>
 */
public final class AmqpProtocolHeaderDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext context, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < AmqpProtocolHeader.SIZE) {
            return;
        }

        byte[] wireBytes = new byte[AmqpProtocolHeader.SIZE];
        in.readBytes(wireBytes);
        out.add(new AmqpProtocolHeader(wireBytes));
        if (in.isReadable()) {
            out.add(in.readRetainedSlice(in.readableBytes()));
        }
        context.pipeline().remove(this);
    }
}
