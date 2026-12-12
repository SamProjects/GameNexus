package com.haiwaidao.game.gameNexus.net.internal;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.MessageToByteEncoder;

/** 内部帧编解码 pipeline 装配。 */
final class InternalCodec {

    private InternalCodec() {
    }

    static void install(ChannelPipeline p) {
        p.addLast("frameDecoder", new LengthFieldBasedFrameDecoder(InternalFrame.MAX_FRAME, 0, 4, 0, 4));
        p.addLast("frameEncoder", ENCODER);
        p.addLast("decoder", new io.netty.handler.codec.MessageToMessageDecoder<ByteBuf>() {
            @Override
            protected void decode(ChannelHandlerContext ctx, ByteBuf msg, java.util.List<Object> out) {
                out.add(InternalFrame.decode(msg));
            }
        });
    }

    private static final Encoder ENCODER = new Encoder();

    @ChannelHandler.Sharable
    private static final class Encoder extends MessageToByteEncoder<InternalFrame> {
        @Override
        protected void encode(ChannelHandlerContext ctx, InternalFrame msg, ByteBuf out) {
            msg.encode(out);
        }
    }
}
