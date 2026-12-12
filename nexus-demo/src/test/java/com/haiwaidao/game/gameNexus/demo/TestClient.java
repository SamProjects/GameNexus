package com.haiwaidao.game.gameNexus.demo;

import com.google.protobuf.Message;
import com.haiwaidao.game.gameNexus.core.protocol.ClientPacket;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.*;

import java.net.URI;
import java.util.concurrent.*;

/** 模拟 H5 客户端：16 字节包头 + protobuf。 */
final class TestClient implements AutoCloseable {

    record Packet(int seq, int msgId, int code, byte[] body) {
    }

    private final EventLoopGroup group = new NioEventLoopGroup(1);
    private final Channel channel;
    private final BlockingQueue<Packet> responses = new LinkedBlockingQueue<>();
    private final BlockingQueue<Packet> pushes = new LinkedBlockingQueue<>();
    private final CountDownLatch closed = new CountDownLatch(1);
    private int seq;

    TestClient(int port) throws Exception {
        URI uri = new URI("ws://127.0.0.1:" + port + "/ws");
        WebSocketClientHandshaker hs = WebSocketClientHandshakerFactory.newHandshaker(
                uri, WebSocketVersion.V13, null, false, new DefaultHttpHeaders(), 1 << 20);
        CompletableFuture<Void> ready = new CompletableFuture<>();
        channel = new Bootstrap().group(group).channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new HttpClientCodec(), new HttpObjectAggregator(1 << 16),
                                new WebSocketClientProtocolHandler(hs),
                                new SimpleChannelInboundHandler<BinaryWebSocketFrame>() {
                                    @Override
                                    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
                                        if (evt == WebSocketClientProtocolHandler.ClientHandshakeStateEvent.HANDSHAKE_COMPLETE) {
                                            ready.complete(null);
                                        }
                                    }

                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, BinaryWebSocketFrame f) {
                                        ByteBuf in = f.content();
                                        while (in.readableBytes() >= ClientPacket.HEAD_SIZE) {
                                            int total = in.readInt();
                                            Packet p = new Packet(in.readInt(), in.readInt(), in.readInt(), new byte[total - ClientPacket.HEAD_SIZE]);
                                            in.readBytes(p.body());
                                            (p.seq() == 0 ? pushes : responses).add(p);
                                        }
                                    }

                                    @Override
                                    public void channelInactive(ChannelHandlerContext ctx) {
                                        closed.countDown();
                                    }
                                });
                    }
                }).connect("127.0.0.1", port).sync().channel();
        ready.get(5, TimeUnit.SECONDS);
    }

    /** 发送请求并等待同 seq 的响应。 */
    synchronized Packet call(int msgId, Message req) throws Exception {
        int s = ++seq;
        byte[] body = req.toByteArray();
        channel.writeAndFlush(new BinaryWebSocketFrame(
                ClientPacket.encode(Unpooled.buffer().alloc(), s, msgId, 0, body))).sync();
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            Packet p = responses.poll(Math.max(1, deadline - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
            if (p == null) {
                throw new TimeoutException("等待响应超时 msgId=" + msgId + " seq=" + s);
            }
            if (p.seq() == s) {
                return p;
            }
        }
    }

    Packet push(long timeoutMs) throws InterruptedException {
        return pushes.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    boolean isOpen() {
        return closed.getCount() > 0;
    }

    boolean awaitClosed(long ms) throws InterruptedException {
        return closed.await(ms, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        channel.close();
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS);
    }
}
