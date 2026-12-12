package com.haiwaidao.game.gameNexus.net;

import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;

/** 进程内共享的 Netty 线程组。 */
public final class NettyLoops implements AutoCloseable {

    private final EventLoopGroup boss;
    private final EventLoopGroup workers;

    public NettyLoops(int workerThreads) {
        this.boss = new NioEventLoopGroup(1, new DefaultThreadFactory("nexus-boss", true));
        this.workers = new NioEventLoopGroup(workerThreads, new DefaultThreadFactory("nexus-io", true));
    }

    public EventLoopGroup boss() {
        return boss;
    }

    public EventLoopGroup workers() {
        return workers;
    }

    @Override
    public void close() {
        boss.shutdownGracefully();
        workers.shutdownGracefully();
    }
}
