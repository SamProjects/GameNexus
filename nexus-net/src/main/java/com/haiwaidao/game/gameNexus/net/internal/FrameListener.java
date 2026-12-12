package com.haiwaidao.game.gameNexus.net.internal;

/** 内部连接上的帧回调（在 Netty IO 线程中调用，实现方不得阻塞）。 */
public interface FrameListener {

    void onFrame(InternalConnection conn, InternalFrame frame);

    default void onConnected(InternalConnection conn) {
    }

    default void onDisconnected(InternalConnection conn) {
    }
}
