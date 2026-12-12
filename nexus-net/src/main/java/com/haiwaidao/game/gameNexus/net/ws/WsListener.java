package com.haiwaidao.game.gameNexus.net.ws;

/** WebSocket 事件回调（Netty IO 线程，不得阻塞）。 */
public interface WsListener {

    default void onOpen(WsSession session) {
    }

    /** body 为 protobuf 原始字节 */
    void onPacket(WsSession session, int seq, int msgId, byte[] body);

    default void onClose(WsSession session) {
    }
}
