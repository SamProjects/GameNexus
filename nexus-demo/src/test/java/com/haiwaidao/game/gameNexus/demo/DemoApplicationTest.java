package com.haiwaidao.game.gameNexus.demo;

import com.haiwaidao.game.gameNexus.boot.GameNexusServer;
import com.haiwaidao.game.gameNexus.cluster.gateway.TokenCodec;
import com.haiwaidao.game.gameNexus.demo.proto.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** 开箱即用：仅靠 application.yml + 注解即可启动单进程（网关 + Logic）。 */
@SpringBootTest(properties = {"gamenexus.gateway.ws-port=0", "gamenexus.logic.port=0"})
class DemoApplicationTest {

    @Autowired
    GameNexusServer server;

    @Test
    void endToEnd() throws Exception {
        String token = new TokenCodec("change-me-please-0123456789").sign(9, 1, System.currentTimeMillis() + 60_000);
        try (TestClient c = new TestClient(server.gatewayNode().wsPort())) {
            TestClient.Packet p = c.call(DemoMsgId.Login_VALUE, LoginReq.newBuilder().setToken(token).build());
            assertEquals(0, p.code());
            assertEquals(9, LoginResp.parseFrom(p.body()).getPlayerId());
            p = c.call(DemoMsgId.Echo_VALUE, EchoReq.newBuilder().setText("你好").build());
            assertEquals("你好", EchoResp.parseFrom(p.body()).getText());
        }
    }
}
