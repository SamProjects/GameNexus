package com.haiwaidao.game.gameNexus.demo;

import com.google.protobuf.InvalidProtocolBufferException;
import com.haiwaidao.game.gameNexus.cluster.gateway.AuthProvider;
import com.haiwaidao.game.gameNexus.cluster.gateway.TokenCodec;
import com.haiwaidao.game.gameNexus.demo.proto.LoginReq;
import com.haiwaidao.game.gameNexus.net.ws.WsSession;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 示例登录认证：LoginReq.token 为 Login 服用 {@link TokenCodec} 签发的令牌，网关本地校验。
 */
@Component
public class DemoAuthProvider implements AuthProvider {

    private final TokenCodec tokens;

    public DemoAuthProvider(@Value("${demo.token-secret}") String secret) {
        this.tokens = new TokenCodec(secret);
    }

    @Override
    public AuthResult authenticate(WsSession session, int msgId, byte[] body) {
        try {
            TokenCodec.Token t = tokens.verify(LoginReq.parseFrom(body).getToken());
            return t == null ? null : new AuthResult(t.playerId(), t.sid());
        } catch (InvalidProtocolBufferException e) {
            return null;
        }
    }
}
