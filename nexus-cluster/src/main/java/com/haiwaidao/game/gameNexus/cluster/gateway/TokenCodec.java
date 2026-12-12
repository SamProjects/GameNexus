package com.haiwaidao.game.gameNexus.cluster.gateway;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;

/**
 * 无状态登录令牌：Login 服签发，网关本地校验（不回源、不查库）。
 * 格式：base64url("playerId:sid:expireAtMillis") + "." + base64url(HMAC-SHA256)。
 */
public final class TokenCodec {

    public record Token(long playerId, int sid, long expireAt) {
    }

    private final byte[] secret;

    public TokenCodec(String secret) {
        if (secret == null || secret.length() < 16) {
            throw new IllegalArgumentException("令牌密钥至少 16 个字符");
        }
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
    }

    public String sign(long playerId, int sid, long expireAt) {
        String payload = playerId + ":" + sid + ":" + expireAt;
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        return enc.encodeToString(payload.getBytes(StandardCharsets.UTF_8)) + "." + enc.encodeToString(hmac(payload));
    }

    /** 校验失败或过期返回 null。 */
    public Token verify(String token) {
        if (token == null) {
            return null;
        }
        int dot = token.indexOf('.');
        if (dot <= 0) {
            return null;
        }
        try {
            Base64.Decoder dec = Base64.getUrlDecoder();
            String payload = new String(dec.decode(token.substring(0, dot)), StandardCharsets.UTF_8);
            if (!MessageDigest.isEqual(hmac(payload), dec.decode(token.substring(dot + 1)))) {
                return null;
            }
            String[] p = payload.split(":");
            Token t = new Token(Long.parseLong(p[0]), Integer.parseInt(p[1]), Long.parseLong(p[2]));
            return t.expireAt() < System.currentTimeMillis() ? null : t;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private byte[] hmac(String payload) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
