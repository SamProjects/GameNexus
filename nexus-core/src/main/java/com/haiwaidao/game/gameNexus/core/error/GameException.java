package com.haiwaidao.game.gameNexus.core.error;

/**
 * 业务异常：code 写入响应包头 errcode，不打印堆栈。
 */
public class GameException extends RuntimeException {

    private final int code;

    public GameException(int code) {
        this(code, "code=" + code);
    }

    public GameException(int code, String message) {
        super(message, null, false, false);
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static void check(boolean condition, int code) {
        if (!condition) {
            throw new GameException(code);
        }
    }
}
