package com.haiwaidao.game.gameNexus.core.error;

/**
 * 框架保留错误码（游戏业务错误码请避开 1~99）。
 */
public final class FrameworkErrors {
    /** 未知/未实现的协议 */
    public static final int UNKNOWN_MSG = 1;
    /** 服务器繁忙（邮箱已满、迁移排队已满） */
    public static final int BUSY = 2;
    /** 服务器内部错误 */
    public static final int INTERNAL = 3;
    /** 未登录或令牌无效 */
    public static final int UNAUTHORIZED = 4;
    /** 请求包无法解析 */
    public static final int BAD_REQUEST = 5;
    /** 请求过于频繁 */
    public static final int RATE_LIMITED = 6;
    /** 目标服暂不可用 */
    public static final int UNAVAILABLE = 7;

    private FrameworkErrors() {
    }
}
