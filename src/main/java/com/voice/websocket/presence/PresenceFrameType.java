package com.voice.websocket.presence;

import java.util.Locale;

/**
 * 在线长连接 JSON 帧的 type。线上仍是小写字符串。
 * 客户端发来的帧标 inbound。新增入站类型：加枚举常量，再写一个 {@code PresenceFrameHandler}。
 *
 * @author scx
 */
public enum PresenceFrameType {
    /** 握手成功后服务端下发。 */
    HELLO(false),
    /** 客户端心跳。 */
    PING(true),
    /** 心跳应答。 */
    PONG(false),
    /** 踢下线。 */
    KICK(false),
    /** 词库发生变化，通知客户端重新拉取全部敏感词。 */
    SENSITIVE_WORDS_CHANGED(false),
    /** 红点变化。只出站。 */
    RED_DOT_CHANGED(false),
    /** 两人关系变化。只出站。 */
    USER_RELATION_CHANGED(false),
    /** 有人关注了当前用户。只出站。 */
    USER_FOLLOWED(false),
    /** 仅向动态作者下发发布结果。 */
    MOMENT_PUBLISH_RESULT(false),
    /** 举报受理回执。 */
    REPORT_RECEIVED(false),
    /** 客户端确认回执已保存。 */
    REPORT_ACK(true);

    /** 是否由客户端发来。 */
    private final boolean fromClient;

    PresenceFrameType(boolean fromClient) {
        this.fromClient = fromClient;
    }

    /**
     * 客户端发来的帧才需要入站策略。
     */
    public boolean inbound() {
        return fromClient;
    }

    /**
     * 协议里的 type 字符串，例如 hello。
     */
    public String wire() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * 是否等于协议里的 type。
     */
    public boolean matches(String value) {
        return wire().equals(value);
    }

    /**
     * 按协议字符串取值。不认识的 type 返回空，旧服务忽略新帧。
     */
    public static PresenceFrameType of(String value) {
        if (value == null || value.isBlank()) {
            // 空 type 当未知帧。调用方忽略，不断开连接。
            return null;
        }
        for (PresenceFrameType type : values()) {
            if (type.matches(value)) {
                // 线上是小写字符串，不能拿枚举名直接比。
                return type;
            }
        }
        // 不认识的 type 留给旧服务忽略，避免新帧把旧连接踢掉。
        return null;
    }
}
