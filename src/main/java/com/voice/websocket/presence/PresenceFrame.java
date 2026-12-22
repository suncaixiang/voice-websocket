package com.voice.websocket.presence;

/**
 * 在线长连接的文本 JSON 帧。协议对象留在本仓库。
 *
 * @author scx
 */
public class PresenceFrame {
    /** 帧类型，见 {@link PresenceFrameType}。 */
    private String type;
    /** 客户端确认的受理事件号。 */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private String eventId;
    /** 服务端下发的连接编号。 */
    private String connectionId;
    /** 客户端心跳间隔秒数。 */
    private Integer heartbeatIntervalSec;
    /** 本条连接到期时间，Unix 毫秒。 */
    private Long expireAt;
    /** REPLACED、LOGOUT、UNAUTHORIZED。 */
    private String reason;

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(String connectionId) {
        this.connectionId = connectionId;
    }

    public Integer getHeartbeatIntervalSec() {
        return heartbeatIntervalSec;
    }

    public void setHeartbeatIntervalSec(Integer heartbeatIntervalSec) {
        this.heartbeatIntervalSec = heartbeatIntervalSec;
    }

    public Long getExpireAt() {
        return expireAt;
    }

    public void setExpireAt(Long expireAt) {
        this.expireAt = expireAt;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    /**
     * 握手成功后的第一帧。
     */
    public static PresenceFrame hello(String connectionId, int heartbeatIntervalSec, long expireAt) {
        PresenceFrame frame = new PresenceFrame();
        frame.setType(PresenceFrameType.HELLO.wire());
        frame.setConnectionId(connectionId);
        frame.setHeartbeatIntervalSec(heartbeatIntervalSec);
        frame.setExpireAt(expireAt);
        return frame;
    }

    /**
     * 心跳应答。
     */
    public static PresenceFrame pong(long expireAt) {
        PresenceFrame frame = new PresenceFrame();
        frame.setType(PresenceFrameType.PONG.wire());
        frame.setExpireAt(expireAt);
        return frame;
    }

    /**
     * 踢下线。客户端收到后不要自动重连，除非重新登录。
     */
    public static PresenceFrame kick(String reason) {
        PresenceFrame frame = new PresenceFrame();
        frame.setType(PresenceFrameType.KICK.wire());
        frame.setReason(reason);
        return frame;
    }
}
