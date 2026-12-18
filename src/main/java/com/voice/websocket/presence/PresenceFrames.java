package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voice.common.text.JsonUtils;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

/**
 * 在线协议帧的 JSON 编解码。
 *
 * @author scx
 */
@Component
public class PresenceFrames {
    /** JSON。 */
    @Resource
    private ObjectMapper json;

    /**
     * 握手成功。
     */
    public String hello(String connectionId, int heartbeatIntervalSec, long expireAt) {
        return JsonUtils.write(json, PresenceFrame.hello(connectionId, heartbeatIntervalSec, expireAt));
    }

    /**
     * 心跳应答。
     */
    public String pong(long expireAt) {
        return JsonUtils.write(json, PresenceFrame.pong(expireAt));
    }

    /**
     * 踢下线。
     */
    public String kick(String reason) {
        return JsonUtils.write(json, PresenceFrame.kick(reason));
    }

    /**
     * 解析客户端文本。不是 JSON 时为空。
     */
    public PresenceFrame read(String payload) {
        // 客户端坏帧由分发器忽略，不影响现有连接。
        return JsonUtils.readOrNull(json, payload, PresenceFrame.class);
    }
}
