package com.voice.websocket.presence;

import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * 本机 WebSocket 实例编号。踢人时写进连接 Hash。
 *
 * @author scx
 */
@Component
public class PresenceInstance {
    /** 本进程启动时生成的实例号。 */
    private final String instanceId = UUID.randomUUID().toString().replace("-", "");

    /**
     * 本进程的实例号。
     *
     * @return 实例号
     */
    public String id() {
        return instanceId;
    }
}
