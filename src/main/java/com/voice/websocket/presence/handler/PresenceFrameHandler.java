package com.voice.websocket.presence.handler;

import com.voice.websocket.presence.PresenceConnection;
import com.voice.websocket.presence.PresenceFrame;
import com.voice.websocket.presence.PresenceFrameType;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;

/**
 * 一种入站 type 的处理策略。一个 type 一个实现，Spring 自动收进分发器。
 *
 * @author scx
 */
public interface PresenceFrameHandler {
    /**
     * 这个策略认的 type。
     */
    PresenceFrameType type();

    /**
     * 处理一帧。未知 type 不会进到这里。
     *
     * @param session    底层 socket
     * @param connection 本机连接
     * @param frame      解析后的帧
     */
    void handle(WebSocketSession session, PresenceConnection connection, PresenceFrame frame) throws IOException;
}
