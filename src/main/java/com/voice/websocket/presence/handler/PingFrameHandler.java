package com.voice.websocket.presence.handler;

import com.voice.user.model.PresenceHeartbeatResult;
import com.voice.user.model.PresenceKickNotice;
import com.voice.user.service.UserPresenceService;
import com.voice.websocket.presence.PresenceConnection;
import com.voice.websocket.presence.PresenceConnections;
import com.voice.websocket.presence.PresenceFrame;
import com.voice.websocket.presence.PresenceFrameType;
import com.voice.websocket.presence.PresenceFrames;
import com.voice.websocket.presence.RoomHeartbeat;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;

/**
 * 客户端 ping。续 Redis 心跳并回 pong；拒绝则踢掉这条连接。
 *
 * @author scx
 */
@Component
public class PingFrameHandler implements PresenceFrameHandler {
    /** 在线状态。 */
    @Resource
    private UserPresenceService presence;
    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;
    /** 连接心跳成功后独立处理在房续期。 */
    @Resource
    private RoomHeartbeat roomHeartbeat;
    /** JSON 帧。 */
    @Resource
    private PresenceFrames frames;

    @Override
    public PresenceFrameType type() {
        return PresenceFrameType.PING;
    }

    @Override
    @SuppressWarnings("PMD.CloseResource")
    public void handle(WebSocketSession session, PresenceConnection connection, PresenceFrame frame)
            throws IOException {
        PresenceHeartbeatResult beat = presence.heartbeat(connection.userId(), connection.sessionId(),
                connection.connectionId());
        if (!beat.accepted()) {
            // 会话或连接已失效。拒绝这次心跳并踢掉，不能把人拉回在线。
            connections.reject(connection, PresenceKickNotice.UNAUTHORIZED, CloseStatus.POLICY_VIOLATION);
            return;
        }
        // 本机清理看这条到期时间。不刷新的话，下一次扫描会把还活着的连接关掉。
        connection.expireAt(beat.expireAt());
        if (session.isOpen()) {
            // 连接已在关闭时再写会抛异常。pong 丢了，下一次心跳还会来。
            session.sendMessage(new TextMessage(frames.pong(beat.expireAt())));
            // 先完成连接应答，房间续期不阻塞本次 pong。
            roomHeartbeat.renew(connection);
        }
    }
}
