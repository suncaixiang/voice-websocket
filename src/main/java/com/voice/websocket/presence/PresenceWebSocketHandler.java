package com.voice.websocket.presence;

import com.voice.common.error.BizException;
import com.voice.infrastructure.config.VoiceProperties;
import com.voice.user.model.PresenceConnectResult;
import com.voice.user.model.PresenceKickNotice;
import com.voice.user.service.UserPresenceService;
import com.voice.websocket.presence.handler.PresenceFrameDispatcher;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;

/**
 * 在线长连接。握手和断线在这里，入站帧交给 {@link PresenceFrameDispatcher}。
 *
 * @author scx
 */
@Component
public class PresenceWebSocketHandler extends TextWebSocketHandler {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceWebSocketHandler.class);

    /** 在线状态。 */
    @Resource
    private UserPresenceService presence;
    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;
    /** 断线重连后恢复本机房间路由。 */
    @Resource
    private RoomRouteSynchronizer rooms;
    /** JSON 帧。 */
    @Resource
    private PresenceFrames frames;
    /** 按 type 分发入站帧。 */
    @Resource
    private PresenceFrameDispatcher dispatcher;
    /** 本机实例号。 */
    @Resource
    private PresenceInstance instance;
    /** 重连后补发当前登录账号的受理回执。 */
    @Resource
    private ReportReceiptHandler receipts;
    /** 心跳间隔。 */
    @Resource
    private VoiceProperties properties;

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        String userId = (String) session.getAttributes().get(PresenceHandshakeInterceptor.ACCOUNT_ID);
        String sessionId = (String) session.getAttributes().get(PresenceHandshakeInterceptor.SESSION_ID);
        if (userId == null || userId.isBlank() || sessionId == null || sessionId.isBlank()) {
            // 没经过握手写入的连接不能登记。否则 Redis 会出现没有登录会话的成员。
            session.close(CloseStatus.POLICY_VIOLATION);
            return;
        }
        try {
            PresenceConnectResult connected = presence.connect(userId, sessionId, instance.id());
            PresenceConnection connection = new PresenceConnection(connected.connectionId(), userId, sessionId,
                    connected.expireAt());
            connections.add(connection, session);
            connections.send(connection, frames.hello(connected.connectionId(), heartbeatSeconds(), connected.expireAt()));
            rooms.restore(connection);
            receipts.resume(connection);
        } catch (BizException ex) {
            // 会话失效或被顶掉时 connect 会拒绝。先发 kick，客户端不要自动重连。
            kickAndClose(session, PresenceKickNotice.UNAUTHORIZED, CloseStatus.POLICY_VIOLATION);
        }
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        PresenceConnection connection = connections.get(session);
        if (connection == null) {
            // 登记已经摘掉还收到帧，多半是关闭窗口里的迟到消息，不能再进业务。
            session.close(CloseStatus.POLICY_VIOLATION);
            return;
        }
        // 连接由登记表统一关闭，请求处理结束时仍要复用。
        connections.dispatch(connection, dispatcher, frames.read(message.getPayload()));
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        PresenceConnection connection = connections.detach(session);
        if (connection == null) {
            // 踢人、过期和关机在关 socket 前已经摘掉登记。回调里再查不到，避免把同一次断开做两遍。
            return;
        }
        try {
            presence.disconnect(connection.userId(), connection.sessionId(), connection.connectionId());
        } catch (RuntimeException ex) {
            // socket 已经关了。Redis 失败只记日志，不能再抛回容器。
            LOG.error("presence disconnect failed", ex);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        // 传输已坏，先摘本机登记和 Redis，再尝试关掉还开着的 socket。
        afterConnectionClosed(session, CloseStatus.SERVER_ERROR);
        try {
            // 对端可能已经断开。还开着才关，避免对已关闭的 socket 再关一次。
            if (session.isOpen()) {
                session.close(CloseStatus.SERVER_ERROR);
            }
        } catch (IOException ex) {
            // 关失败只记日志。登记已经摘了，不能再抛进容器。
            LOG.warn("presence error close failed");
        }
    }

    /** 在连接关闭前告知客户端拒绝原因，便于决定是否重连。 */
    private void kickAndClose(WebSocketSession session, String reason, CloseStatus status) throws IOException {
        if (session.isOpen()) {
            // 关了之后原因帧发不出去。连接可能在拒绝前已被对端关掉。
            session.sendMessage(new TextMessage(frames.kick(reason)));
            session.close(status);
        }
    }

    /** 返回握手下发的心跳秒数，缺省为 30 秒，最短 1 秒。 */
    private int heartbeatSeconds() {
        if (properties.getPresence().getHeartbeatInterval() == null) {
            // 没配间隔时按 30 秒下发，避免 hello 里给出空或 0，客户端不知道何时 ping。
            return 30;
        }
        long seconds = properties.getPresence().getHeartbeatInterval().toSeconds();
        // 配成不足 1 秒时客户端会立刻连打。至少留 1 秒。
        return seconds < 1 ? 1 : (int) seconds;
    }
}
