package com.voice.websocket.presence;

import com.voice.websocket.presence.handler.PresenceFrameDispatcher;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import java.util.Set;
import com.voice.user.model.PresenceKickNotice;
import com.voice.user.service.UserPresenceService;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本机 WebSocket 连接。踢人和关机只动这里登记过的 socket。
 *
 * @author scx
 */
@SuppressWarnings("PMD.CloseResource")
@Component
public class PresenceConnections {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceConnections.class);
    /** 连接编号到本机连接。 */
    private final ConcurrentHashMap<String, PresenceConnection> byId = new ConcurrentHashMap<>();
    /** socket 主键到连接编号。 */
    private final ConcurrentHashMap<String, String> bySession = new ConcurrentHashMap<>();
    /** 连接编号到底层 socket。 */
    private final ConcurrentHashMap<String, WebSocketSession> sockets = new ConcurrentHashMap<>();

    /** JSON 帧。 */
    @Resource
    private PresenceFrames frames;
    /** 连接移除时通知路由清理，避免房间一直保留断线账号。 */
    private final java.util.concurrent.atomic.AtomicReference<java.util.function.Consumer<PresenceConnection>> removal =
            new java.util.concurrent.atomic.AtomicReference<>(ignored -> { });

    /** 路由与连接生命周期保持一致。 */
    void onRemoval(java.util.function.Consumer<PresenceConnection> listener) {
        removal.set(listener);
    }

    /** 账号维度索引，单推和踢人只访问目标连接。 */
    private final ConcurrentHashMap<String, Set<PresenceConnection>> byUser = new ConcurrentHashMap<>();
    /** 单连接发送超时，毫秒。 */
    @org.springframework.beans.factory.annotation.Value("${voice.ws.send-timeout-ms:10000}")
    private int timeout = 10000;
    /** 单连接最多缓存的待发送字节数。 */
    @org.springframework.beans.factory.annotation.Value("${voice.ws.buffer-bytes:524288}")
    private int buffer = 524288;

    /**
     * 握手成功后登记。
     *
     * @param connection 本机连接
     * @param session    底层 socket
     */
    public void add(PresenceConnection connection, WebSocketSession session) {
        byId.put(connection.connectionId(), connection);
        bySession.put(session.getId(), connection.connectionId());
        // hello、pong、业务推送和踢人共用一个串行发送队列。
        sockets.put(connection.connectionId(), new ConcurrentWebSocketSessionDecorator(session, timeout, buffer));
        byUser.compute(connection.userId(), (user, current) -> {
            Set<PresenceConnection> entries = current == null ? ConcurrentHashMap.newKeySet() : current;
            entries.add(connection);
            return entries;
        });
    }

    /** 断开时先移除连接登记，禁止迟到快照在 socket 释放前重新绑定。 */
    boolean registered(PresenceConnection connection) {
        return connection.equals(byId.get(connection.connectionId())) && socket(connection) != null;
    }

    /** 已摘除的连接不再接收入站应答。 */
    public WebSocketSession socket(PresenceConnection connection) {
        return sockets.get(connection.connectionId());
    }

    /** 所有出站消息复用登记时的发送队列，已移除的连接不再发应答。 */
    void dispatch(PresenceConnection connection, PresenceFrameDispatcher dispatcher, PresenceFrame frame)
            throws java.io.IOException {
        WebSocketSession target = socket(connection);
        if (target != null) {
            dispatcher.dispatch(target, connection, frame);
        }
    }

    /** 只返回本机目标账号连接的快照。 */
    List<PresenceConnection> account(String userId) {
        return List.copyOf(byUser.getOrDefault(userId, Set.of()));
    }

    /**
     * 按 socket 取本机连接。
     */
    public PresenceConnection get(WebSocketSession session) {
        if (session == null) {
            // 传输错误可能拿不到 socket，不能当成已登记连接去断 Redis。
            return null;
        }
        String connectionId = bySession.get(session.getId());
        if (connectionId == null) {
            // 关闭前已经摘过登记。再查到就会把同一次断开做两遍。
            return null;
        }
        return byId.get(connectionId);
    }

    /**
     * 去掉一条本机登记。不断 Redis。
     */
    public void remove(String connectionId) {
        // 先摘编号。关闭回调再按 socket 查时这条已经不算在线，避免重复断 Redis。
        PresenceConnection removed = byId.remove(connectionId);
        if (removed != null) {
            removal.get().accept(removed);
            byUser.computeIfPresent(removed.userId(), (user, entries) -> {
                entries.remove(removed);
                return entries.isEmpty() ? null : entries;
            });
        }
        WebSocketSession session = sockets.remove(connectionId);
        if (session != null) {
            // 反向索引只在 socket 还在时才有。已被别的路径摘掉就不必再动。
            bySession.remove(session.getId());
        }
    }

    /**
     * 关掉 session 不匹配的本地连接。顶号保留新会话，退出关掉全部。
     *
     * @param notice 踢人通知
     */
    public void kick(PresenceKickNotice notice) {
        if (notice == null) {
            // 解析失败的通知没有账号，不当踢人，避免误关本机连接。
            return;
        }
        // 退出时会话为空。空串对不上任何连接，于是全部关掉；顶号才留新会话。
        String keep = notice.sessionId() == null ? "" : notice.sessionId();
        boolean targeted = notice.reason().startsWith("TARGET_");
        for (PresenceConnection connection : account(notice.userId())) {
            // 新协议精确关闭旧登录，兼容旧协议中指定保留登录的消息。
            if (targeted != keep.equals(connection.sessionId())) {
                continue;
            }
            close(connection, targeted ? notice.reason().substring(7) : notice.reason(), CloseStatus.POLICY_VIOLATION);
        }
    }

    /**
     * 关掉本机已过期的 socket。Redis 过期由 Core 清理。
     *
     * @param nowMs 当前 Unix 毫秒，仅用于本机判断
     */
    public void closeExpired(long nowMs) {
        for (PresenceConnection connection : snapshot()) {
            if (connection.expireAt() < nowMs) {
                // 心跳没续上才关本机 socket。Redis 成员由 Core 另清，这里不写在线状态。
                close(connection, PresenceKickNotice.UNAUTHORIZED, CloseStatus.SESSION_NOT_RELIABLE);
            }
        }
    }

    /**
     * 进程关机时逐个断开本实例连接。
     *
     * @param presence 在线状态
     */
    public void disconnectAll(UserPresenceService presence) {
        for (PresenceConnection connection : snapshot()) {
            try {
                // 在线状态在 Redis。关机不摘的话，别的实例还会把人当成在线。
                presence.disconnect(connection.userId(), connection.sessionId(), connection.connectionId());
            } catch (RuntimeException ex) {
                // 摘失败也要继续关 socket，否则进程停不干净。
                LOG.error("presence disconnect on shutdown failed", ex);
            }
            // 关码表示服务端离开。kick 仍发未授权，客户端不要拿旧连接自动重连。
            close(connection, PresenceKickNotice.UNAUTHORIZED, CloseStatus.GOING_AWAY);
        }
    }

    /**
     * 本机当前登记的连接。
     */
    public List<PresenceConnection> snapshot() {
        // 踢人和关闭会改映射。遍历副本，避免边关边迭代。
        return new ArrayList<>(byId.values());
    }

    /**
     * 把一帧发给该账号在本机的全部连接。不关连接，不改 presence TTL。
     *
     * @param userId  8 位用户号
     * @param payload 出站 JSON
     */
    public void sendToAccount(String userId, String payload) {
        if (payload == null || payload.isBlank()) {
            // 空帧没有业务内容，发给客户端只会被当成坏消息。
            return;
        }
        for (PresenceConnection connection : account(userId)) {
            send(connection, payload);
        }
    }

    /**
     * 心跳或业务拒绝后关掉这条本地连接，并下发 kick。
     *
     * @param connection 要关掉的连接
     * @param reason     kick 原因
     * @param status     关闭码
     */
    public void reject(PresenceConnection connection, String reason, CloseStatus status) {
        close(connection, reason, status);
    }

    /** 向本机仍打开的连接推送，单次失败不改变在线状态。 */
    void send(PresenceConnection connection, String payload) {
        WebSocketSession session = sockets.get(connection.connectionId());
        if (session == null || !session.isOpen()) {
            // 连接正在关闭时再写会抛异常。推送不改在线状态，丢掉这一帧即可。
            return;
        }
        try {
            session.sendMessage(new TextMessage(payload));
        } catch (org.springframework.web.socket.handler.SessionLimitExceededException ex) {
            // 已经超过缓冲或时间限制的连接不能继续入队，由关闭回调释放在线状态。
            try {
                session.close(ex.getStatus());
            } catch (IOException failure) {
                LOG.warn("慢连接关闭失败", failure);
            }
        } catch (IOException | RuntimeException ex) {
            // 单条写失败不关连接，避免客户端把推送失败当成被踢。
            LOG.warn("presence push send failed", ex);
        }
    }

    /** 先解除本机登记再关连接，避免关闭回调重复清理。 */
    private void close(PresenceConnection connection, String reason, CloseStatus status) {
        WebSocketSession session = sockets.get(connection.connectionId());
        // 先摘登记再关 socket。关闭回调进来时已经查不到，不会再断一次 Redis。
        remove(connection.connectionId());
        if (session == null) {
            // 编号还在时 socket 可能已被别的路径拿走，没有可关的连接。
            return;
        }
        if (session.isOpen()) {
            try {
                // 关了之后原因帧发不出去，客户端就不知道不要自动重连。
                session.sendMessage(new TextMessage(frames.kick(reason)));
            } catch (IOException | RuntimeException ex) {
                // 原因帧失败也要关，否则这条连接还挂在本机。
                LOG.warn("presence kick send failed", ex);
            }
        }
        try {
            session.close(status);
        } catch (IOException ex) {
            // 对端已断时 close 会失败。登记已经摘了，不必再抛。
            LOG.warn("presence close failed", ex);
        }
    }
}
