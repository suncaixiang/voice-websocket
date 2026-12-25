package com.voice.websocket.presence;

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

import java.util.List;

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

    /** 连接和发送队列在同一条登记中发布。 */
    private final PresenceConnectionIndex index = new PresenceConnectionIndex();
    /** 登记后所有帧都经本机写线程发送。 */
    private final PresenceSender sender = new PresenceSender(index);

    /** 连接清理完成后关闭工作线程。 */
    @jakarta.annotation.PreDestroy
    void stop() {
        sender.stop();
    }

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
        var queue = sender.queue(connection, session, timeout, buffer);
        index.add(new PresenceConnectionIndex.Entry(connection, queue, session.getId()));
    }

    /** 断开时先移除连接登记，禁止迟到快照在 socket 释放前重新绑定。 */
    boolean registered(PresenceConnection connection) {
        return index.find(connection) != null;
    }

    /** 已摘除的连接不再接收入站应答。 */
    public WebSocketSession socket(PresenceConnection connection) {
        var entry = index.find(connection);
        return entry == null ? null : entry.socket();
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
        return index.account(userId);
    }

    /**
     * 按 socket 取本机连接。
     */
    public PresenceConnection get(WebSocketSession session) {
        var entry = index.find(session);
        return entry == null ? null : entry.connection();
    }

    /**
     * 去掉一条本机登记。不断 Redis。
     */
    public void remove(String connectionId) {
        discard(index.remove(connectionId));
    }

    /** 回调可能与主动关闭并发，只有成功摘除者负责全站断开。 */
    PresenceConnection detach(WebSocketSession session) {
        return discard(index.remove(session));
    }

    /** 底层连接已断开，仅清理路由和待发送队列。 */
    private PresenceConnection discard(PresenceConnectionIndex.Entry entry) {
        if (entry == null) {
            return null;
        }
        entry.socket().discard();
        removal.get().accept(entry.connection());
        return entry.connection();
    }

    /** 先取得唯一关闭权，再在索引锁外通知路由表。 */
    private PresenceConnectionIndex.Entry claim(PresenceConnection connection) {
        var entry = index.remove(connection);
        if (entry != null) {
            removal.get().accept(connection);
        }
        return entry;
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
            var entry = claim(connection);
            if (entry == null) {
                continue;
            }
            try {
                // 在线状态在 Redis。关机不摘的话，别的实例还会把人当成在线。
                presence.disconnect(connection.userId(), connection.sessionId(), connection.connectionId());
            } catch (RuntimeException ex) {
                // 摘失败也要继续关 socket，否则进程停不干净。
                LOG.error("presence disconnect on shutdown failed", ex);
            }
            // 关码表示服务端离开。kick 仍发未授权，客户端不要拿旧连接自动重连。
            sender.terminate(entry, frames.kick(PresenceKickNotice.UNAUTHORIZED), CloseStatus.GOING_AWAY);
        }
    }

    /**
     * 本机当前登记的连接。
     */
    public List<PresenceConnection> snapshot() {
        return index.snapshot();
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

    /** 复用同一帧向本机全部登录连接广播，写出前仍由发送队列核对连接登记。 */
    void broadcast(TextMessage message) {
        for (var connection : snapshot()) {
            sendWhen(connection, message, () -> true);
        }
    }

    /** 通用帧仅发送给当前登录对应的连接。 */
    void send(PresenceConnection connection, String payload) {
        sendWhen(connection, new TextMessage(payload), () -> true);
    }

    /** 房间帧入队后仍可能切房，写出前由路由表复核原会话。 */
    void sendWhen(PresenceConnection connection, TextMessage message, java.util.function.BooleanSupplier valid) {
        sender.sendWhen(connection, message, valid);
    }

    /** 只向已取得关闭权的旧连接投递终止帧。 */
    private void close(PresenceConnection connection, String reason, CloseStatus status) {
        var entry = claim(connection);
        if (entry != null) {
            sender.terminate(entry, frames.kick(reason), status);
        }
    }
}
