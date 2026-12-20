package com.voice.websocket.presence;

import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

/**
 * 管理本机写线程，普通帧在写出前复核连接，终止帧只投递到已摘除的旧队列。
 *
 * @author scx
 */
final class PresenceSender {
    /** 仅本机连接共享一组有界写线程。 */
    private final SocketWriters writers = new SocketWriters();
    /** 连接索引。 */
    private final PresenceConnectionIndex index;

    /** 复用连接生命周期管理的本机索引。 */
    PresenceSender(PresenceConnectionIndex index) {
        this.index = index;
    }

    /** 同一连接的协议应答和推送使用同一个队列。 */
    QueuedSocket queue(PresenceConnection connection, WebSocketSession session, int timeout, int buffer) {
        return new QueuedSocket(session, writers, timeout, buffer, () -> index.find(connection) != null);
    }

    /** 只对当前连接投递，写线程再次检查原登记以及房间归属。 */
    void sendWhen(PresenceConnection connection, TextMessage message, java.util.function.BooleanSupplier valid) {
        var entry = index.find(connection);
        if (entry != null) {
            entry.socket().offer(message, () -> entry.equals(index.find(connection)) && valid.getAsBoolean(), null);
        }
    }

    /** 摘除后只允许原连接发送最后一帧。 */
    void terminate(PresenceConnectionIndex.Entry entry, String payload, CloseStatus status) {
        entry.socket().offer(new TextMessage(payload), () -> true, status);
    }

    /** 本机连接清理结束后释放写线程。 */
    void stop() {
        writers.stop();
    }
}
