package com.voice.websocket.presence;

import org.springframework.web.socket.WebSocketSession;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * 统一维护本机连接、底层 socket 和用户索引，登记与摘除在同一临界区完成。
 *
 * @author scx
 */
final class PresenceConnectionIndex {
    /** 仅保护多索引更新和稳定的账号快照，锁内不调用路由或发送操作。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 最后发布和最先移除的主索引，广播写出前可以直接复核。 */
    private final ConcurrentHashMap<String, Entry> byId = new ConcurrentHashMap<>();
    /** socket 编号定位断开回调，另行核对原 socket 身份。 */
    private final Map<String, Entry> bySession = new ConcurrentHashMap<>();
    /** 仅在变更连接和获取单个账号快照时访问。 */
    private final Map<String, Set<PresenceConnection>> byUser = new ConcurrentHashMap<>();

    /**
     * 同一条登记持有连接身份和唯一串行发送队列。
     *
     * @author scx
     */
    record Entry(PresenceConnection connection, QueuedSocket socket, String socketId) {
    }

    /** 准备好各个关联后才允许发送。 */
    void add(Entry entry) {
        lock.lock();
        try {
            var connection = entry.connection();
            bySession.put(entry.socketId(), entry);
            byUser.computeIfAbsent(connection.userId(), ignored -> new HashSet<>()).add(connection);
            byId.put(connection.connectionId(), entry);
        } finally {
            lock.unlock();
        }
    }

    /** 旧连接快照不能借用新的发送队列。 */
    Entry find(PresenceConnection connection) {
        Entry entry = byId.get(connection.connectionId());
        return entry != null && entry.connection().equals(connection) ? entry : null;
    }

    /** 同一编号的迟到回调只能命中原始 socket。 */
    Entry find(WebSocketSession session) {
        if (session == null) {
            return null;
        }
        Entry entry = bySession.get(session.getId());
        if (entry == null || !entry.socket().getDelegate().equals(session)) {
            return null;
        }
        return find(entry.connection());
    }

    /** 只返回当前账号的不可变副本，调用者在锁外迭代。 */
    List<PresenceConnection> account(String userId) {
        lock.lock();
        try {
            return List.copyOf(byUser.getOrDefault(userId, Set.of()));
        } finally {
            lock.unlock();
        }
    }

    /** 过期清理和停机使用快照，实际摘除时再次核对身份。 */
    List<PresenceConnection> snapshot() {
        return byId.values().stream().map(Entry::connection).toList();
    }

    /** 按连接编号主动移除。 */
    Entry remove(String connectionId) {
        return removeCurrent(() -> byId.get(connectionId));
    }

    /** 断开可能发生在登记期间，按 socket 定位时也要等关联索引发布完成。 */
    Entry remove(WebSocketSession session) {
        return removeCurrent(() -> find(session));
    }

    /** 主动关闭时仍须持有选中时的连接，迟到快照不影响后来者。 */
    Entry remove(PresenceConnection connection) {
        return removeCurrent(() -> find(connection));
    }

    /** 在登记使用的同一临界区定位和摘除，成功者在锁外负责后续关闭。 */
    private Entry removeCurrent(Supplier<Entry> lookup) {
        lock.lock();
        try {
            Entry entry = lookup.get();
            if (entry == null) {
                return null;
            }
            var connection = entry.connection();
            byId.remove(connection.connectionId());
            bySession.remove(entry.socketId(), entry);
            var entries = byUser.get(connection.userId());
            entries.remove(connection);
            if (entries.isEmpty()) {
                byUser.remove(connection.userId());
            }
            return entry;
        } finally {
            lock.unlock();
        }
    }
}
