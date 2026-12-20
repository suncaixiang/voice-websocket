package com.voice.websocket.presence;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * 维护本机连接与房间的双向索引及已投递版本。锁内只操作内存状态。
 *
 * @author scx
 */
@Component
class RoomRouteRegistry {
    /** 用于判断连接是否仍由本机持有。 */
    private final PresenceConnections connections;
    /** 只保护本机路由变更，避免锁住网络发送。 */
    private final ReentrantLock routeLock = new ReentrantLock();
    /** 本机有连接的房间，按连接编号索引。 */
    private final Map<String, Set<PresenceConnection>> routes = new ConcurrentHashMap<>();
    /** 反向索引保证换房时摘除原路由。 */
    private final Map<String, Membership> reverse = new ConcurrentHashMap<>();

    /**
     * 同一连接重新加入同一房间时，旧队列中的帧不能跨越房间会话。
     *
     * @author scx
     */
    private record Membership(
            /** 成员所在房间。 */ String room,
            /** 本次进房会话标识。 */ String sessionId) {
    }

    /** 保留入队时的成员身份，出队不访问 Redis。 */
    BooleanSupplier guard(String room, PresenceConnection member) {
        Membership original = reverse.get(member.connectionId());
        return () -> original != null && room.equals(original.room())
                && !uncertain.contains(member) && original.equals(reverse.get(member.connectionId()));
    }
    /** 读取失败的连接暂时不接收普通房间帧，下次确认身份后恢复。 */
    private final Set<PresenceConnection> uncertain = ConcurrentHashMap.newKeySet();

    /** 失败回调也受读取序号约束，不能冻结更新的会话。 */
    void suspend(PresenceConnection member, long ticket) {
        routeLock.lock();
        try {
            if (member.currentRoute(ticket) && connections.registered(member)) {
                uncertain.add(member);
            }
        } finally {
            routeLock.unlock();
        }
    }

    /** 暂停期间不给客户端发送基于旧状态的同步提示。 */
    boolean suspended(PresenceConnection connection) {
        return uncertain.contains(connection);
    }

    /** 用有限重试后仍待确认的本机连接兜底，正常续期的路由可能一直不在临期窗口。 */
    Set<PresenceConnection> suspended() {
        return Set.copyOf(uncertain);
    }

    /** 校准只处理缺少路由或上次无法确认的连接。 */
    boolean needsRecovery(PresenceConnection member) {
        return currentRoom(member) == null || suspended(member);
    }

    /** 仅跟踪本机房间版本，漏帧后重新校准成员。 */
    private final Map<String, Long> versions = new ConcurrentHashMap<>();

    /** 路由只绑定已经登记且尚未移除的连接。 */
    RoomRouteRegistry(PresenceConnections connections) {
        this.connections = connections;
    }

    /** 取消订阅后不再沿用上次订阅的事件进度。 */
    void clearVersions() {
        versions.clear();
    }

    /** 已发送或过期的帧无需重新同步成员。 */
    boolean outdated(String room, long version) {
        return version <= versions.getOrDefault(room, 0L);
    }

    /** 本机已有成员时才按版本缺口发起补偿。 */
    boolean hasGap(String room, long version) {
        return routes.containsKey(room) && version > versions.getOrDefault(room, 0L) + 1;
    }

    /** 复制本机该房间已登记的连接，包含可能漏掉退房事件的连接。 */
    Set<PresenceConnection> localMembers(String room) {
        return Set.copyOf(routes.getOrDefault(room, Set.of()));
    }

    /** 只读已确认的本机路由，未进房时无需查询 Redis。 */
    String currentRoom(PresenceConnection connection) {
        Membership membership = reverse.get(connection.connectionId());
        return membership == null ? null : membership.room();
    }

    /** 发送前再次排除已经切房的连接。 */
    boolean contains(String room, PresenceConnection member) {
        return room.equals(currentRoom(member));
    }

    /** 同步维护两个方向的路由，网络发送不占用索引锁。 */
    void bind(PresenceConnection connection, Map<String, String> state, long sequence) {
        routeLock.lock();
        try {
            if (!connection.currentRoute(sequence) || !connections.registered(connection)) {
                return;
            }
            uncertain.remove(connection);
            String room = confirmedRoom(connection, state);
            Membership next = room == null ? null : new Membership(room, state.get("sid"));
            if (java.util.Objects.equals(reverse.get(connection.connectionId()), next)) {
                return;
            }
            unlink(connection);
            if (room != null) {
                routes.computeIfAbsent(room, ignored -> ConcurrentHashMap.newKeySet()).add(connection);
                reverse.put(connection.connectionId(), next);
            }
        } finally {
            routeLock.unlock();
        }
    }

    /** 未确认的用户或其他登录的连接不参与推送。 */
    private static String confirmedRoom(PresenceConnection connection, Map<String, String> state) {
        if (!state.containsKey("joined") || !connection.sessionId().equals(state.get("login"))) {
            return null;
        }
        return state.get("room");
    }

    /** 最后一条连接离开后释放房间版本。 */
    void remove(PresenceConnection connection) {
        routeLock.lock();
        try {
            connection.nextRoute();
            unlink(connection);
        } finally {
            routeLock.unlock();
        }
    }

    /** 调用方持有路由锁，移除旧房间时保留新读取的序号。 */
    private void unlink(PresenceConnection connection) {
        uncertain.remove(connection);
        Membership old = reverse.remove(connection.connectionId());
        if (old != null) {
            String room = old.room();
            Set<PresenceConnection> members = routes.get(room);
            members.remove(connection);
            if (members.isEmpty()) {
                routes.remove(room);
                versions.remove(room);
            }
        }
    }

    /** 发布前固定一个本机快照，慢连接不会阻塞其他房间登记。 */
    Map<PresenceConnection, BooleanSupplier> recipients(String room, long version) {
        routeLock.lock();
        try {
            Set<PresenceConnection> members = routes.get(room);
            if (members == null || version <= versions.getOrDefault(room, 0L)) {
                return Map.of();
            }
            // 身份和收件人必须同时固定。解锁后再取 guard 可能读到同一连接新加入的会话。
            Map<PresenceConnection, BooleanSupplier> targets = LinkedHashMap.newLinkedHashMap(members.size());
            members.forEach(member -> targets.put(member, guard(room, member)));
            versions.put(room, version);
            return targets;
        } finally {
            routeLock.unlock();
        }
    }

    /** 解散任务不得摘除已切换到其他房间的路由。 */
    void detach(String room, PresenceConnection member) {
        routeLock.lock();
        try {
            if (contains(room, member)) {
                member.nextRoute();
                unlink(member);
            }
        } finally {
            routeLock.unlock();
        }
    }
}
