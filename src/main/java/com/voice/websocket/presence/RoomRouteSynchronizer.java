package com.voice.websocket.presence;

import com.voice.infrastructure.redis.RoomRedisKeys;
import org.redisson.api.BatchOptions;
import org.redisson.api.RFuture;
import org.redisson.api.RedissonClient;
import org.redisson.api.redisnode.RedisNodes;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 从 Redis 恢复本机房间路由，合并同房间修复请求。仅向注册表提交读取结果。
 *
 * @author scx
 */
@Component
class RoomRouteSynchronizer {
    /** 每条流水线限制账号数，避免重连时堆积过多命令。 */
    private static final int BATCH_SIZE = 200;
    /** 读取本机仍登记的连接。 */
    private final PresenceConnections connections;
    /** 绑定时由注册表核对连接序号和状态。 */
    private final RoomRouteRegistry registry;
    /** 沿用业务数据的字符串编码。 */
    private final RedissonClient redis;
    /** 同房版本缺口共享一次修复，不持有网络调用期间的路由锁。 */
    private final Map<String, CompletableFuture<Void>> repairs = new ConcurrentHashMap<>();

    /** 注册表和连接池由本机全部恢复入口共享。 */
    RoomRouteSynchronizer(PresenceConnections connections, RoomRouteRegistry registry, RedissonClient redis) {
        this.connections = connections;
        this.registry = registry;
        this.redis = redis;
    }

    /** 重订阅可能遗漏进房事件，需核对本机所有登录。 */
    void restoreAll() {
        restoreBatch(connections.snapshot());
    }

    /** 仅核对发生进退房的账号。 */
    void restoreAccount(String user) {
        restoreBatch(connections.account(user));
    }

    /** 重连时只恢复相同登录已经确认的房间。 */
    public void restore(PresenceConnection connection) {
        restoreBatch(List.of(connection));
    }

    /** 只检查本机连接，按账号合并同一用户的多条连接，每批最多 200 个账号。 */
    void restoreBatch(List<PresenceConnection> local) {
        var groups = local.stream().collect(Collectors.groupingBy(PresenceConnection::userId));
        List<String> users = List.copyOf(groups.keySet());
        for (int start = 0; start < users.size(); start += BATCH_SIZE) {
            restoreUsers(groups, users.subList(start, Math.min(start + BATCH_SIZE, users.size())));
        }
    }

    /** 预约序号后再排入同一条 Redis 流水线，所有网络读取都在锁外。 */
    private void restoreUsers(Map<String, List<PresenceConnection>> groups, List<String> users) {
        var batch = redis.createBatch();
        Map<PresenceConnection, Long> tickets = new ConcurrentHashMap<>();
        Map<String, RFuture<Map<String, String>>> states = new ConcurrentHashMap<>();
        for (String user : users) {
            groups.get(user).forEach(connection -> tickets.put(connection, connection.nextRoute()));
            states.put(user, batch.<String, String>getMap(RoomRedisKeys.user(user))
                    .getAllAsync(Set.of("room", "login", "joined")));
        }
        batch.execute();
        Map<String, Map<String, String>> verified = verifiedRooms(states);
        tickets.forEach((connection, ticket) ->
                registry.bind(connection, verified.getOrDefault(connection.userId(), Map.of()), ticket));
    }

    /** 按当前房间复核登录、关闭标记和心跳，分批恢复时不把已切房连接挂回旧房间。 */
    private Map<String, Map<String, String>> verifiedRooms(Map<String, RFuture<Map<String, String>>> states) {
        Map<String, String> candidates = new ConcurrentHashMap<>();
        states.forEach((user, state) -> {
            var fields = state.toCompletableFuture().join();
            if (fields.containsKey("joined") && fields.containsKey("room")) {
                candidates.put(user, fields.get("room"));
            }
        });
        if (candidates.isEmpty()) {
            return Map.of();
        }
        // 首批只用于定位房间。第二批原子重读账号索引，过期、切房或解散一律不恢复。
        var batch = redis.createBatch(BatchOptions.defaults().executionMode(BatchOptions.ExecutionMode.IN_MEMORY_ATOMIC));
        Map<String, RFuture<Boolean>> closed = new ConcurrentHashMap<>();
        Map<String, RFuture<Double>> deadlines = new ConcurrentHashMap<>();
        var beats = batch.<String>getScoredSortedSet(RoomRedisKeys.HEARTBEAT);
        candidates.forEach((user, room) -> {
            closed.computeIfAbsent(room, id -> batch.getBucket(RoomRedisKeys.closed(id)).isExistsAsync());
            deadlines.put(user, beats.getScoreAsync(user));
            states.put(user, batch.<String, String>getMap(RoomRedisKeys.user(user))
                    .getAllAsync(Set.of("room", "login", "joined")));
        });
        batch.execute();
        var time = redis.getRedisNodes(RedisNodes.SINGLE).getInstance().time();
        long now = time.getSeconds() * 1000L + time.getMicroseconds() / 1000;
        Map<String, Map<String, String>> verified = new ConcurrentHashMap<>();
        candidates.forEach((user, room) -> {
            Double deadline = deadlines.get(user).join();
            var state = states.get(user).join();
            if (deadline != null && deadline > now && !closed.get(room).join() && room.equals(state.get("room"))) {
                verified.put(user, state);
            }
        });
        return verified;
    }

    /** 仅合并该房间的旧路由和已确认成员，补齐漏进和漏退的本机连接。 */
    private void restoreRoom(String room) {
        Set<PresenceConnection> local = new HashSet<>(registry.localMembers(room));
        // 按房间成员哈希分批遍历，单次缺帧不再扫描所有本机连接。
        for (String user : redis.<String, String>getMap(RoomRedisKeys.members(room)).keySet(BATCH_SIZE)) {
            local.addAll(connections.account(user));
        }
        restoreBatch(List.copyOf(local));
    }

    /** 同一房间的并发修复等待已在进行的一批，失败后允许重新发起。 */
    void refresh(String room) {
        CompletableFuture<Void> current = new CompletableFuture<>();
        var running = repairs.putIfAbsent(room, current);
        if (running != null) {
            running.join();
            return;
        }
        try {
            restoreRoom(room);
            current.complete(null);
        } catch (RuntimeException ex) {
            current.completeExceptionally(ex);
            throw ex;
        } finally {
            repairs.remove(room, current);
        }
    }
}
