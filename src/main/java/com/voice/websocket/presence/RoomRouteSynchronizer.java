package com.voice.websocket.presence;

import com.voice.infrastructure.redis.RoomRedisKeys;
import org.redisson.api.RFuture;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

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
        long sequence = connection.nextRoute();
        Map<String, String> state = redis.<String, String>getMap(RoomRedisKeys.user(connection.userId()))
                .getAll(Set.of("room", "login", "joined"));
        registry.bind(connection, state, sequence);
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
        tickets.forEach((connection, ticket) ->
                registry.bind(connection, states.get(connection.userId()).toCompletableFuture().join(), ticket));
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
            restoreAll();
            current.complete(null);
        } catch (RuntimeException ex) {
            current.completeExceptionally(ex);
            throw ex;
        } finally {
            repairs.remove(room, current);
        }
    }
}
