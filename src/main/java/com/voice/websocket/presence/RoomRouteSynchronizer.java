package com.voice.websocket.presence;

import com.voice.room.service.RoomSessionService;
import com.voice.infrastructure.redis.RoomRedisKeys;
import org.redisson.api.BatchOptions;
import org.redisson.api.RFuture;
import org.redisson.api.RedissonClient;
import org.redisson.api.redisnode.RedisNodes;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

/**
 * 从 Redis 恢复本机房间路由，合并同房间修复请求。仅向注册表提交读取结果。
 *
 * @author scx
 */
@Component
class RoomRouteSynchronizer {
    /** 准入缓存缺失时按房间合并回填。 */
    @jakarta.annotation.Resource
    private RoomSessionService sessions;

    /** 日志仅记录批次规模和异常类型。 */
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(RoomRouteSynchronizer.class);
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

    /** 只记录本机失败的账号，成功或断开后移除。 */
    private final Map<String, Retry> retries = new ConcurrentHashMap<>();
    /** 有效期和心跳共同决定临期检测窗口。 */
    @org.springframework.beans.factory.annotation.Value("${voice.room.member-ttl-ms:90000}")
    private long memberTtl = 90000;
    /** 心跳间隔与 hello 使用同一项配置。 */
    @org.springframework.beans.factory.annotation.Value("${voice.presence.heartbeat-interval:30s}")
    private Duration heartbeat = Duration.ofSeconds(30);

    /**
     * 同一账号的多条连接共用下一次重试。
     *
     * @author scx
     */
    private record Retry(
            /** 本轮已安排的重试次数。 */ int attempts,
            /** 本机下一次重试时间，毫秒。 */ long due) {
    }

    /** 注册表和连接池由本机全部恢复入口共享。 */
    RoomRouteSynchronizer(PresenceConnections connections, RoomRouteRegistry registry, RedissonClient redis) {
        this.connections = connections;
        this.registry = registry;
        this.redis = redis;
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
        Map<PresenceConnection, Long> tickets = new ConcurrentHashMap<>();
        Map<String, Retry> pending = new ConcurrentHashMap<>();
        for (String user : users) {
            pending.computeIfAbsent(user, retries::get);
            groups.get(user).forEach(connection -> tickets.put(connection, connection.nextRoute()));
        }
        try {
            Set<String> moving = new HashSet<>();
            var verified = load(users, moving);
            tickets.forEach((connection, ticket) -> {
                if (moving.contains(connection.userId())) {
                    // 只有连续切房的账号需要重试，其他账号仍可正常绑定。
                    registry.suspend(connection, ticket);
                } else {
                    registry.bind(connection, verified.getOrDefault(connection.userId(), Map.of()), ticket);
                }
            });
            moving.forEach(this::retry);
            // 较早发起的读取不能删掉并发失败后新登记的重试。
            pending.forEach(retries::remove);
        } catch (RuntimeException ex) {
            // 本批状态不明，不能当成已退出，也不能阻碍下一个独立批次。
            tickets.forEach(registry::suspend);
            users.forEach(this::retry);
            LOG.warn("房间路由读取失败 count={} type={}",
                    users.size(), ex.getClass().getSimpleName());
        }
    }

    /** 先定位当前房间，再复核会话。两次之间切房时按新房间重读一次。 */
    private Map<String, Map<String, String>> load(List<String> users, Set<String> moved) {
        var batch = redis.createBatch();
        Map<String, RFuture<Map<String, String>>> states = new ConcurrentHashMap<>();
        for (String user : users) {
            states.put(user, batch.<String, String>getMap(RoomRedisKeys.user(user))
                    .getAllAsync(Set.of("room", "login", "joined", "sid")));
        }
        batch.execute();
        Map<String, Map<String, String>> verified = verifiedRooms(states, moved);
        if (!moved.isEmpty()) {
            states.keySet().retainAll(moved);
            moved.clear();
            verified.putAll(verifiedRooms(states, moved));
        }
        return verified;
    }

    /** 按当前房间复核登录、关闭标记和心跳，分批恢复时不把已切房连接挂回旧房间。 */
    private Map<String, Map<String, String>> verifiedRooms(Map<String, RFuture<Map<String, String>>> states, Set<String> moved) {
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
        Map<String, RFuture<List<String>>> admission = new ConcurrentHashMap<>();
        Map<String, RFuture<Boolean>> closed = new ConcurrentHashMap<>();
        Map<String, RFuture<Double>> deadlines = new ConcurrentHashMap<>();
        var beats = batch.<String>getScoredSortedSet(RoomRedisKeys.HEARTBEAT);
        candidates.forEach((user, room) -> {
            closed.computeIfAbsent(room, id -> batch.getBucket(RoomRedisKeys.closed(id)).isExistsAsync());
            admission.put(user, batch.<String>getSet(RoomRedisKeys.blacklist(room))
                    .containsEachAsync(List.of("ready", user, RoomRedisKeys.ownerBlock(user))));
            deadlines.put(user, beats.getScoreAsync(user));
            states.put(user, batch.<String, String>getMap(RoomRedisKeys.user(user))
                    .getAllAsync(Set.of("room", "login", "joined", "sid")));
        });
        batch.execute();
        long now = redisTime();
        var unloaded = new java.util.HashSet<String>();
        Map<String, Map<String, String>> verified = new ConcurrentHashMap<>();
        candidates.forEach((user, room) -> {
            Double deadline = deadlines.get(user).join();
            var state = states.get(user).join();
            if (state.containsKey("joined") && !room.equals(state.get("room"))) {
                moved.add(user);
            } else if (state.containsKey("sid") && deadline != null && deadline > now && !closed.get(room).join()) {
                var hits = admission.get(user).join();
                if (!hits.contains("ready")) {
                    // 先回填，沿用切房时的二次原子复核，未知状态禁止恢复路由。
                    unloaded.add(room);
                    moved.add(user);
                } else if (!hits.contains(user) && !hits.contains(RoomRedisKeys.ownerBlock(user))) {
                    verified.put(user, state);
                }
            }
        });
        unloaded.forEach(room -> sessions.warmAdmission(room));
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

    /** 队列拒绝时先暂停可能失效的路由，下一轮只修复这些账号。 */
    void defer(Collection<PresenceConnection> local) {
        for (PresenceConnection connection : local) {
            registry.suspend(connection, connection.nextRoute());
            retries.putIfAbsent(connection.userId(), new Retry(0, System.currentTimeMillis()));
        }
    }

    /** 重试间隔递增且加入少量抖动，避免大量连接同时恢复。 */
    private void retry(String user) {
        retries.compute(user, (ignored, old) -> {
            int attempts = old == null ? 0 : old.attempts();
            if (attempts >= 3) {
                return null;
            }
            long delay = switch (attempts) {
                case 0 -> 1000;
                case 1 -> 3000;
                default -> 10000;
            };
            return new Retry(attempts + 1, System.currentTimeMillis() + delay + ThreadLocalRandom.current().nextInt(250));
        });
    }

    /** 到期时重新查本机登记，不能保存并复用已断开的连接。 */
    List<PresenceConnection> due() {
        List<PresenceConnection> local = new ArrayList<>();
        long now = System.currentTimeMillis();
        retries.forEach((user, retry) -> {
            if (retry.due() <= now) {
                var active = connections.account(user);
                if (active.isEmpty()) {
                    retries.remove(user, retry);
                } else {
                    local.addAll(active);
                }
            }
        });
        return local;
    }

    /** 默认十秒一次，过短的成员有效期下也留出下一次真实心跳时间。 */
    Duration checkInterval() {
        return Duration.ofMillis(Math.max(1000L, Math.min(10000L, (memberTtl - heartbeat.toMillis()) / 6)));
    }

    /** 仅检查临期的房间索引。按偏移取下一批，避免同分账号永远只读第一页。 */
    List<PresenceConnection> missingRoutes() {
        long now = redisTime();
        long interval = checkInterval().toMillis();
        long start = now + Math.min(memberTtl / 2, heartbeat.toMillis() + interval / 2);
        long end = Math.min(now + memberTtl, start + 2 * interval);
        var beats = redis.<String>getScoredSortedSet(RoomRedisKeys.HEARTBEAT);
        Set<PresenceConnection> local = new HashSet<>(registry.suspended());
        int offset = 0;
        Collection<String> users;
        do {
            users = beats.valueRange(start, true, end, true, offset, BATCH_SIZE);
            for (String user : users) {
                connections.account(user).stream().filter(registry::needsRecovery).forEach(local::add);
            }
            offset += users.size();
        } while (users.size() == BATCH_SIZE);
        local.removeIf(connection -> retries.containsKey(connection.userId()));
        LOG.debug("房间临期校准 candidates={} local={}", offset, local.size());
        return List.copyOf(local);
    }

    /** 与写入成员截止时间的 Redis 脚本使用同一时钟。 */
    private long redisTime() {
        var time = redis.getRedisNodes(RedisNodes.SINGLE).getInstance().time();
        return time.getSeconds() * 1000L + time.getMicroseconds() / 1000;
    }
}
