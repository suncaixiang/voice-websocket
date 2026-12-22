package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.voice.common.text.JsonUtils;
import com.voice.infrastructure.redis.RoomRedisKeys;
import com.voice.room.enums.RoomEventType;
import com.voice.user.service.UserPresenceService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * 房间事件每次只订阅一帧，按本机已确认的登录连接分发。
 *
 * @author scx
 */
@Component
public class PresenceRoomListener {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceRoomListener.class);

    /** 一个节点固定四条房间队列，慢房间不会占用 Redis 订阅线程。 */
    private final RoomBroadcastWorkers workers = new RoomBroadcastWorkers();
    /** 定时处理缺路由的少量账号，普通用户心跳不参与。 */
    @Resource
    private com.voice.user.manager.FixedDelayJobs jobs;

    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;
    /** 推送频道。 */
    @Resource
    private UserPresenceService presence;

    /** 共用客户端，由容器统一关闭。 */
    @Resource
    private RedissonClient redis;
    /** 以同一快照保存频道和两个监听编号，关闭时只执行一次注销。 */
    private final java.util.concurrent.atomic.AtomicReference<Runnable> cancellation =
            new java.util.concurrent.atomic.AtomicReference<>();

    /** 连接和房间的本地索引，持有待分发的版本。 */
    @Resource
    private RoomRouteRegistry registry;
    /** 单账号恢复与同房并发修复共用入口。 */
    @Resource
    private RoomRouteSynchronizer synchronizer;
    /** 解码事件，不改变客户端收到的原始负载。 */
    @Resource
    private ObjectMapper json;

    /** 与发布端使用同一字符串编码，不额外包装 JSON。 */
    @PostConstruct
    public void subscribe() {
        connections.onRemoval(registry::remove);
        RTopic topic = redis.getTopic(RoomRedisKeys.channel(presence.pushChannel()));
        int listenerId = topic.addListener(String.class, (channel, payload) -> onMessage(payload));
        int statusId = topic.addListener(new org.redisson.api.listener.StatusListener() {
            @Override
            public void onSubscribe(String channel) {
                // Pub/Sub 不回放断线期间的事件，重新核对仍在本机的登录。
                workers.recover(PresenceRoomListener.this::recoverRoutes);
            }

            @Override
            public void onUnsubscribe(String channel) {
                registry.clearVersions();
            }
        });
        cancellation.set(() -> topic.removeListener(listenerId, statusId));
    }

    /** 容器停止时先取消订阅，避免回调继续访问已销毁的连接。 */
    @PreDestroy
    public void unsubscribe() {
        Runnable cancel = cancellation.getAndSet(null);
        if (cancel != null) {
            cancel.run();
        }
        workers.stop();
    }

    /** 订阅恢复后主动通知曾在房和当前在房的连接，即使再无后续消息也能恢复资料或清理旧房。 */
    void recoverRoutes() {
        synchronize(connections.snapshot());
    }

    /** 只给校准涉及的连接补发同步提示，离房时通知原房间。 */
    private void synchronize(List<PresenceConnection> local) {
        if (local.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        int notified = 0;
        var previous = local.stream().map(registry::currentRoom).toList();
        synchronizer.restoreBatch(local);
        for (int i = 0; i < local.size(); i++) {
            var connection = local.get(i);
            String room = registry.currentRoom(connection);
            if (room == null) {
                room = previous.get(i);
            }
            if (room != null && !registry.suspended(connection) && connections.registered(connection)) {
                var frame = json.createObjectNode().put("eventType", RoomEventType.ROOM_SYNC_REQUIRED.name()).put("roomNo", room);
                connections.send(connection, JsonUtils.write(json, frame));
                notified++;
            }
        }
        LOG.debug("房间路由校准 connections={} notified={} elapsedMs={}", local.size(), notified,
                Duration.ofNanos(System.nanoTime() - start).toMillis());
    }

    /** 分别唤醒失败重试和首条入房消息丢失的兜底检查。 */
    @org.springframework.context.event.EventListener(org.springframework.boot.context.event.ApplicationReadyEvent.class)
    public void start() {
        jobs.repeat("route-retry", Duration.ofSeconds(1), workers.recoveryWorker(), () -> synchronize(synchronizer.due()));
        jobs.repeat("route-repair", synchronizer.checkInterval(), workers.recoveryWorker(),
                () -> synchronize(synchronizer.missingRoutes()));
    }

    /** 订阅线程只读取路由字段并投递，所有网络操作均在工作线程中执行。 */
    void onMessage(String payload) {
        try {
            // 只读取路由字段，转发时保留发布端的原始 JSON 文本。
            var frame = JsonUtils.readRequired(json, payload, ObjectNode.class);
            String room = frame.path("roomNo").asText();
            // 新版事件在旧节点上仍按普通帧转发，不触发进退房或解散处理。
            RoomEventType event = RoomEventType.fromName(frame.path("eventType").asText());
            String user = frame.path("data").path("userId").asText();
            long version = frame.path("version").asLong();
            if (room.matches("[0-9]{7}") && version > 0) {
                submit(new Event(room, event, user, version, payload));
            }
        } catch (RuntimeException ex) {
            LOG.warn("房间通知解析失败 type={}", ex.getClass().getSimpleName());
        }
    }

    /**
     * 已提取的路由信息及原始帧。
     *
     * @author scx
     */
    private record Event(
            /** 房间号。 */ String room,
            /** 已识别的帧类型，未知类型保留原始负载。 */ RoomEventType type,
            /** 发生进退房的用户号。 */ String user,
            /** 房间广播版本。 */ long version,
            /** 保留原始协议帧。 */ String payload) {
        /** 只有进房和离房改变用户路由。 */
        boolean membershipChanged() {
            return type == RoomEventType.ROOM_MEMBER_JOINED || type == RoomEventType.ROOM_MEMBER_LEFT;
        }
    }

    /** 满队列不推进版本，普通通知触发校准，解散走独立通道。 */
    private void submit(Event event) {
        try {
            workers.submit(event.room(), () -> deliver(event));
        } catch (TaskRejectedException ex) {
            if (event.type() == RoomEventType.ROOM_DISSOLVED) {
                try {
                    workers.terminate(() -> deliver(event));
                    return;
                } catch (TaskRejectedException saturated) {
                    LOG.warn("解散通知队列繁忙，改用路由校准");
                }
            }
            repair(event);
        }
    }

    /** 同房间按接收顺序处理，重连或缺口时校准当前本机路由。 */
    private void deliver(Event event) {
        String room = event.room();
        if (registry.outdated(room, event.version())) {
            return;
        }
        try {
            boolean closed = event.type() == RoomEventType.ROOM_DISSOLVED;
            if (!closed && registry.hasGap(room, event.version())) {
                synchronizer.refresh(room);
            }
            if (event.membershipChanged()) {
                synchronizer.restoreAccount(event.user());
            }
            broadcast(event, closed);
        } catch (RuntimeException ex) {
            LOG.warn("房间通知处理失败 type={}", ex.getClass().getSimpleName());
            repair(event);
        }
    }

    /** 本机有该房间连接或涉及本机用户时才需要恢复。 */
    private void repair(Event event) {
        var local = new java.util.HashSet<>(registry.localMembers(event.room()));
        if (event.membershipChanged()) {
            local.addAll(connections.account(event.user()));
        }
        if (!local.isEmpty()) {
            synchronizer.defer(local);
        }
    }

    /** 消息字节只生成一次，连接独立扣减字节预算并在真正写出前校验会话。 */
    private void broadcast(Event event, boolean closed) {
        var targets = registry.recipients(event.room(), event.version());
        if (targets.isEmpty()) {
            return;
        }
        TextMessage message = new TextMessage(event.payload().getBytes(StandardCharsets.UTF_8));
        targets.forEach((member, guard) -> {
            if (closed) {
                // 解散帧排入原连接后立即摘路由，出队时只复核连接登记。
                connections.sendWhen(member, message, () -> true);
                registry.detach(event.room(), member);
            } else {
                connections.sendWhen(member, message, guard);
            }
        });
    }
}
