package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.voice.common.text.JsonUtils;
import com.voice.infrastructure.redis.RoomRedisKeys;
import com.voice.user.service.UserPresenceService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 房间事件每次只订阅一帧，按本机已确认的登录连接分发。
 *
 * @author scx
 */
@Component
public class PresenceRoomListener {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceRoomListener.class);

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
                synchronizer.restoreAll();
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
    }

    /** 先更新成员再推送，离开的连接不再收到该房间消息。 */
    void onMessage(String payload) {
        try {
            // 只读取路由字段，转发时保留发布端的原始 JSON 文本。
            var frame = JsonUtils.readRequired(json, payload, ObjectNode.class);
            String room = frame.path("roomNo").asText();
            String event = frame.path("eventType").asText();
            String user = frame.path("data").path("userId").asText();
            long version = frame.path("version").asLong();
            if (!room.matches("[0-9]{7}") || registry.outdated(room, version)) {
                return;
            }
            boolean closed = "ROOM_DISSOLVED".equals(event);
            if (!closed && registry.hasGap(room, version)) {
                synchronizer.refresh(room);
            }
            if ("ROOM_MEMBER_JOINED".equals(event) || "ROOM_MEMBER_LEFT".equals(event)) {
                synchronizer.restoreAccount(user);
            }
            broadcast(room, version, payload, closed);
        } catch (RuntimeException ex) {
            LOG.warn("房间通知处理失败 type={}", ex.getClass().getSimpleName());
        }
    }

    /** 解散通知送达原成员后释放索引。 */
    private void broadcast(String room, long version, String payload, boolean closed) {
        for (PresenceConnection member : registry.recipients(room, version)) {
            if (!registry.contains(room, member)) {
                continue;
            }
            connections.send(member, payload);
            if (closed) {
                registry.detach(room, member);
            }
        }
    }
}
