package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voice.common.text.JsonUtils;
import com.voice.config.cache.SensitiveWordPublisher;
import com.voice.user.manager.BusinessWorkers;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.StatusListener;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;

/**
 * 订阅词库变更，向本机全部登录连接提示全量同步，和房间路由无关。
 *
 * @author scx
 */
@Component
public class SensitiveWordListener {
    /** 各节点使用同一频道。 */
    @Resource
    private RedissonClient redis;
    /** 本机连接及其发送队列。 */
    @Resource
    private PresenceConnections connections;
    /** 协议帧编码器。 */
    @Resource
    private ObjectMapper json;
    /** 只含事件类型，不透传 Redis 消息或词表。 */
    private TextMessage notification;
    /** 每次通知都触发全量查询，广播期间最多再排一轮。 */
    private final ThreadPoolTaskExecutor worker = BusinessWorkers.bounded("ws-sensitive-words", 1, 1);
    /** 只移除当前实例注册的监听。 */
    private final AtomicReference<Runnable> cancellation = new AtomicReference<>();

    /** 订阅线程只投递任务，重复信号由队列中尚未开始的一轮覆盖。 */
    @PostConstruct
    public void subscribe() {
        worker.setDaemon(true);
        notification = new TextMessage(JsonUtils.write(json, Map.of("type", PresenceFrameType.SENSITIVE_WORDS_CHANGED.wire())));
        worker.initialize();
        var topic = redis.getTopic(SensitiveWordPublisher.CHANNEL);
        int listenerId = topic.addListener(String.class, (channel, ignored) -> refresh());
        int statusId = topic.addListener(new StatusListener() {
            @Override
            public void onSubscribe(String channel) {
                // Redis 不补发断线时的变更。恢复订阅后让仍在线的客户端主动全量刷新。
                refresh();
            }

            @Override
            public void onUnsubscribe(String channel) {
                // 断开期间无法确认词库是否已更新，等订阅恢复再通知。
            }
        });
        cancellation.set(() -> topic.removeListener(listenerId, statusId));
    }

    /** 在独立工作线程获取本机快照，统一投递到已有连接队列。 */
    private void refresh() {
        try {
            worker.execute(() -> connections.broadcast(notification));
        } catch (TaskRejectedException ignored) {
            // 已有一轮全量通知排队或实例正在关闭，不能占用订阅线程同步广播。
        }
    }

    /** 关闭订阅和本机广播执行器。 */
    @PreDestroy
    public void unsubscribe() {
        var cancel = cancellation.getAndSet(null);
        try {
            if (cancel != null) {
                cancel.run();
            }
        } finally {
            worker.shutdown();
        }
    }
}
