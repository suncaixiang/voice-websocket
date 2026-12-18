package com.voice.websocket.presence;

import com.voice.user.model.PresenceKickNotice;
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
 * 订阅踢人频道。各实例只关 session 不匹配的本地连接。
 *
 * @author scx
 */
@Component
public class PresenceKickListener {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceKickListener.class);

    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;
    /** 踢人频道。 */
    @Resource
    private UserPresenceService presence;

    /** 共用客户端，由容器统一关闭。 */
    @Resource
    private RedissonClient redis;
    /** 当前实例订阅的频道。 */
    private RTopic topic;
    /** 只移除本组件注册的监听器。 */
    private int listenerId;

    /** 与发布端使用同一字符串编码，不额外包装 JSON。 */
    @PostConstruct
    public void subscribe() {
        topic = redis.getTopic(presence.kickChannel());
        listenerId = topic.addListener(String.class, (channel, payload) -> onMessage(payload));
    }

    /** 容器停止时先取消订阅，避免回调继续访问已销毁的连接。 */
    @PreDestroy
    public void unsubscribe() {
        topic.removeListener(listenerId);
    }

    /** 仅处理协议校验通过的通知。 */
    private void onMessage(String payload) {
        PresenceKickNotice notice = PresenceKickNotice.parse(payload);
        if (notice == null) {
            // 坏载荷没有账号和原因，当成踢人会误关连接。
            LOG.warn("presence kick payload ignored");
            return;
        }
        connections.kick(notice);
    }
}
