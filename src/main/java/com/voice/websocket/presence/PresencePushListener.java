package com.voice.websocket.presence;

import com.voice.user.model.PresencePushNotice;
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
 * 订阅业务推送频道。各实例只给本机连接发帧，不关连接。
 *
 * @author scx
 */
@Component
public class PresencePushListener {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresencePushListener.class);

    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;
    /** 推送频道。 */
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
        topic = redis.getTopic(presence.pushChannel());
        listenerId = topic.addListener(String.class, (channel, payload) -> onMessage(payload));
    }

    /** 容器停止时先取消订阅，避免回调继续访问已销毁的连接。 */
    @PreDestroy
    public void unsubscribe() {
        topic.removeListener(listenerId);
    }

    /** 仅处理协议校验通过的通知。 */
    private void onMessage(String payload) {
        PresencePushNotice notice = PresencePushNotice.parse(payload);
        if (notice == null) {
            // 坏载荷没有目标账号，发给谁都不对。
            LOG.warn("presence push payload ignored");
            return;
        }
        connections.sendToAccount(notice.userId(), notice.frame());
    }
}
