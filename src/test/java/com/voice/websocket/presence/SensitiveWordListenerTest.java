package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voice.config.cache.SensitiveWordPublisher;
import com.voice.infrastructure.config.RedisConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.StatusListener;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证全量刷新信号的跨实例分发、房外连接投递以及恢复订阅。
 *
 * @author scx
 */
class SensitiveWordListenerTest {
    /** 固定协议不携带词表和 Redis 原始消息。 */
    private static final TextMessage FRAME = new TextMessage("{\"type\":\"sensitive_words_changed\"}");

    /** 用两个独立客户端订阅同一真实频道，一次发布应到达两个节点的全部连接。 */
    @Test
    @EnabledIfSystemProperty(named = "voice.test.redis.port", matches = "[0-9]+")
    void broadcastsAcrossNodesWithoutRoomRoutes() throws Exception {
        var properties = new RedisProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(Integer.parseInt(System.getProperty("voice.test.redis.port")));
        var first = new RedisConfig().redissonClient(properties);
        var second = new RedisConfig().redissonClient(properties);
        var local = new PresenceConnections();
        var remote = new PresenceConnections();
        var one = listener(first, local);
        var two = listener(second, remote);
        try {
            one.subscribe();
            two.subscribe();
            WebSocketSession guest = add(local, "10000001");
            WebSocketSession regular = add(local, "10000002");
            WebSocketSession other = add(remote, "10000003");
            first.getTopic(SensitiveWordPublisher.CHANNEL).publish("user:sensitive-words");
            verify(guest, timeout(5000).atLeastOnce()).sendMessage(FRAME);
            verify(regular, timeout(5000).atLeastOnce()).sendMessage(FRAME);
            verify(other, timeout(5000).atLeastOnce()).sendMessage(FRAME);
            one.unsubscribe();
            assertEquals(0, first.getTopic(SensitiveWordPublisher.CHANNEL).countListeners());
            second.getTopic(SensitiveWordPublisher.CHANNEL).publish("user:sensitive-words");
            verify(other, timeout(5000).atLeast(2)).sendMessage(FRAME);
        } finally {
            one.unsubscribe();
            two.unsubscribe();
            local.stop();
            remote.stop();
            first.shutdown();
            second.shutdown();
        }
    }

    /** 独立节点只使用自己的订阅连接和本机连接表。 */
    private static SensitiveWordListener listener(RedissonClient redis, PresenceConnections connections) {
        var listener = new SensitiveWordListener();
        ReflectionTestUtils.setField(listener, "redis", redis);
        ReflectionTestUtils.setField(listener, "connections", connections);
        ReflectionTestUtils.setField(listener, "json", new ObjectMapper());
        return listener;
    }

    /** 添加普通登录连接，无房间和路由信息。 */
    private static WebSocketSession add(PresenceConnections local, String id) {
        var socket = mock(WebSocketSession.class);
        when(socket.getId()).thenReturn(id);
        when(socket.isOpen()).thenReturn(true);
        local.add(new PresenceConnection(id, id, "login", 9000), socket);
        return socket;
    }

    /** 断线期间的变更无法回放，重订阅成功即提示客户端重新加载词表。 */
    @Test
    void refreshesOnResubscribe() {
        var redis = mock(RedissonClient.class);
        var topic = mock(RTopic.class);
        when(redis.getTopic(SensitiveWordPublisher.CHANNEL)).thenReturn(topic);
        var connections = mock(PresenceConnections.class);
        var listener = listener(redis, connections);
        try {
            listener.subscribe();
            var status = ArgumentCaptor.forClass(StatusListener.class);
            verify(topic).addListener(status.capture());
            status.getValue().onSubscribe(SensitiveWordPublisher.CHANNEL);
            verify(connections, timeout(5000)).broadcast(FRAME);
        } finally {
            listener.unsubscribe();
        }
    }
}
