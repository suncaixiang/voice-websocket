package com.voice.websocket.presence;

import com.voice.infrastructure.config.RedisConfig;
import com.voice.infrastructure.redis.RoomRedisKeys;
import com.voice.user.model.PresenceKickNotice;
import com.voice.user.service.UserPresenceService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证真实频道的消息边界和订阅生命周期。
 *
 * @author scx
 */
class PresenceTopicTest {
    /** 两个频道共用客户端，各自注销自己的监听器。 */
    @Test
    @EnabledIfSystemProperty(named = "voice.test.redis.port", matches = "[0-9]+")
    void deliversFramesAndRemovesListeners() {
        RedisProperties properties = new RedisProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(Integer.parseInt(System.getProperty("voice.test.redis.port")));
        var redis = new RedisConfig().redissonClient(properties);
        try {
            PresenceConnections sockets = mock(PresenceConnections.class);
            UserPresenceService presence = mock(UserPresenceService.class);
            String prefix = "it:" + UUID.randomUUID();
            when(presence.kickChannel()).thenReturn(prefix + ":kick");
            when(presence.pushChannel()).thenReturn(prefix + ":push");
            PresenceKickListener kick = new PresenceKickListener();
            PresencePushListener push = new PresencePushListener();
            for (Object listener : List.of(kick, push)) {
                ReflectionTestUtils.setField(listener, "redis", redis);
                ReflectionTestUtils.setField(listener, "connections", sockets);
                ReflectionTestUtils.setField(listener, "presence", presence);
            }
            RoomRouteRegistry routes = new RoomRouteRegistry(sockets);
            RoomRouteSynchronizer synchronizer = new RoomRouteSynchronizer(sockets, routes, redis);
            PresenceRoomListener rooms = new PresenceRoomListener();
            ReflectionTestUtils.setField(rooms, "registry", routes);
            ReflectionTestUtils.setField(rooms, "synchronizer", synchronizer);
            ReflectionTestUtils.setField(rooms, "redis", redis);
            ReflectionTestUtils.setField(rooms, "connections", sockets);
            ReflectionTestUtils.setField(rooms, "presence", presence);
            ReflectionTestUtils.setField(rooms, "json", new com.fasterxml.jackson.databind.ObjectMapper());
            rooms.subscribe();
            PresenceConnection member = new PresenceConnection("c", "01234567", "login", 9000);
            when(sockets.registered(member)).thenReturn(true);
            String key = RoomRedisKeys.user(member.userId());
            var beats = redis.<String>getScoredSortedSet(RoomRedisKeys.HEARTBEAT);
            beats.add(System.currentTimeMillis() + 60000, member.userId());
            var roster = redis.<String, String>getMap(RoomRedisKeys.members("1234567"));
            roster.put(member.userId(), "member");
            redis.getSet(RoomRedisKeys.blacklist("1234567")).add("ready");
            when(sockets.account(member.userId())).thenReturn(List.of(member));
            redis.<String, String>getMap(key).putAll(Map.of("room", "1234567", "login", "login", "joined", "1", "sid", "session"));
            // 同账号多条连接只取一份状态，但只能恢复匹配本次登录的连接。
            PresenceConnection replaced = new PresenceConnection("old", member.userId(), "other", 9000);
            when(sockets.registered(replaced)).thenReturn(true);
            synchronizer.restoreBatch(List.of(member, replaced));
            assertTrue(routes.contains("1234567", member));
            assertFalse(routes.contains("1234567", replaced));
            // 过期、解散时不再恢复。遗漏的进房事件仅需查看本房在线成员。
            beats.add(1, member.userId());
            synchronizer.refresh("1234567");
            assertFalse(routes.contains("1234567", member));
            beats.add(System.currentTimeMillis() + 60000, member.userId());
            synchronizer.refresh("1234567");
            assertTrue(routes.contains("1234567", member));
            var marker = redis.<String>getBucket(RoomRedisKeys.closed("1234567"));
            marker.set("1");
            synchronizer.restore(member);
            assertFalse(routes.contains("1234567", member));
            marker.delete();
            synchronizer.restore(member);
            // 订阅恢复后即使房间没有下一条事件，客户端也能收到主动同步提示。
            when(sockets.snapshot()).thenReturn(List.of(member, replaced));
            rooms.recoverRoutes();
            String sync = "{\"eventType\":\"ROOM_SYNC_REQUIRED\",\"roomNo\":\"1234567\"}";
            verify(sockets).send(member, sync);
            verify(sockets, org.mockito.Mockito.never()).send(replaced, sync);
            String change = """
                    {"eventType":"ROOM_INFO_CHANGED","version":1,"roomNo":"1234567","data":{"announcement":null}}
                    """;
            redis.getTopic(presence.pushChannel() + ":room").publish(change);
            verify(sockets, timeout(3000)).sendWhen(org.mockito.ArgumentMatchers.eq(member), org.mockito.ArgumentMatchers.argThat(message -> change.equals(message.getPayload())), org.mockito.ArgumentMatchers.any());
            verify(sockets, org.mockito.Mockito.never()).sendWhen(org.mockito.ArgumentMatchers.eq(replaced), org.mockito.ArgumentMatchers.argThat(message -> change.equals(message.getPayload())), org.mockito.ArgumentMatchers.any());
            beats.remove(member.userId());
            redis.getSet(RoomRedisKeys.blacklist("1234567")).delete();
            roster.delete();
            redis.getKeys().delete(key);
            String closed = """
                    {"eventType":"ROOM_DISSOLVED","version":2,"roomNo":"1234567"}
                    """;
            var channel = redis.getTopic(presence.pushChannel() + ":room");
            channel.publish(closed);
            verify(sockets, timeout(3000)).sendWhen(org.mockito.ArgumentMatchers.eq(member),
                    org.mockito.ArgumentMatchers.argThat(message -> closed.equals(message.getPayload())),
                    org.mockito.ArgumentMatchers.any());
            rooms.unsubscribe();
            assertEquals(0, channel.countListeners());
            kick.subscribe();
            push.subscribe();
            // 模拟业务层 直接发布的原始文本，帧内容中的分隔符必须保留。
            String frame = "{\"text\":\"a|b\"}";
            redis.getTopic(presence.pushChannel()).publish("01234567|" + frame);
            verify(sockets, timeout(3000)).sendToAccount("01234567", frame);
            // 房间踢出沿用个人频道，转发原会话及冷却提示，不触发登录下线。
            String kicked = """
                    {"eventType":"ROOM_KICKED","roomNo":"1234567","data":{"sessionId":"session","retryAfterSeconds":180}}
                    """;
            redis.getTopic(presence.pushChannel()).publish(member.userId() + "|" + kicked);
            verify(sockets, timeout(3000)).sendToAccount(member.userId(), kicked);
            verify(sockets, org.mockito.Mockito.never()).kick(org.mockito.ArgumentMatchers.any());
            push.unsubscribe();
            assertEquals(0, redis.getTopic(presence.pushChannel()).countListeners());

            PresenceKickNotice notice = new PresenceKickNotice("01234567", "new", PresenceKickNotice.REPLACED);
            redis.getTopic(presence.kickChannel()).publish(notice.payload());
            verify(sockets, timeout(3000)).kick(notice);
            kick.unsubscribe();
            assertEquals(0, redis.getTopic(presence.kickChannel()).countListeners());
        } finally {
            redis.shutdown();
        }
    }

    /** 首条入房事件完全丢失时，第二页同分候选也能恢复，恢复不会代替用户续期。 */
    @Test
    @EnabledIfSystemProperty(named = "voice.test.redis.port", matches = "[0-9]+")
    void recoversMissedJoinAcrossEqualScores() {
        RedisProperties properties = new RedisProperties();
        properties.setHost("127.0.0.1");
        properties.setPort(Integer.parseInt(System.getProperty("voice.test.redis.port")));
        properties.setDatabase(7);
        var redis = new RedisConfig().redissonClient(properties);
        String prefix = UUID.randomUUID().toString();
        String user = prefix + "z";
        var beats = redis.<String>getScoredSortedSet(RoomRedisKeys.HEARTBEAT);
        var state = redis.<String, String>getMap(RoomRedisKeys.user(user));
        Map<String, Double> scores = new java.util.HashMap<>();
        try {
            var sockets = mock(PresenceConnections.class);
            var member = new PresenceConnection("c", user, "login", 9000);
            when(sockets.account(user)).thenReturn(List.of(member));
            when(sockets.registered(member)).thenReturn(true);
            var registry = new RoomRouteRegistry(sockets);
            var sync = new RoomRouteSynchronizer(sockets, registry, redis);
            redis.getSet(RoomRedisKeys.blacklist("0234567")).add("ready");
            state.putAll(Map.of("room", "0234567", "login", "login", "joined", "1", "sid", "first"));
            double deadline = System.currentTimeMillis() + 45000;
            for (int i = 0; i < 200; i++) {
                scores.put(prefix + i, deadline);
            }
            scores.put(user, deadline);
            beats.addAll(scores);
            var missing = sync.missingRoutes();
            assertEquals(List.of(member), missing);
            sync.restoreBatch(missing);
            assertTrue(sync.missingRoutes().isEmpty());
            var original = registry.recipients("0234567", 1).get(member);
            assertTrue(original.getAsBoolean());
            sync.defer(List.of(member));
            assertFalse(original.getAsBoolean());
            state.put("sid", "second");
            sync.restoreBatch(sync.due());
            assertFalse(original.getAsBoolean());
            assertTrue(registry.guard("0234567", member).getAsBoolean());
            assertTrue(sync.due().isEmpty());
            assertEquals(deadline, beats.getScore(user));
            // 重连时即使成员索引尚未删除，房主已经拉黑也不能恢复房间路由。
            redis.getSet(RoomRedisKeys.blacklist("0234567")).add(RoomRedisKeys.ownerBlock(user));
            sync.restoreBatch(List.of(member));
            assertFalse(registry.guard("0234567", member).getAsBoolean());
        } finally {
            if (!scores.isEmpty()) {
                beats.removeAll(scores.keySet());
            }
            redis.getSet(RoomRedisKeys.blacklist("0234567")).delete();
            state.delete();
            redis.shutdown();
        }
    }
}
