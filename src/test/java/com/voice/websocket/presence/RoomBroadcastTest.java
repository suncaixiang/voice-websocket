package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.TextMessage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 使用两个独立本机路由表验证同房广播顺序和文本帧复用。
 *
 * @author scx
 */
class RoomBroadcastTest {
    /** 每个节点持有一半连接，未知事件仍按原帧转发，重复版本不应重复入队。 */
    @Test
    void deliversInOrderWithOneFramePerNodeAndVersion() throws Exception {
        try (var first = new Node("a"); var second = new Node("b")) {
            List<String> frames = new ArrayList<>();
            for (int version = 1; version <= 10; version++) {
                String type = version == 5 ? "ROOM_FUTURE_EVENT" : "ROOM_INFO_CHANGED";
                String frame = """
                        {"roomNo":"1234567","eventType":"%s","version":%d}
                        """.formatted(type, version);
                frames.add(frame);
                first.listener.onMessage(frame);
                first.listener.onMessage(frame);
                second.listener.onMessage(frame);
            }
            first.verifyFrames(frames);
            second.verifyFrames(frames);
        }
    }

    /** 堵住本房间队列，普通通知必须登记校准，解散仍能通过独立队列发出。 */
    @Test
    void rejectsOrdinaryFrameButStillDeliversDissolution() throws Exception {
        var sockets = org.mockito.Mockito.mock(PresenceConnections.class);
        var member = new PresenceConnection("one", "00001111", "login", 9000);
        org.mockito.Mockito.when(sockets.registered(member)).thenReturn(true);
        org.mockito.Mockito.when(sockets.account(member.userId())).thenReturn(List.of(member));
        var routes = new RoomRouteRegistry(sockets);
        String room = "1234567";
        routes.bind(member, Map.of("room", room, "sid", "one", "login", "login", "joined", "1"), member.nextRoute());
        var sync = new RoomRouteSynchronizer(sockets, routes, org.mockito.Mockito.mock(org.redisson.api.RedissonClient.class));
        var listener = new PresenceRoomListener();
        ReflectionTestUtils.setField(listener, "registry", routes);
        ReflectionTestUtils.setField(listener, "connections", sockets);
        ReflectionTestUtils.setField(listener, "synchronizer", sync);
        ReflectionTestUtils.setField(listener, "json", new ObjectMapper());
        var workers = (RoomBroadcastWorkers) ReflectionTestUtils.getField(listener, "workers");
        var started = new CountDownLatch(1);
        var blocker = new java.util.concurrent.CompletableFuture<Void>();
        try {
            workers.submit(room, () -> {
                started.countDown();
                blocker.join();
            });
            assertTrue(started.await(3, TimeUnit.SECONDS));
            for (int i = 0; i < 256; i++) {
                workers.submit(room, blocker::join);
            }
            listener.onMessage("""
                    {"roomNo":"1234567","eventType":"ROOM_INFO_CHANGED","version":1}
                    """);
            assertEquals(List.of(member), sync.due());
            assertTrue(routes.suspended(member));
            org.junit.jupiter.api.Assertions.assertFalse(routes.outdated(room, 1));
            String terminal = """
                    {"roomNo":"1234567","eventType":"ROOM_DISSOLVED","version":2}
                    """;
            listener.onMessage(terminal);
            org.mockito.Mockito.verify(sockets, org.mockito.Mockito.timeout(3000)).sendWhen(
                    org.mockito.ArgumentMatchers.eq(member),
                    org.mockito.ArgumentMatchers.argThat(message -> terminal.equals(message.getPayload())),
                    org.mockito.ArgumentMatchers.argThat(guard -> guard.getAsBoolean()));
        } finally {
            blocker.complete(null);
            listener.unsubscribe();
        }
    }

    /**
     * 截取进入连接写队列的消息，不模拟网络带宽。
     *
     * @author scx
     */
    private static final class Node extends PresenceConnections implements AutoCloseable {
        /** 业务订阅回调和真实的有界分发队列。 */
        private final PresenceRoomListener listener = new PresenceRoomListener();
        /** 为每个目标分别保留收到的文本帧引用。 */
        private final Map<PresenceConnection, List<TextMessage>> deliveries = new HashMap<>();
        /** 每个连接应收到十个不同版本。 */
        private final CountDownLatch ready = new CountDownLatch(2500);

        /** 各节点独立绑定本机的 250 个房间会话。 */
        Node(String prefix) {
            var routes = new RoomRouteRegistry(this);
            ReflectionTestUtils.setField(listener, "registry", routes);
            ReflectionTestUtils.setField(listener, "connections", this);
            ReflectionTestUtils.setField(listener, "json", new ObjectMapper());
            for (int i = 0; i < 250; i++) {
                String id = prefix + i;
                var connection = new PresenceConnection(id, id, "login", 9000);
                deliveries.put(connection, new ArrayList<>());
                routes.bind(connection, Map.of("room", "1234567", "login", "login", "joined", "1", "sid", id),
                        connection.nextRoute());
            }
        }

        /** 仅登记本节点生成的连接。 */
        @Override
        boolean registered(PresenceConnection connection) {
            return deliveries.containsKey(connection);
        }

        /** 在模拟写出前执行实际的会话校验。 */
        @Override
        void sendWhen(PresenceConnection connection, TextMessage message, BooleanSupplier valid) {
            if (valid.getAsBoolean()) {
                deliveries.get(connection).add(message);
                ready.countDown();
            }
        }

        /** 每个接收者的文本内容和对象引用均应与首个接收者一致。 */
        void verifyFrames(List<String> expected) throws InterruptedException {
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            var reference = deliveries.values().iterator().next();
            for (var frames : deliveries.values()) {
                assertEquals(expected, frames.stream().map(TextMessage::getPayload).toList());
                for (int i = 0; i < expected.size(); i++) {
                    assertSame(reference.get(i), frames.get(i));
                }
            }
        }

        /** 关闭本次测试独立创建的线程池。 */
        @Override
        public void close() {
            listener.unsubscribe();
            stop();
        }
    }
}
