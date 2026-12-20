package com.voice.websocket.presence;

import com.voice.user.model.PresenceKickNotice;
import com.voice.user.service.UserPresenceService;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 跨实例踢人只关 session 不匹配的本地连接。
 *
 * @author scx
 */
class PresenceConnectionsTest {
    @Test
    void replaceKeepsMatchingSessionAndClosesTheOldOne() throws Exception {
        PresenceConnections connections = connections();
        WebSocketSession oldSocket = openSession("old");
        WebSocketSession newSocket = openSession("new");
        connections.add(new PresenceConnection("c1", "11", "sess-old", 9_000), oldSocket);
        connections.add(new PresenceConnection("c2", "11", "sess-new", 9_000), newSocket);
        connections.kick(new PresenceKickNotice("11", "sess-new", PresenceKickNotice.REPLACED));
        verify(oldSocket, org.mockito.Mockito.timeout(2000)).close(any());
        verify(newSocket, never()).close(any());
        List<PresenceConnection> left = connections.snapshot();
        assertEquals(1, left.size());
        assertEquals("c2", left.get(0).connectionId());
    }

    @Test
    void sendToAccountWritesTextAndDoesNotClose() throws Exception {
        PresenceConnections connections = connections();
        WebSocketSession socket = openSession("one");
        connections.add(new PresenceConnection("c1", "11", "sess-old", 9_000), socket);
        connections.sendToAccount("11", "{\"type\":\"red_dot_changed\"}");
        verify(socket, org.mockito.Mockito.timeout(2000)).sendMessage(any());
        verify(socket, never()).close(any());
        assertEquals(1, connections.snapshot().size());
    }

    @Test
    void sendToAccountIgnoresOtherAccounts() throws Exception {
        PresenceConnections connections = connections();
        WebSocketSession socket = openSession("one");
        connections.add(new PresenceConnection("c1", "11", "sess-old", 9_000), socket);
        connections.sendToAccount("99", "{\"type\":\"red_dot_changed\"}");
        verify(socket, never()).sendMessage(any());
        verify(socket, never()).close(any());
    }

    @Test
    void delayedLogoutOnlyClosesTargetedLogin() throws Exception {
        PresenceConnections registry = connections();
        WebSocketSession old = openSession("old");
        WebSocketSession next = openSession("next");
        registry.add(new PresenceConnection("old", "11", "old-login", 9000), old);
        registry.add(new PresenceConnection("next", "11", "new-login", 9000), next);
        registry.kick(new PresenceKickNotice("11", "old-login", "TARGET_LOGOUT"));
        verify(old, org.mockito.Mockito.timeout(2000)).close(any());
        verify(next, never()).close(any());
        assertEquals(1, registry.account("11").size());
    }

    @Test
    void roomPushIsLoginScopedAndCloseReleasesRoute() throws Exception {
        PresenceConnections registry = connections();
        RoomRouteRegistry routes = new RoomRouteRegistry(registry);
        PresenceRoomListener listener = new PresenceRoomListener();
        ReflectionTestUtils.setField(listener, "registry", routes);
        ReflectionTestUtils.setField(listener, "connections", registry);
        ReflectionTestUtils.setField(listener, "json", new com.fasterxml.jackson.databind.ObjectMapper());
        WebSocketSession socket = openSession("room");
        WebSocketSession old = openSession("other");
        PresenceConnection active = new PresenceConnection("a", "11", "login", 9000);
        PresenceConnection stale = new PresenceConnection("b", "11", "old", 9000);
        registry.add(active, socket);
        registry.add(stale, old);
        var state = Map.of("room", "1234567", "login", "login", "joined", "1");
        long staleRead = active.nextRoute();
        routes.bind(active, state, active.nextRoute());
        // 旧房的结果最后返回，不得将连接重新绑定到旧房。
        routes.bind(active, Map.of("room", "7654321", "login", "login", "joined", "1"), staleRead);
        routes.bind(stale, state, stale.nextRoute());
        String frame = """
                {"roomNo":"1234567","eventType":"ROOM_DISSOLVED","version":8}
                """;
        listener.onMessage(frame);
        listener.onMessage(frame);
        verify(socket, org.mockito.Mockito.timeout(2000)).sendMessage(any());
        verify(old, never()).sendMessage(any());
        listener.unsubscribe();
    }

    /** 版本去重、切房和移除后的迟到恢复共用同一份连接登记。 */
    @Test
    void staleRemovalAndLateReadsCannotResurrectRoutes() {
        PresenceConnections connections = connections();
        var registry = new RoomRouteRegistry(connections);
        connections.onRemoval(registry::remove);
        var member = new PresenceConnection("member", "01234567", "login", 9000);
        connections.add(member, openSession("socket"));
        var room = Map.of("room", "0123456", "login", "login", "joined", "1");
        registry.bind(member, room, member.nextRoute());
        assertEquals(Set.of(member), registry.recipients("0123456", 1).keySet());
        assertTrue(registry.recipients("0123456", 1).isEmpty());
        assertTrue(registry.hasGap("0123456", 3));

        // 旧房的解散回调不得摘掉已切换到新房的同一条连接。
        var next = Map.of("room", "7654321", "login", "login", "joined", "1");
        registry.bind(member, next, member.nextRoute());
        registry.detach("0123456", member);
        assertTrue(registry.contains("7654321", member));
        long reading = member.nextRoute();
        connections.remove(member.connectionId());
        registry.bind(member, next, reading);
        registry.bind(member, next, member.nextRoute());
        assertFalse(registry.contains("7654321", member));
    }

    @Test
    void logoutClosesEveryLocalConnection() throws Exception {
        PresenceConnections connections = connections();
        WebSocketSession socket = openSession("one");
        connections.add(new PresenceConnection("c1", "11", "sess-old", 9_000), socket);
        connections.kick(new PresenceKickNotice("11", "", PresenceKickNotice.LOGOUT));
        verify(socket, org.mockito.Mockito.timeout(2000)).close(any());
        assertTrue(connections.snapshot().isEmpty());
    }

    /** 释放第一条阻塞发送之前，其余 99 个接收人都必须已经收到同一广播。 */
    @Test
    void blockedFirstRecipientDoesNotBlockBroadcast() throws Exception {
        var connections = connections();
        var routes = new RoomRouteRegistry(connections);
        var listener = new PresenceRoomListener();
        ReflectionTestUtils.setField(listener, "registry", routes);
        ReflectionTestUtils.setField(listener, "connections", connections);
        ReflectionTestUtils.setField(listener, "json", new com.fasterxml.jackson.databind.ObjectMapper());
        var blocked = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var others = new java.util.concurrent.CountDownLatch(99);
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        try {
            for (int index = 0; index < 100; index++) {
                String id = Integer.toString(index);
                var socket = openSession(id);
                org.mockito.Mockito.doAnswer(call -> {
                    if (first.compareAndSet(true, false)) {
                        blocked.countDown();
                        release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                    } else {
                        others.countDown();
                    }
                    return null;
                }).when(socket).sendMessage(any());
                var member = new PresenceConnection(id, id, "login", 9000);
                connections.add(member, socket);
                routes.bind(member, Map.of("room", "1234567", "login", "login", "joined", "1"), member.nextRoute());
            }
            listener.onMessage("""
                    {"roomNo":"1234567","eventType":"ROOM_INFO_CHANGED","version":1}
                    """);
            assertTrue(blocked.await(1, java.util.concurrent.TimeUnit.SECONDS));
            assertTrue(others.await(2, java.util.concurrent.TimeUnit.SECONDS));
        } finally {
            release.countDown();
            stopWriters();
        }
    }

    /** 同连接重进同房后，旧会话排队的普通帧失效，新会话仍保持 FIFO。 */
    @Test
    void skipsQueuedFrameAfterRejoin() throws Exception {
        var connections = connections();
        var routes = new RoomRouteRegistry(connections);
        var socket = openSession("one");
        var member = new PresenceConnection("c", "11", "login", 9000);
        var started = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var sent = new java.util.concurrent.CopyOnWriteArrayList<String>();
        org.mockito.Mockito.doAnswer(call -> {
            sent.add(call.getArgument(0, org.springframework.web.socket.TextMessage.class).getPayload());
            started.countDown();
            release.await(3, java.util.concurrent.TimeUnit.SECONDS);
            return null;
        }).when(socket).sendMessage(any());
        try {
            connections.add(member, socket);
            routes.bind(member, Map.of("room", "1234567", "login", "login", "joined", "1", "sid", "a"), member.nextRoute());
            connections.send(member, "first");
            assertTrue(started.await(1, java.util.concurrent.TimeUnit.SECONDS));
            connections.sendWhen(member, new org.springframework.web.socket.TextMessage("old"), routes.guard("1234567", member));
            routes.bind(member, Map.of("room", "1234567", "login", "login", "joined", "1", "sid", "b"), member.nextRoute());
            connections.send(member, "next");
        } finally {
            release.countDown();
            stopWriters();
        }
        assertEquals(List.of("first", "next"), sent);
    }

    /** 无后续消息时仍需独立终止超过发送时间的连接。 */
    @Test
    void closesStuckWriterWithoutSecondMessage() throws Exception {
        PresenceConnections connections = connections();
        ReflectionTestUtils.setField(connections, "timeout", 200);
        var socket = openSession("stuck");
        var release = new java.util.concurrent.CountDownLatch(1);
        org.mockito.Mockito.doAnswer(call -> release.await(5, java.util.concurrent.TimeUnit.SECONDS))
                .when(socket).sendMessage(any());
        try {
            var member = new PresenceConnection("c", "11", "login", 9000);
            connections.add(member, socket);
            connections.send(member, "first");
            verify(socket, org.mockito.Mockito.timeout(2000)).close(org.springframework.web.socket.CloseStatus.SESSION_NOT_RELIABLE);
        } finally {
            release.countDown();
            stopWriters();
        }
    }

    /** 每个测试结束都释放写线程和超时调度器。 */
    @org.junit.jupiter.api.AfterEach
    void stopWriters() {
        if (local != null) {
            local.stop();
            local = null;
        }
    }

    /** 字节预算包含尚未写出的数据。超限不能影响其他连接。 */
    @Test
    void oversizedMessageClosesOnlyItsRecipient() throws Exception {
        var connections = connections();
        ReflectionTestUtils.setField(connections, "buffer", 8);
        var slow = openSession("slow");
        var other = openSession("other");
        connections.add(new PresenceConnection("one", "11", "a", 9000), slow);
        connections.add(new PresenceConnection("two", "22", "b", 9000), other);
        connections.sendToAccount("11", "0123456789");
        connections.sendToAccount("22", "ok");
        verify(slow, org.mockito.Mockito.timeout(2000)).close(org.springframework.web.socket.CloseStatus.SESSION_NOT_RELIABLE);
        verify(slow, never()).sendMessage(any());
        verify(other, org.mockito.Mockito.timeout(2000)).sendMessage(any());
        verify(other, never()).close(any());
    }

    /** 本地连接表。 */
    private PresenceConnections local;

    private PresenceConnections connections() {
        PresenceConnections registry = new PresenceConnections();
        local = registry;
        PresenceFrames frames = new PresenceFrames();
        ReflectionTestUtils.setField(frames, "json", new com.fasterxml.jackson.databind.ObjectMapper());
        ReflectionTestUtils.setField(registry, "frames", frames);
        return registry;
    }

    private static WebSocketSession openSession(String id) {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.getId()).thenReturn(id);
        when(session.isOpen()).thenReturn(true);
        return session;
    }

    /** 停机已取得移除权时，容器回调不能重复下线或重复清理路由。 */
    @Test
    void shutdownRacesWithCloseCallback() throws Exception {
        var registry = connections();
        var presence = mock(UserPresenceService.class);
        var handler = new PresenceWebSocketHandler();
        ReflectionTestUtils.setField(handler, "presence", presence);
        ReflectionTestUtils.setField(handler, "connections", registry);
        var socket = openSession("shutdown");
        registry.add(new PresenceConnection("one", "11", "login", 9000), socket);
        var removed = new java.util.concurrent.atomic.AtomicInteger();
        duringRemoval(registry, () -> registry.disconnectAll(presence), () -> {
            handler.afterConnectionClosed(socket, CloseStatus.NORMAL);
            verify(presence, never()).disconnect(any(), any(), any());
        }, removed);
        verify(presence).disconnect("11", "login", "one");
        assertEquals(1, removed.get());
        assertTrue(registry.account("11").isEmpty());
        assertTrue(registry.snapshot().isEmpty());
    }

    /** 踢出旧登录的清理阻塞时允许新连接登记，迟到的旧回调不能摘掉新连接。 */
    @Test
    void kickAndLateCloseKeepReplacement() throws Exception {
        var registry = connections();
        var old = openSession("socket");
        var next = openSession("socket");
        var original = new PresenceConnection("one", "11", "old", 9000);
        var replacement = new PresenceConnection("two", "11", "new", 9000);
        registry.add(original, old);
        var removed = new java.util.concurrent.atomic.AtomicInteger();
        duringRemoval(registry, () -> registry.kick(new PresenceKickNotice("11", "new", PresenceKickNotice.REPLACED)), () -> {
            registry.add(replacement, next);
            assertNull(registry.detach(old));
            assertFalse(registry.registered(original));
            assertEquals(replacement, registry.get(next));
        }, removed);
        verify(old, org.mockito.Mockito.timeout(2000)).close(any());
        verify(next, never()).close(any());
        assertEquals(1, removed.get());
        assertEquals(List.of(replacement), registry.account("11"));
        assertEquals(replacement, registry.detach(next));
        assertNull(registry.detach(next));
        assertTrue(registry.snapshot().isEmpty());
    }

    /** 用可控的路由移除回调固定竞争顺序，确保登记索引没有在回调中持锁。 */
    private static void duringRemoval(PresenceConnections registry, Runnable close, Runnable concurrent,
                                      java.util.concurrent.atomic.AtomicInteger removed) throws Exception {
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        registry.onRemoval(connection -> {
            removed.incrementAndGet();
            entered.countDown();
            try {
                assertTrue(resume.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError(ex);
            }
        });
        try (var executor = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var result = executor.submit(close);
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                concurrent.run();
            } finally {
                resume.countDown();
            }
            result.get(3, TimeUnit.SECONDS);
        }
    }

    /** 容器已断开的连接可能尚未完成本机登记，登记结束后不得残留孤立索引。 */
    @Test
    void disconnectWaitsForRegistration() throws Exception {
        var registry = connections();
        var socket = openSession("registering");
        var member = mock(PresenceConnection.class);
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        when(member.connectionId()).thenReturn("joining");
        when(member.userId()).thenAnswer(invocation -> {
            entered.countDown();
            assertTrue(resume.await(5, TimeUnit.SECONDS));
            return "11";
        });
        try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var adding = executor.submit(() -> registry.add(member, socket));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            var closing = executor.submit(() -> registry.detach(socket));
            try {
                assertThrows(java.util.concurrent.TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
            } finally {
                resume.countDown();
            }
            adding.get(3, TimeUnit.SECONDS);
            assertEquals(member, closing.get(3, TimeUnit.SECONDS));
        }
        assertTrue(registry.snapshot().isEmpty());
        assertTrue(registry.account("11").isEmpty());
        assertNull(registry.get(socket));
    }
}
