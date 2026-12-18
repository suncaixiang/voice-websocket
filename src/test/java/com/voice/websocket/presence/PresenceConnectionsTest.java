package com.voice.websocket.presence;

import com.voice.user.model.PresenceKickNotice;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.WebSocketSession;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        verify(oldSocket).close(any());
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
        verify(socket).sendMessage(any());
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
        verify(old).close(any());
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
        verify(socket).sendMessage(any());
        verify(old, never()).sendMessage(any());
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
        assertEquals(Set.of(member), registry.recipients("0123456", 1));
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
        verify(socket).close(any());
        assertTrue(connections.snapshot().isEmpty());
    }

    private static PresenceConnections connections() {
        PresenceConnections registry = new PresenceConnections();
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
}
