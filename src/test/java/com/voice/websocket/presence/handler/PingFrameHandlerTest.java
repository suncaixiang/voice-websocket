package com.voice.websocket.presence.handler;

import com.voice.user.model.PresenceHeartbeatResult;
import com.voice.user.service.UserPresenceService;
import com.voice.websocket.presence.PresenceConnection;
import com.voice.websocket.presence.PresenceConnections;
import com.voice.websocket.presence.PresenceFrame;
import com.voice.websocket.presence.PresenceFrameType;
import com.voice.websocket.presence.PresenceFrames;
import com.voice.websocket.presence.RoomHeartbeat;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ping 续期回 pong；拒绝则踢连接。
 *
 * @author scx
 */
class PingFrameHandlerTest {
    /** 独立验证只有已接受的心跳才触发房间操作。 */
    private final RoomHeartbeat rooms = mock(RoomHeartbeat.class);

    @Test
    void acceptedPingSendsPong() throws Exception {
        UserPresenceService presence = mock(UserPresenceService.class);
        when(presence.heartbeat("11", "sess", "c1")).thenReturn(PresenceHeartbeatResult.ok(9_100));
        PresenceConnections connections = mock(PresenceConnections.class);
        PresenceFrames frames = mock(PresenceFrames.class);
        when(frames.pong(9_100L)).thenReturn("{\"type\":\"pong\"}");
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.isOpen()).thenReturn(true);
        PingFrameHandler handler = handler(presence, connections, frames);
        PresenceConnection connection = new PresenceConnection("c1", "11", "sess", 9_000);
        handler.handle(session, connection, new PresenceFrame());
        assertEquals(9_100L, connection.expireAt());
        var order = org.mockito.Mockito.inOrder(session, rooms);
        order.verify(session).sendMessage(any(TextMessage.class));
        order.verify(rooms).renew(connection);
        verify(connections, never()).reject(any(), anyString(), any());
    }

    @Test
    void rejectedPingClosesConnection() throws Exception {
        UserPresenceService presence = mock(UserPresenceService.class);
        when(presence.heartbeat(anyString(), anyString(), anyString())).thenReturn(PresenceHeartbeatResult.reject());
        PresenceConnections connections = mock(PresenceConnections.class);
        PingFrameHandler handler = handler(presence, connections, mock(PresenceFrames.class));
        PresenceConnection connection = new PresenceConnection("c1", "11", "sess", 9_000);
        WebSocketSession session = mock(WebSocketSession.class);
        handler.handle(session, connection, new PresenceFrame());
        verify(connections).reject(eq(connection), anyString(), any(CloseStatus.class));
        verify(session, never()).sendMessage(any());
        org.mockito.Mockito.verifyNoInteractions(rooms);
    }

    @Test
    void typeIsPing() {
        assertEquals(PresenceFrameType.PING, new PingFrameHandler().type());
    }

    private PingFrameHandler handler(UserPresenceService presence, PresenceConnections connections,
                                           PresenceFrames frames) {
        PingFrameHandler handler = new PingFrameHandler();
        ReflectionTestUtils.setField(handler, "presence", presence);
        ReflectionTestUtils.setField(handler, "connections", connections);
        ReflectionTestUtils.setField(handler, "frames", frames);
        ReflectionTestUtils.setField(handler, "roomHeartbeat", rooms);
        return handler;
    }
}
