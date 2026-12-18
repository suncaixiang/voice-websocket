package com.voice.websocket.presence.handler;

import com.voice.websocket.presence.PresenceConnection;
import com.voice.websocket.presence.PresenceFrame;
import com.voice.websocket.presence.PresenceFrameType;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * 按 type 分发。未知帧忽略，同一 type 不能有两个策略。
 *
 * @author scx
 */
class PresenceFrameDispatcherTest {
    @Test
    void pingGoesToHandlerAndUnknownTypeIsIgnored() throws Exception {
        AtomicInteger pings = new AtomicInteger();
        PresenceFrameHandler ping = handler(PresenceFrameType.PING, pings);
        PresenceFrameDispatcher dispatcher = new PresenceFrameDispatcher(List.of(ping));
        WebSocketSession session = mock(WebSocketSession.class);
        PresenceConnection connection = new PresenceConnection("c1", "11", "sess", 9_000);
        dispatcher.dispatch(session, connection, frame(PresenceFrameType.PING));
        dispatcher.dispatch(session, connection, frame(PresenceFrameType.HELLO));
        dispatcher.dispatch(session, connection, frame(PresenceFrameType.RED_DOT_CHANGED));
        dispatcher.dispatch(session, connection, frame("room-join"));
        dispatcher.dispatch(session, connection, null);
        assertEquals(1, pings.get());
    }

    @Test
    void duplicateInboundTypeIsRejected() {
        PresenceFrameHandler first = handler(PresenceFrameType.PING, new AtomicInteger());
        PresenceFrameHandler second = handler(PresenceFrameType.PING, new AtomicInteger());
        assertThrows(IllegalStateException.class, () -> new PresenceFrameDispatcher(List.of(first, second)));
    }

    @Test
    void outboundTypeCannotRegisterInboundHandler() {
        PresenceFrameHandler hello = handler(PresenceFrameType.HELLO, new AtomicInteger());
        assertThrows(IllegalStateException.class, () -> new PresenceFrameDispatcher(List.of(hello)));
    }

    private static PresenceFrame frame(PresenceFrameType type) {
        return frame(type.wire());
    }

    private static PresenceFrame frame(String type) {
        PresenceFrame frame = new PresenceFrame();
        frame.setType(type);
        return frame;
    }

    private static PresenceFrameHandler handler(PresenceFrameType type, AtomicInteger calls) {
        return new PresenceFrameHandler() {
            @Override
            public PresenceFrameType type() {
                return type;
            }

            @Override
            public void handle(WebSocketSession session, PresenceConnection connection, PresenceFrame frame) {
                calls.incrementAndGet();
            }
        };
    }
}
