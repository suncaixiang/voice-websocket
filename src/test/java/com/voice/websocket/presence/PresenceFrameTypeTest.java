package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 协议 type 仍是小写字符串。
 *
 * @author scx
 */
class PresenceFrameTypeTest {
    /** 畸形帧只影响当前消息，后续心跳仍可正常收发。 */
    @Test
    void ignoresInvalidFrameAndKeepsHeartbeatProtocol() {
        PresenceFrames frames = new PresenceFrames();
        ReflectionTestUtils.setField(frames, "json", new ObjectMapper());
        assertNull(frames.read("{"));
        assertNull(frames.read("null"));
        assertNull(frames.read(" "));
        assertEquals("ping", frames.read("{\"type\":\"ping\"}").getType());
        PresenceFrame pong = frames.read(frames.pong(123L));
        assertEquals("pong", pong.getType());
        assertEquals(123L, pong.getExpireAt());
    }

    /** 线上协议使用小写名称，仅允许客户端发送约定的入站类型。 */
    @Test
    void wireIsLowerCaseProtocolValue() {
        assertEquals("hello", PresenceFrameType.HELLO.wire());
        assertEquals("ping", PresenceFrameType.PING.wire());
        assertEquals("pong", PresenceFrameType.PONG.wire());
        assertEquals("kick", PresenceFrameType.KICK.wire());
        assertEquals("sensitive_words_changed", PresenceFrameType.SENSITIVE_WORDS_CHANGED.wire());
        assertFalse(PresenceFrameType.SENSITIVE_WORDS_CHANGED.inbound());
        assertEquals("red_dot_changed", PresenceFrameType.RED_DOT_CHANGED.wire());
        assertEquals("user_relation_changed", PresenceFrameType.USER_RELATION_CHANGED.wire());
        assertEquals("user_followed", PresenceFrameType.USER_FOLLOWED.wire());
        assertEquals(PresenceFrameType.PING, PresenceFrameType.of("ping"));
        assertTrue(PresenceFrameType.PING.inbound());
        assertFalse(PresenceFrameType.HELLO.inbound());
        assertFalse(PresenceFrameType.RED_DOT_CHANGED.inbound());
        assertFalse(PresenceFrameType.USER_RELATION_CHANGED.inbound());
        assertFalse(PresenceFrameType.USER_FOLLOWED.inbound());
        assertEquals("moment_publish_result", PresenceFrameType.MOMENT_PUBLISH_RESULT.wire());
        assertFalse(PresenceFrameType.MOMENT_PUBLISH_RESULT.inbound());
        assertNull(PresenceFrameType.of("room-join"));
    }
}
