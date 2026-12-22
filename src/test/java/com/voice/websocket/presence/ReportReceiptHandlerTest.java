package com.voice.websocket.presence;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voice.user.enums.OutboxFrameType;
import com.voice.user.service.ReportReceiptService;
import com.voice.websocket.presence.handler.PresenceFrameDispatcher;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.List;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/**
 * 验证受理回执断线补发和凭登录账号确认，不接受伪造收件人。
 *
 * @author scx
 */
class ReportReceiptHandlerTest {
    /** 连接恢复取回第一条，逐条确认后补发下一条，非法帧不触发业务读写。 */
    @Test
    void recoversAndAcknowledgesOnlyOwnEvents() throws Exception {
        var connections = mock(PresenceConnections.class);
        var receipts = mock(ReportReceiptService.class);
        var handler = new ReportReceiptHandler();
        ReflectionTestUtils.setField(handler, "connections", connections);
        ReflectionTestUtils.setField(handler, "receipts", receipts);
        var dispatcher = new PresenceFrameDispatcher(List.of(handler));
        var frames = new PresenceFrames();
        ReflectionTestUtils.setField(frames, "json", new ObjectMapper());
        var client = new PresenceConnection("conn", "01234567", "login", Long.MAX_VALUE);
        when(receipts.next(client.userId())).thenReturn("first");
        when(receipts.acknowledge(client.userId(), 23L)).thenReturn("next");
        handler.resume(client);
        verify(connections).send(client, "first");
        dispatcher.dispatch(null, client, frames.read("{\"type\":\"report_ack\",\"eventId\":\"23\"}"));
        verify(connections).send(client, "next");
        verify(receipts).next(client.userId());
        verify(receipts).acknowledge(client.userId(), 23L);
        dispatcher.dispatch(null, client, frames.read("{\"type\":\"report_ack\",\"eventId\":\"-1\"}"));
        dispatcher.dispatch(null, client, frames.read("{\"type\":\"report_received\"}"));
        verifyNoMoreInteractions(receipts, connections);
        assertEquals(OutboxFrameType.REPORT_RECEIVED.wire(), PresenceFrameType.REPORT_RECEIVED.wire());
        assertFalse(PresenceFrameType.REPORT_RECEIVED.inbound());
        assertTrue(PresenceFrameType.REPORT_ACK.inbound());
    }
}
