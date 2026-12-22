package com.voice.websocket.presence;

import com.voice.user.service.ReportReceiptService;
import com.voice.websocket.presence.handler.PresenceFrameHandler;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

/**
 * 登录连接恢复和举报回执确认，按接收账号逐条补发。
 *
 * @author scx
 */
@Component
public class ReportReceiptHandler implements PresenceFrameHandler {
    /** 回执恢复失败不影响在线状态。 */
    private static final Logger LOG = LoggerFactory.getLogger(ReportReceiptHandler.class);
    /** 仅查询和确认当前登录账号的回执。 */
    @Resource
    private ReportReceiptService receipts;
    /** 连接关闭后不再向旧连接写入。 */
    @Resource
    private PresenceConnections connections;

    @Override
    public PresenceFrameType type() {
        return PresenceFrameType.REPORT_ACK;
    }

    /** 握手后的第一条仍是 hello，随后恢复离线受理消息。 */
    void resume(PresenceConnection connection) {
        try {
            send(connection, receipts.next(connection.userId()));
        } catch (RuntimeException ex) {
            LOG.warn("受理回执恢复失败，保留到下次重连，错误类型={}", ex.getClass().getSimpleName());
        }
    }

    @Override
    public void handle(WebSocketSession session, PresenceConnection connection, PresenceFrame frame) {
        String id = frame.getEventId();
        if (id == null || !id.matches("[1-9][0-9]{0,18}")) {
            return;
        }
        try {
            send(connection, receipts.acknowledge(connection.userId(), Long.parseLong(id)));
        } catch (NumberFormatException ignored) {
            // 超出主键范围的编号直接忽略，不中断其他帧。
        } catch (RuntimeException ex) {
            LOG.warn("受理回执确认失败，错误类型={}", ex.getClass().getSimpleName());
        }
    }

    /** 没有剩余回执时不发送空帧。 */
    private void send(PresenceConnection connection, String frame) {
        if (frame != null) {
            connections.send(connection, frame);
        }
    }
}
