package com.voice.websocket.presence.handler;

import com.voice.websocket.presence.PresenceConnection;
import com.voice.websocket.presence.PresenceFrame;
import com.voice.websocket.presence.PresenceFrameType;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 按 type 把入站帧交给对应策略。没有策略或不认识的 type 忽略，不断连接。
 *
 * @author scx
 */
@Component
public final class PresenceFrameDispatcher {
    /** type 到策略。 */
    private final Map<PresenceFrameType, PresenceFrameHandler> handlers;

    /**
     * 收集全部 {@link PresenceFrameHandler}。同一 type 只能有一个实现。
     *
     * @param registered Spring 容器里的入站策略
     */
    public PresenceFrameDispatcher(List<PresenceFrameHandler> registered) {
        this.handlers = index(registered);
    }

    /**
     * 分发一帧。解析失败、未知 type、尚无策略时直接返回。
     *
     * @param session    底层 socket
     * @param connection 本机连接
     * @param frame      解析后的帧，可空
     */
    public void dispatch(WebSocketSession session, PresenceConnection connection, PresenceFrame frame)
            throws IOException {
        if (frame == null) {
            // 空文本或坏 JSON 不是帧。忽略，不断开。
            return;
        }
        PresenceFrameType type = PresenceFrameType.of(frame.getType());
        if (type == null) {
            // 不认识的 type 留给以后的客户端。旧服务忽略，避免新帧把连接踢掉。
            return;
        }
        PresenceFrameHandler handler = handlers.get(type);
        if (handler == null) {
            // 只出站的 type 没有入站策略。客户端发来时丢掉，不当错误。
            return;
        }
        handler.handle(session, connection, frame);
    }

    /** 建立入站帧处理索引，启动时拒绝重复注册和出站类型。 */
    private static Map<PresenceFrameType, PresenceFrameHandler> index(List<PresenceFrameHandler> registered) {
        EnumMap<PresenceFrameType, PresenceFrameHandler> map = new EnumMap<>(PresenceFrameType.class);
        for (PresenceFrameHandler handler : registered) {
            PresenceFrameType type = handler.type();
            if (type == null || !type.inbound()) {
                // 出站帧不能注册入站策略，否则服务端下发的 type 会被客户端帧触发。
                throw new IllegalStateException("入站策略必须绑定客户端 type: " + type);
            }
            if (map.put(type, handler) != null) {
                // 同一 type 两个策略时行为不确定，启动时直接失败。
                throw new IllegalStateException("重复的帧处理: " + type);
            }
        }
        return Map.copyOf(map);
    }
}
