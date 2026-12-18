package com.voice.websocket.presence;

import jakarta.annotation.Resource;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * 登记 /presence。完整地址是 ws://host:8082/ws/presence。
 *
 * @author scx
 */
@Configuration
@EnableWebSocket
public class PresenceWebSocketConfig implements WebSocketConfigurer {
    /** 在线长连接。 */
    @Resource
    private PresenceWebSocketHandler handler;
    /** 握手鉴权。 */
    @Resource
    private PresenceHandshakeInterceptor interceptor;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(handler, "/presence")
                .addInterceptors(interceptor)
                .setAllowedOriginPatterns("*");
    }
}
