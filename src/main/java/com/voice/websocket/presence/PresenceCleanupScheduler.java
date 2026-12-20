package com.voice.websocket.presence;

import com.voice.user.service.UserPresenceService;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

/**
 * 定时清 Redis 过期成员，并在关机时断开本实例连接。
 *
 * @author scx
 */
@Component
public class PresenceCleanupScheduler {
    /** 在线状态。 */
    @Resource
    private UserPresenceService presence;
    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;

    /** 共享索引清理异常不能阻塞本机过期连接关闭。 */
    @Resource
    private com.voice.user.manager.FixedDelayJobs jobs;
    /** 保持现有清理间隔。 */
    @Resource
    private com.voice.infrastructure.config.VoiceProperties voiceProperties;

    /** 每个 WS 实例都必须清理自己的连接。 */
    @org.springframework.context.event.EventListener(org.springframework.boot.context.event.ApplicationReadyEvent.class)
    public void start() {
        var delay = voiceProperties.getPresence().getCleanupInterval();
        jobs.repeat("presence-expiry", delay, presence::cleanupExpired);
        jobs.repeat("socket-expiry", delay, () -> connections.closeExpired(System.currentTimeMillis()));
    }

    /** 先断开本机持有的连接。 */
    @PreDestroy
    public void shutdown() {
        connections.disconnectAll(presence);
    }
}
