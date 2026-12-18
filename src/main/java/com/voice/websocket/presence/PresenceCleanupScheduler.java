package com.voice.websocket.presence;

import com.voice.user.service.UserPresenceService;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 定时清 Redis 过期成员，并在关机时断开本实例连接。
 *
 * @author scx
 */
@Component
public class PresenceCleanupScheduler {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceCleanupScheduler.class);

    /** 在线状态。 */
    @Resource
    private UserPresenceService presence;
    /** 本机连接。 */
    @Resource
    private PresenceConnections connections;

    /**
     * 清掉到期的全局成员，并关掉本机已过期的 socket。
     */
    @Scheduled(fixedDelayString = "#{@voiceProperties.presence.cleanupInterval.toMillis()}")
    public void cleanup() {
        try {
            presence.cleanupExpired();
        } catch (RuntimeException ex) {
            // Redis 清理失败不能挡住本机过期 socket，否则心跳停了的连接会一直占着。
            LOG.error("presence cleanup failed", ex);
        }
        // 全局成员上面已经清过。这里用本机时钟关本地 socket，两套过期互不等待。
        connections.closeExpired(System.currentTimeMillis());
    }

    /**
     * 进程关机时对本实例连接逐个 disconnect。
     */
    @PreDestroy
    public void shutdown() {
        connections.disconnectAll(presence);
    }
}
