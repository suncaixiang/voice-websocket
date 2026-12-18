package com.voice.websocket.presence;

import com.voice.room.service.RoomSessionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * 根据本机已确认的房间路由触发房间续期，隔离房间故障与连接心跳。
 *
 * @author scx
 */
@Component
public class RoomHeartbeat {
    /** 仅记录异常类型，避免登录凭证进入日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(RoomHeartbeat.class);
    /** 已确认进房的本机连接索引。 */
    private final RoomRouteRegistry routes;
    /** 房间切换或退出时重新校准本机路由。 */
    private final RoomRouteSynchronizer synchronizer;
    /** 由房间服务原子复核会话和有效期。 */
    private final RoomSessionService sessions;

    /** 复用房间广播和重连恢复使用的同一份索引。 */
    RoomHeartbeat(RoomRouteRegistry routes, RoomRouteSynchronizer synchronizer, RoomSessionService sessions) {
        this.routes = routes;
        this.synchronizer = synchronizer;
        this.sessions = sessions;
    }

    /** 仅续期当前连接已确认的房间，未进房或待确认时不访问 Redis。 */
    public void renew(PresenceConnection connection) {
        String room = routes.currentRoom(connection);
        if (room == null) {
            return;
        }
        try {
            if (!sessions.heartbeat(room, connection.userId(), connection.sessionId())) {
                // 漏退或切房时按权威状态修复当前连接，不直接删除可能刚更新的新路由。
                synchronizer.restore(connection);
            }
        } catch (RuntimeException ex) {
            // 临时故障保留路由，下一次心跳重试，不影响已成功的全站心跳。
            LOG.warn("房间心跳续期失败 type={}", ex.getClass().getSimpleName());
        }
    }
}
