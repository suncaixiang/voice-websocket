package com.voice.websocket.presence;

import com.voice.room.service.RoomSessionService;
import org.junit.jupiter.api.Test;
import org.redisson.client.RedisException;

import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 验证连接路由对房间续期的限制及故障隔离。
 *
 * @author scx
 */
class RoomHeartbeatTest {
    /** 当前登录下的一条连接。 */
    private final PresenceConnection connection = new PresenceConnection("c1", "11", "login", 9000);
    /** 通过真实索引验证进房确认和退房。 */
    private final PresenceConnections connections = mock(PresenceConnections.class);
    /** 本机路由。 */
    private final RoomRouteRegistry routes = new RoomRouteRegistry(connections);
    /** 仅在路由已失效时调用恢复。 */
    private final RoomRouteSynchronizer synchronizer = mock(RoomRouteSynchronizer.class);
    /** 模拟房间服务的续期结果。 */
    private final RoomSessionService sessions = mock(RoomSessionService.class);
    /** 房间心跳入口。 */
    private final RoomHeartbeat heartbeat = new RoomHeartbeat(routes, synchronizer, sessions);

    /** 未进房、待确认、其他登录和退房均不发起房间请求。 */
    @Test
    void skipsUnconfirmedConnections() {
        when(connections.registered(connection)).thenReturn(true);
        heartbeat.renew(connection);
        routes.bind(connection, Map.of("room", "0123456", "login", "login"), connection.nextRoute());
        heartbeat.renew(connection);
        bind("other");
        heartbeat.renew(connection);
        bind("login");
        routes.remove(connection);
        heartbeat.renew(connection);
        verifyNoInteractions(sessions, synchronizer);
    }

    /** Redis 故障不抛回连接处理器，下一次仍可续期。 */
    @Test
    void retriesAfterRedisFailure() {
        when(connections.registered(connection)).thenReturn(true);
        bind("login");
        when(sessions.heartbeat("0123456", "11", "login")).thenThrow(new RedisException("down")).thenReturn(true);
        heartbeat.renew(connection);
        heartbeat.renew(connection);
        verify(sessions, org.mockito.Mockito.times(2)).heartbeat("0123456", "11", "login");
        verifyNoInteractions(synchronizer);
    }

    /** 漏掉切房事件时仅恢复这条连接。 */
    @Test
    void repairsStaleRoute() {
        when(connections.registered(connection)).thenReturn(true);
        bind("login");
        heartbeat.renew(connection);
        verify(synchronizer).restore(connection);
    }

    /** 模拟重连恢复已确认房间。 */
    private void bind(String login) {
        routes.bind(connection, Map.of("room", "0123456", "login", login, "joined", "1"), connection.nextRoute());
    }
}
