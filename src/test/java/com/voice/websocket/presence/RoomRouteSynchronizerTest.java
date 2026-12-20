package com.voice.websocket.presence;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RBatch;
import org.redisson.api.RFuture;
import org.redisson.api.RMapAsync;
import org.redisson.api.RedissonClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 验证房间恢复失败后可重试，批量读取按本机账号去重并限制每批大小。
 *
 * @author scx
 */
@ExtendWith(MockitoExtension.class)
class RoomRouteSynchronizerTest {
    /** 失败的修复必须让出同房间执行权，空快照无需访问 Redis。 */
    @Test
    void failedRefreshReleasesRoom() {
        PresenceConnections connections = mock(PresenceConnections.class);
        RedissonClient redis = mock(RedissonClient.class);
        var synchronizer = new RoomRouteSynchronizer(connections, new RoomRouteRegistry(connections), redis);
        var members = org.mockito.Mockito.mock(org.redisson.api.RMap.class);
        when(redis.getMap(anyString())).thenThrow(new IllegalStateException()).thenReturn(members);
        assertThrows(IllegalStateException.class, () -> synchronizer.refresh("0123456"));
        synchronizer.refresh("0123456");
        verify(redis, times(2)).getMap(com.voice.infrastructure.redis.RoomRedisKeys.members("0123456"));
        verifyNoInteractions(connections);
    }

    /** 201 个账号各有两条连接，仍只应分成两批且每个账号只读一次。 */
    @Test
    void batchesDistinctAccounts(@Mock RMapAsync<String, String> state,
            @Mock RFuture<Map<String, String>> result) {
        PresenceConnections connections = mock(PresenceConnections.class);
        RedissonClient redis = mock(RedissonClient.class);
        var batch = mock(RBatch.class);
        when(redis.createBatch()).thenReturn(batch);
        when(batch.<String, String>getMap(anyString())).thenReturn(state);
        when(result.toCompletableFuture()).thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(state.getAllAsync(Set.of("room", "login", "joined", "sid"))).thenReturn(result);
        var synchronizer = new RoomRouteSynchronizer(connections, new RoomRouteRegistry(connections), redis);
        List<PresenceConnection> local = new ArrayList<>();
        for (int i = 0; i < 201; i++) {
            String account = String.valueOf(10000000 + i);
            local.add(new PresenceConnection("a" + i, account, "login", 1000));
            local.add(new PresenceConnection("b" + i, account, "login", 1000));
        }
        synchronizer.restoreBatch(local);
        verify(batch, times(2)).execute();
        verify(state, times(201)).getAllAsync(Set.of("room", "login", "joined", "sid"));
    }

    /** 首批 Redis 读取失败不能中断后续独立批次，也不能清除首批旧路由。 */
    @Test
    void isolatesFirstFailedBatch(@Mock RMapAsync<String, String> state,
            @Mock RFuture<Map<String, String>> result) {
        var sockets = mock(PresenceConnections.class);
        when(sockets.registered(org.mockito.ArgumentMatchers.any())).thenReturn(true);
        var redis = mock(RedissonClient.class);
        var batch = mock(RBatch.class);
        when(redis.createBatch()).thenThrow(new IllegalStateException()).thenReturn(batch);
        when(batch.<String, String>getMap(anyString())).thenReturn(state);
        when(result.toCompletableFuture()).thenReturn(CompletableFuture.completedFuture(Map.of()));
        when(state.getAllAsync(Set.of("room", "login", "joined", "sid"))).thenReturn(result);
        var routes = new RoomRouteRegistry(sockets);
        var sync = new RoomRouteSynchronizer(sockets, routes, redis);
        List<PresenceConnection> local = new ArrayList<>();
        for (int i = 0; i < 201; i++) {
            String id = Integer.toString(i);
            var connection = new PresenceConnection(id, id, "login", 9000);
            local.add(connection);
            routes.bind(connection, Map.of("room", "1234567", "login", "login", "joined", "1", "sid", id),
                    connection.nextRoute());
        }
        sync.restoreBatch(local);
        org.junit.jupiter.api.Assertions.assertEquals(200, routes.suspended().size());
        org.junit.jupiter.api.Assertions.assertEquals(routes.suspended(), routes.localMembers("1234567"));
        verify(batch).execute();
    }
}
