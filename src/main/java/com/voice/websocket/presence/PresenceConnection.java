package com.voice.websocket.presence;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 本机一条已登记的在线连接。底层 socket 由 PresenceConnections 持有。
 *
 * @author scx
 */
public class PresenceConnection {
    /** 服务端连接编号。 */
    private final String connId;
    /** 8 位用户号。 */
    private final String user;
    /** 登录会话编号。 */
    private final String loginSessionId;
    /** 本条连接到期时间，Unix 毫秒。 */
    private final AtomicLong deadline;
    /** 每次发起路由读取或断线时递增，防止迟到快照覆盖后续切房。 */
    private final AtomicLong routeSequence = new AtomicLong();

    /** 读取前预约本次路由序号。 */
    long nextRoute() {
        return routeSequence.incrementAndGet();
    }

    /** 绑定时只接受最后一次发起的读取。 */
    boolean currentRoute(long sequence) {
        return routeSequence.get() == sequence;
    }

    /**
     * 登记一条本机连接。
     *
     * @param connectionId 服务端连接编号
     * @param userId       8 位用户号
     * @param sessionId    登录会话编号
     * @param expireAt     到期时间，Unix 毫秒
     */
    public PresenceConnection(String connectionId, String userId, String sessionId, long expireAt) {
        this.connId = connectionId;
        this.user = userId;
        this.loginSessionId = sessionId;
        this.deadline = new AtomicLong(expireAt);
    }

    /**
     * 服务端连接编号。
     */
    public String connectionId() {
        return connId;
    }

    /**
     * 8 位用户号。
     */
    public String userId() {
        return user;
    }

    /**
     * 登录会话编号。
     */
    public String sessionId() {
        return loginSessionId;
    }

    /**
     * 本条连接到期时间，Unix 毫秒。
     */
    public long expireAt() {
        return deadline.get();
    }

    /**
     * 心跳成功后刷新本地到期时间。
     *
     * @param expireAt 新的到期时间，Unix 毫秒
     */
    public void expireAt(long expireAt) {
        this.deadline.set(expireAt);
    }
}
