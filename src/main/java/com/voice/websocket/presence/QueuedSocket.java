package com.voice.websocket.presence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.WebSocketSessionDecorator;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * 一条连接共用的有界发送队列。网络写入期间不持有队列锁。
 *
 * @author scx
 */
final class QueuedSocket extends WebSocketSessionDecorator {
    /** 日志不包含用户和消息载荷。 */
    private static final Logger LOG = LoggerFactory.getLogger(QueuedSocket.class);
    /** 本机共享发送资源。 */
    private final SocketWriters workers;
    /** 限制帧从入队到写出所用的总时间。 */
    private final long timeoutNanos;
    /** 包含正在写入的帧在内的总字节预算。 */
    private final int limit;
    /** 保护队列和单次调度状态。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 发送中的帧在写完前保留在队首。 */
    private final ArrayDeque<Frame> pending = new ArrayDeque<>();
    /** 当前队首超时任务。 */
    private ScheduledFuture<?> deadline;
    /** 任务已经开始执行时取消可能失效，用轮次过滤前一个空队列的超时检查。 */
    private long cycle;
    /** 已占用的字节数。 */
    private int bytes;
    /** 已摘除或已排入终止帧的连接拒绝新帧。 */
    private boolean ended;

    /**
     * 路由条件在真正写出前复核，终止帧发送后按指定状态关闭。
     *
     * @author scx
     */
    private record Frame(
            /** 原始发送内容。 */ WebSocketMessage<?> message,
            /** 写出前校验连接与房间归属。 */ BooleanSupplier valid,
            /** 仅终止帧带关闭码。 */ CloseStatus close,
            /** 单调时钟截止时间。 */ long until) {
    }

    /** 直接写入的协议应答也要复核原始连接。 */
    private final BooleanSupplier registered;

    /** 为本次连接分配独立的字节额度和超时。 */
    QueuedSocket(WebSocketSession session, SocketWriters workers, int timeout, int limit, BooleanSupplier registered) {
        super(session);
        this.registered = registered;
        this.workers = workers;
        this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeout);
        this.limit = limit;
    }

    /** hello、pong 与账号推送复用同一发送顺序。 */
    @Override
    public void sendMessage(WebSocketMessage<?> message) {
        offer(message, registered, null);
    }

    /** 仅首次入队唤醒写线程，禁止回调线程直接执行网络发送。 */
    void offer(WebSocketMessage<?> message, BooleanSupplier valid, CloseStatus close) {
        lock.lock();
        try {
            if (ended) {
                return;
            }
            int size = message.getPayloadLength();
            if (size > limit - bytes || pending.size() >= 1024) {
                abort();
                return;
            }
            ended = close != null;
            bytes += size;
            pending.addLast(new Frame(message, valid, close, System.nanoTime() + timeoutNanos));
            if (pending.size() == 1) {
                long current = ++cycle;
                deadline = workers.schedule(() -> expire(current), timeoutNanos);
                workers.write(this::drain);
            }
        } catch (RejectedExecutionException ex) {
            abort();
        } finally {
            lock.unlock();
        }
    }

    /** 同一连接始终只有一个写者，写完最后一帧与新入队互斥。 */
    private void drain() {
        Frame next = advance(null);
        while (next != null) {
            try {
                if (next.valid().getAsBoolean() && getDelegate().isOpen()) {
                    getDelegate().sendMessage(next.message());
                }
            } catch (IOException | RuntimeException ex) {
                // 底层写失败后无法确认帧序，断开后由已有恢复机制校准。
                discard();
                closeDelegate(CloseStatus.SESSION_NOT_RELIABLE);
                return;
            }
            if (next.close() != null) {
                discard();
                closeDelegate(next.close());
                return;
            }
            next = advance(next);
        }
    }

    /** 断线回调或超时可能已清空队列，迟到的写结果不能再次扣除字节。 */
    private Frame advance(Frame sent) {
        lock.lock();
        try {
            if (sent != null && sent.equals(pending.peekFirst())) {
                bytes -= pending.removeFirst().message().getPayloadLength();
                if (pending.isEmpty()) {
                    deadline.cancel(false);
                }
            }
            return pending.peekFirst();
        } finally {
            lock.unlock();
        }
    }

    /** 旧帧可能已发送，按当前队首剩余时间重新安排检查。 */
    private void expire(long current) {
        lock.lock();
        try {
            Frame head = pending.peekFirst();
            if (head == null || current != cycle) {
                return;
            }
            long remaining = head.until() - System.nanoTime();
            if (remaining > 0) {
                deadline = workers.schedule(() -> expire(current), remaining);
            } else {
                abort();
            }
        } finally {
            lock.unlock();
        }
    }

    /** 超时、超限或饱和时清除引用，在发送线程之外关闭底层连接。 */
    private void abort() {
        clear();
        workers.schedule(() -> closeDelegate(CloseStatus.SESSION_NOT_RELIABLE), 0);
    }

    /** 已断开连接上的待发送内容不再有效。 */
    void discard() {
        lock.lock();
        try {
            clear();
        } finally {
            lock.unlock();
        }
    }

    /** 调用方持有队列锁，关闭后也不允许再次排队。 */
    private void clear() {
        ended = true;
        pending.clear();
        bytes = 0;
        if (deadline != null) {
            deadline.cancel(false);
        }
    }

    /** 由标准关闭回调回收连接索引及在线状态。 */
    private void closeDelegate(CloseStatus status) {
        try {
            getDelegate().close(status);
        } catch (IOException | RuntimeException ex) {
            LOG.warn("WS 连接关闭失败 type={}", ex.getClass().getSimpleName());
        }
    }
}
