package com.voice.websocket.presence;

import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Instant;
import java.util.concurrent.ScheduledFuture;

/**
 * 本实例共享的发送资源。限时检查独立于写线程，底层阻塞时仍可关闭慢连接。
 *
 * @author scx
 */
final class SocketWriters {
    /** 只有从空队列变成非空的连接才占用一个待执行位置。 */
    private final ThreadPoolTaskExecutor writes = new ThreadPoolTaskExecutor();
    /** 每条非空连接仅登记一个队首超时任务，取消后立刻释放引用。 */
    private final ThreadPoolTaskScheduler deadlines = new ThreadPoolTaskScheduler();

    SocketWriters() {
        // 使用 Spring 默认拒绝策略，队列饱和时交由对应连接处理。
        writes.setDaemon(true);
        writes.setCorePoolSize(8);
        writes.setMaxPoolSize(8);
        writes.setQueueCapacity(2048);
        writes.setThreadNamePrefix("ws-write-");
        writes.setWaitForTasksToCompleteOnShutdown(true);
        writes.setAwaitTerminationSeconds(2);
        writes.initialize();
        deadlines.setPoolSize(2);
        deadlines.setThreadNamePrefix("ws-limit-");
        deadlines.setRemoveOnCancelPolicy(true);
        deadlines.initialize();
    }

    /** 队列饱和由调用者隔离这条连接，不占用消息订阅线程。 */
    void write(Runnable task) {
        writes.execute(task);
    }

    /** 同时覆盖等待工作线程和实际网络发送的耗时。 */
    ScheduledFuture<?> schedule(Runnable task, long nanos) {
        return deadlines.schedule(task, Instant.now().plusNanos(nanos));
    }

    /** 关机先发出已登记的终止帧，再停止超时检测。 */
    void stop() {
        writes.shutdown();
        deadlines.shutdown();
    }
}
