package com.voice.websocket.presence;

import com.voice.user.manager.BusinessWorkers;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 按房间号分配有限的串行队列。独立处理解散溢出和订阅恢复。
 *
 * @author scx
 */
final class RoomBroadcastWorkers {
    /** 同一个房间正常投递始终使用同一队列。 */
    private final List<ThreadPoolTaskExecutor> queues = List.of(
            worker("room-frame-a", 256), worker("room-frame-b", 256),
            worker("room-frame-c", 256), worker("room-frame-d", 256));
    /** 普通队列饱和时仍可处理解散。 */
    private final ThreadPoolTaskExecutor terminal = worker("room-terminal", 64);
    /** 重订阅、失败重试和临期校准各允许一轮排队，避免占用会话过期清理线程。 */
    private final ThreadPoolTaskExecutor repairs = worker("room-recovery", 3);
    /** 拒绝或重新订阅时合并本机全量校准。新缺口在修复期间出现时再跑一轮。 */
    private final AtomicBoolean required = new AtomicBoolean();

    /** 使用与业务队列相同的拒绝策略，不在订阅线程执行广播。 */
    private static ThreadPoolTaskExecutor worker(String name, int capacity) {
        var worker = BusinessWorkers.bounded(name, 1, capacity);
        worker.setDaemon(true);
        worker.initialize();
        return worker;
    }

    /** 满队列由监听器按事件类型安排补偿。 */
    void submit(String room, Runnable work) {
        queues.get(Math.floorMod(room.hashCode(), queues.size())).execute(work);
    }

    /** 解散兜底任务无需查询 Redis。 */
    void terminate(Runnable work) {
        terminal.execute(work);
    }

    /** 低频恢复的执行器，调度线程只负责投递。 */
    org.springframework.core.task.TaskExecutor recoveryWorker() {
        return repairs;
    }

    /** 排队期间合并唤醒，上一轮开始后可以登记下一轮。 */
    void recover(Runnable work) {
        if (!required.compareAndSet(false, true)) {
            return;
        }
        try {
            repairs.execute(() -> {
                required.set(false);
                work.run();
            });
        } catch (TaskRejectedException ex) {
            required.set(false);
            throw ex;
        }
    }

    /** 注销订阅后停止本机队列。 */
    void stop() {
        queues.forEach(ThreadPoolTaskExecutor::shutdown);
        terminal.shutdown();
        repairs.shutdown();
    }
}
