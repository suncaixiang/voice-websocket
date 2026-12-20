package com.voice.websocket;

import com.voice.user.manager.BizOutboxRetryScheduler;
import com.voice.user.manager.MediaReviewRetryScheduler;
import com.voice.user.service.BizOutboxPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * 验证 WebSocket 启动出站扫描并保持与 App 机审任务的隔离。
 *
 * @author scx
 */
class VoiceWebsocketApplicationTest {
    /** 入口显式启用出站调度，单次扫描只调用一次发布服务。 */
    @Test
    void importsOutboxRetryWithoutMediaReview() throws NoSuchMethodException {
        assertNotNull(VoiceWebsocketApplication.class.getAnnotation(EnableScheduling.class));
        var imports = VoiceWebsocketApplication.class.getAnnotation(Import.class);
        assertNotNull(imports);
        var components = Arrays.asList(imports.value());
        assertTrue(components.contains(BizOutboxRetryScheduler.class));
        assertFalse(components.contains(MediaReviewRetryScheduler.class));
        assertNotNull(BizOutboxRetryScheduler.class.getMethod("start")
                .getAnnotation(org.springframework.context.event.EventListener.class));
        var componentsList = Arrays.asList(imports.value());
        for (Class<?> task : java.util.List.of(com.voice.user.manager.UserRelationRecalcScheduler.class,
                com.voice.user.im.ImRegisterScheduler.class, com.voice.user.manager.CountryDatabaseUpdater.class)) {
            assertFalse(componentsList.contains(task));
            assertFalse(org.springframework.core.annotation.AnnotatedElementUtils.hasAnnotation(
                    task, org.springframework.stereotype.Component.class));
        }
        try (var context = new AnnotationConfigApplicationContext()) {
            var publisher = mock(BizOutboxPublisher.class);
            context.registerBean(BizOutboxPublisher.class, () -> publisher);
            context.register(BizOutboxRetryScheduler.class);
            var worker = new org.springframework.core.task.SyncTaskExecutor();
            context.registerBean("outboxRetryWorker", org.springframework.core.task.TaskExecutor.class, () -> worker);
            // 与正式入口一样启用 Spring 的计时器装配，只捕获投递，不启动真实业务任务。
            context.register(org.springframework.scheduling.annotation.SchedulingConfiguration.class,
                    org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration.class);
            var jobs = mock(com.voice.user.manager.FixedDelayJobs.class);
            context.registerBean(com.voice.user.manager.FixedDelayJobs.class, () -> jobs);
            context.refresh();
            assertNotNull(context.getBean(org.springframework.scheduling.TaskScheduler.class));
            context.getBean(BizOutboxRetryScheduler.class).start();
            var job = org.mockito.ArgumentCaptor.forClass(Runnable.class);
            verify(jobs).repeat(org.mockito.ArgumentMatchers.eq("outbox"),
                    org.mockito.ArgumentMatchers.eq(java.time.Duration.ofSeconds(15)),
                    org.mockito.ArgumentMatchers.same(worker), job.capture());
            job.getValue().run();
            verify(publisher).flushPending();
        }
    }
}
