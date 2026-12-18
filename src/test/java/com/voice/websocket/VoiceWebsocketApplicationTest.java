package com.voice.websocket;

import com.voice.user.manager.BizOutboxRetryScheduler;
import com.voice.user.manager.MediaReviewRetryScheduler;
import com.voice.user.service.BizOutboxPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
        var scheduled = BizOutboxRetryScheduler.class.getMethod("flush").getAnnotation(Scheduled.class);
        assertEquals("PT15S", scheduled.fixedDelayString());

        // 按入口实际导入的类型装配，手动触发一轮，避免真实调度线程影响断言。
        try (var context = new AnnotationConfigApplicationContext()) {
            var publisher = mock(BizOutboxPublisher.class);
            context.registerBean(BizOutboxPublisher.class, () -> publisher);
            context.register(imports.value());
            context.refresh();
            context.getBean(BizOutboxRetryScheduler.class).flush();
            verify(publisher).flushPending();
        }
    }
}
