package com.voice.websocket;

import com.voice.user.manager.BizOutboxRetryScheduler;
import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * WebSocket 服务入口。端口 8082，上下文 /ws，负责启动业务出站帧的定时扫描。
 *
 * @author scx
 */
@EnableScheduling
@Import(BizOutboxRetryScheduler.class)
@MapperScan(basePackages = "com.voice", annotationClass = Mapper.class)
@SpringBootApplication(scanBasePackages = "com.voice")
public class VoiceWebsocketApplication {
    /** 启动日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(VoiceWebsocketApplication.class);

    /**
     * 启动进程。
     *
     * @param args 启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(VoiceWebsocketApplication.class, args);
        LOG.info("Server start success");
    }
}
