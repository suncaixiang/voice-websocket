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
@Import({BizOutboxRetryScheduler.class, com.voice.user.manager.FixedDelayJobs.class})
@MapperScan(basePackages = "com.voice", annotationClass = Mapper.class)
@SpringBootApplication(scanBasePackages = "com.voice")
public class VoiceWebsocketApplication {
    /** 出站补偿和共享业务明确绑定用户库，与 App、后台使用同一事务名称。 */
    @org.springframework.context.annotation.Bean(name = {"transactionManager", "userTransactionManager"})
    public org.springframework.jdbc.support.JdbcTransactionManager transactionManager(javax.sql.DataSource dataSource) {
        return new org.springframework.jdbc.support.JdbcTransactionManager(dataSource);
    }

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

    /** 出站批次可能等待 Redis，独立于本机过期连接回收。 */
    @org.springframework.context.annotation.Bean
    public org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor outboxRetryWorker() {
        return com.voice.user.manager.BusinessWorkers.bounded("outbox-retry", 1, 1);
    }
}
