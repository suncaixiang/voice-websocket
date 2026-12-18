package com.voice.websocket.health;

import com.voice.common.api.ApiResponse;
import com.voice.infrastructure.web.RequestIds;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 进程健康检查。不需要登录，只表示本服务可以处理请求。
 *
 * @author scx
 */
@Tag(name = "健康检查")
@RestController
public class HealthController {
    /**
     * 健康检查。网关探活用 GET /ws/health。
     */
    @Operation(summary = "健康检查", description = "不需要登录。data 为 UP 表示进程可以处理请求。")
    @GetMapping("/health")
    public ApiResponse<String> health() {
        return ApiResponse.ok("UP", RequestIds.current());
    }
}
