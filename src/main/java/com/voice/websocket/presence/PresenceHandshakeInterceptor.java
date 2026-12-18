package com.voice.websocket.presence;

import com.voice.common.security.BearerTokens;
import com.voice.common.error.BizException;
import com.voice.common.error.ErrorCode;
import com.voice.user.dataobject.UserAccountDO;
import com.voice.user.enums.AccountStatus;
import com.voice.user.manager.LoginSessions;
import com.voice.user.service.AccountService;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;

import java.util.Map;

/**
 * WebSocket 握手只认 Authorization 里的 Access Token，不放 URL。心跳不续期。
 *
 * @author scx
 */
@Component
public class PresenceHandshakeInterceptor implements HandshakeInterceptor {
    /** 日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(PresenceHandshakeInterceptor.class);
    /** 握手写入的 8 位用户号。 */
    public static final String ACCOUNT_ID = "presence.userId";
    /** 握手写入的登录会话编号。 */
    public static final String SESSION_ID = "presence.sessionId";

    /** 登录会话。 */
    @Resource
    private LoginSessions loginSessions;
    /** 账号。 */
    @Resource
    private AccountService accounts;

    @Override
    public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler wsHandler,
                                   Map<String, Object> attributes) {
        try {
            // 握手不是业务操作，不滑动续期，避免长连接把登录会话一直续下去。
            LoginSessions.AuthenticatedSession authed = loginSessions.authenticateSession(accessToken(request), false);
            UserAccountDO account = accounts.getByUserId(authed.userId());
            if (account == null || AccountStatus.CANCELLED.matches(account.getStatus())) {
                // 注销账号还可能带着旧 token。没有可用账号不能升级成长连接。
                reject(response, HttpStatus.UNAUTHORIZED);
                return false;
            }
            if (AccountStatus.BANNED.matches(account.getStatus())) {
                // 封禁和凭证失效分开。403 让客户端不要当成 token 过期去刷新。
                reject(response, HttpStatus.FORBIDDEN);
                return false;
            }
            attributes.put(ACCOUNT_ID, authed.userId());
            attributes.put(SESSION_ID, authed.sessionId());
            return true;
        } catch (BizException ex) {
            // 凭证错误用业务码对应的 HTTP 状态拒绝，不升级成 WebSocket。
            reject(response, ex.errorCode().httpStatus());
            return false;
        }
    }

    @Override
    public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler wsHandler,
                               Exception exception) {
        if (exception != null) {
            // 成功不必打日志。失败时状态码已在握手前写完，这里只留原因。
            LOG.warn("presence handshake failed", exception);
        }
    }

    /** 仅从握手请求头提取 Bearer 凭证，格式检查通过后再查询登录态。 */
    private static String accessToken(ServerHttpRequest request) {
        String token = BearerTokens.parse(request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
        // 沿用握手层的错误码，格式非法时不访问登录存储。
        if (token == null) {
            throw new BizException(ErrorCode.TOKEN_MISSING);
        }
        if (token.isEmpty()) {
            throw new BizException(ErrorCode.ACCESS_TOKEN_INVALID_OR_EXPIRED);
        }
        return token;
    }

    /** 拒绝握手并禁止中间层缓存本次鉴权结果。 */
    private static void reject(ServerHttpResponse response, HttpStatus status) {
        response.setStatusCode(status);
        // 鉴权失败不能被缓存，否则后面的合法握手会被中间层直接拒掉。
        response.getHeaders().set(HttpHeaders.CACHE_CONTROL, "no-store");
    }
}
