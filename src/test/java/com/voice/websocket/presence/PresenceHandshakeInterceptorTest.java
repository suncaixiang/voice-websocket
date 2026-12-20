package com.voice.websocket.presence;

import com.voice.common.error.BizException;
import com.voice.common.error.ErrorCode;
import com.voice.user.dataobject.UserAccountDO;
import com.voice.user.enums.AccountStatus;
import com.voice.user.manager.LoginSessions;
import com.voice.user.service.AccountService;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.WebSocketHandler;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 握手只认 Bearer Access Token，封禁和注销拒绝。
 *
 * @author scx
 */
class PresenceHandshakeInterceptorTest {
    @Test
    void missingTokenIsRejected() {
        PresenceHandshakeInterceptor interceptor = interceptor(sessions(), accounts(normal()));
        ServerHttpResponse response = mock(ServerHttpResponse.class);
        HttpHeaders headers = new HttpHeaders();
        when(response.getHeaders()).thenReturn(headers);
        ServerHttpRequest request = mock(ServerHttpRequest.class);
        when(request.getHeaders()).thenReturn(new HttpHeaders());
        assertFalse(interceptor.beforeHandshake(request, response, mock(WebSocketHandler.class), new HashMap<>()));
        org.mockito.Mockito.verify(response).setStatusCode(HttpStatus.UNAUTHORIZED);
    }

    /** 错误的认证方案无需查询 Redis，不能把错误凭证当作匿名握手。 */
    @Test
    void malformedTokenDoesNotReachSessionStore() {
        LoginSessions sessions = sessions();
        var interceptor = interceptor(sessions, accounts(normal()));
        ServerHttpResponse response = mock(ServerHttpResponse.class);
        when(response.getHeaders()).thenReturn(new HttpHeaders());
        ServerHttpRequest request = mock(ServerHttpRequest.class);
        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.AUTHORIZATION, "Basic invalid");
        when(request.getHeaders()).thenReturn(headers);
        assertFalse(interceptor.beforeHandshake(request, response, mock(WebSocketHandler.class), new HashMap<>()));
        org.mockito.Mockito.verifyNoInteractions(sessions);
        org.mockito.Mockito.verify(response).setStatusCode(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void validTokenWritesAccountAndSession() {
        LoginSessions sessions = sessions();
        when(sessions.authenticateSession(anyString(), anyBoolean()))
                .thenReturn(new LoginSessions.AuthenticatedSession("11", "sess-1"));
        PresenceHandshakeInterceptor interceptor = interceptor(sessions, accounts(normal()));
        ServerHttpResponse response = mock(ServerHttpResponse.class);
        when(response.getHeaders()).thenReturn(new HttpHeaders());
        Map<String, Object> attributes = new HashMap<>();
        assertTrue(interceptor.beforeHandshake(bearer(), response, mock(WebSocketHandler.class), attributes));
        assertEquals("11", attributes.get(PresenceHandshakeInterceptor.ACCOUNT_ID));
        assertEquals("sess-1", attributes.get(PresenceHandshakeInterceptor.SESSION_ID));
    }

    @Test
    void bannedAccountIsForbidden() {
        LoginSessions sessions = sessions();
        when(sessions.authenticateSession(anyString(), anyBoolean()))
                .thenReturn(new LoginSessions.AuthenticatedSession("11", "sess-1"));
        UserAccountDO banned = normal();
        banned.setStatus(AccountStatus.BANNED.name());
        PresenceHandshakeInterceptor interceptor = interceptor(sessions, accounts(banned));
        ServerHttpResponse response = mock(ServerHttpResponse.class);
        when(response.getHeaders()).thenReturn(new HttpHeaders());
        assertFalse(interceptor.beforeHandshake(bearer(), response, mock(WebSocketHandler.class), new HashMap<>()));
        org.mockito.Mockito.verify(response).setStatusCode(HttpStatus.FORBIDDEN);
    }

    @Test
    void expiredTokenIsUnauthorized() {
        LoginSessions sessions = sessions();
        when(sessions.authenticateSession(anyString(), anyBoolean()))
                .thenThrow(new BizException(ErrorCode.ACCESS_TOKEN_INVALID_OR_EXPIRED));
        PresenceHandshakeInterceptor interceptor = interceptor(sessions, accounts(normal()));
        ServerHttpResponse response = mock(ServerHttpResponse.class);
        when(response.getHeaders()).thenReturn(new HttpHeaders());
        assertFalse(interceptor.beforeHandshake(bearer(), response, mock(WebSocketHandler.class), new HashMap<>()));
        org.mockito.Mockito.verify(response).setStatusCode(HttpStatus.UNAUTHORIZED);
    }

    private static PresenceHandshakeInterceptor interceptor(LoginSessions sessions, AccountService accounts) {
        PresenceHandshakeInterceptor interceptor = new PresenceHandshakeInterceptor();
        ReflectionTestUtils.setField(interceptor, "loginSessions", sessions);
        ReflectionTestUtils.setField(interceptor, "accounts", accounts);
        return interceptor;
    }

    private static LoginSessions sessions() {
        return mock(LoginSessions.class);
    }

    private static AccountService accounts(UserAccountDO account) {
        AccountService service = mock(AccountService.class);
        when(service.loginStatus("11")).thenReturn(account == null ? null : account.getStatus());
        return service;
    }

    private static UserAccountDO normal() {
        UserAccountDO account = new UserAccountDO();
        account.setId(11L);
        account.setStatus(AccountStatus.NORMAL.name());
        return account;
    }

    private static ServerHttpRequest bearer() {
        ServerHttpRequest request = mock(ServerHttpRequest.class);
        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.AUTHORIZATION, "Bearer " + LoginSessions.newToken(new java.security.SecureRandom()));
        when(request.getHeaders()).thenReturn(headers);
        return request;
    }
}
