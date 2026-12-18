# 在线 WebSocket 协议

客户端对接见 [ws-presence-client.md](ws-presence-client.md)。下面是协议与运维备忘。

地址：`wss://{host}/ws/presence`。本机 `ws://127.0.0.1:8082/ws/presence`。健康检查 `GET /ws/health`。

握手请求头：`Authorization: Bearer {accessToken}`。不要把 Token 放进 URL。服务端用现有登录会话校验，`renew=false`。封禁或注销拒绝握手。

成功后服务端 `connect`，下发 `hello`。客户端每 30 秒发 `ping`。连接有效期 90 秒。心跳还在就是在线，包括进后台、锁屏、后台语聊。

Access Token 30 分钟过期后，已建立的连接靠 sessionId 仍有效维持。Token 刷新不要求重连。旧设备被顶号后 session 变了，心跳拒绝并关闭。

全站心跳只续期连接，成功后先回 `pong`。随后按本机路由决定是否续房，未进房或待确认时不发起房间 Redis 请求。已确认进房时，房间服务独立核对房间号、登录、确认状态、关闭标记和截止时间。若续期被拒，重新校准该连接的路由。临时故障时保留路由，下一次心跳重试，已过期的会话无法恢复。客户端 `ping` 和 `pong` 字段保持不变。

不做「某人上线」推送。音频走 Agora。

帧 `type` 在 `PresenceFrameType`。客户端发来的标 inbound。入站按策略分发：`PresenceFrameHandler` 一个 type 一个类，`PresenceFrameDispatcher` 按 type 查找。现在只有 `PingFrameHandler`。以后加客户端帧：加枚举常量（inbound=true），再加一个 Handler。不认识或还没策略的 type 忽略，不断连接。

## 文本 JSON

```text
S->C  {"type":"hello","connectionId":"...","heartbeatIntervalSec":30,"expireAt":1760000000000}
C->S  {"type":"ping"}
S->C  {"type":"pong","expireAt":1760000000900}
S->C  {"type":"kick","reason":"REPLACED"|"LOGOUT"|"UNAUTHORIZED"}
```

`connectionId` 由服务端生成。客户端消息里不用带用户 id。ping 可以不带 connectionId，服务端用这条 socket 已绑定的连接。

收到 `kick` 后同时检查原因和关闭码。`REPLACED` 或 `LOGOUT` 时停止重连。`UNAUTHORIZED` 按[客户端协议](ws-presence-client.md)区分会话失效、服务关闭和心跳超时。

## Flutter 重连

指数退避，1 秒起，封顶 15 秒。新连接先收到 `hello` 再停旧 socket。前台、后台、锁屏都继续 ping。

同设备重连允许新旧连接短暂重叠。旧连接断开不得删新连接。迟到心跳、已失效会话不得把人拉回在线。

## 跨实例踢人

新登录或退出走同一 Redis 的 Pub/Sub 频道 `{presence}:kick`。新协议发 userId|旧登录编号|TARGET_REPLACED 或 TARGET_LOGOUT，各实例只关目标登录。客户端仍收到 REPLACED 或 LOGOUT。先升级全部 WebSocket 实例再上线生产者。连接不用粘滞。

## 跨实例业务推送

关注和红点走另一条 Redis Pub/Sub 频道 `{presence}:push`，与 `{presence}:kick` 分开。载荷是 `userId|{frameJson}`，userId 为 8 位用户号。各实例只给本机该用户的连接发文本帧，不关连接，不改 presence TTL。推送失败不能把人标离线。人离线时红点只落 MySQL，重连后拉 `GET /red-dot/list`。

进程关机时对本实例连接逐个 disconnect。连接默认 90 秒过期。全站索引每 30 秒[按批清理](../../voice-core/docs/presence.md)，默认每批 500 人、每轮最多 20 批，耗时达到 100 毫秒就不再启动下一批。未清完的过期索引不会被计入在线人数。

## 网关

心跳 30 秒，ALB 空闲超时建议 ≥ 90 秒。Nginx：`proxy_http_version 1.1`、`Upgrade`/`Connection`、`proxy_read_timeout` ≥ 120 秒。

## 房间广播

默认频道 `{presence}:push:room`。每个事件只发布一条 JSON，使用顶层 `eventType`、`roomNo`、`version` 和 `data`，按原报文下发。连接登记、用户加入及离开时核对已确认的登录编号，按本机房间索引分发。重订阅时恢复路由，版本跳跃时校准名单。`ROOM_DISSOLVED` 只向解散前的本机成员发送一次。`voice.ws.send-timeout-ms` 默认 10000，`voice.ws.buffer-bytes` 默认 524288。超限关闭慢连接。

连接恢复按账号去重，每批最多 200 人。重新订阅时校准本机全部连接。版本跳跃时只校准该房间 Redis 成员和本机已有路由涉及的连接，同房间并发修复共享一个结果。恢复前复核登录、进房确认、关闭标记和心跳截止时间。每条连接在读取前领取序号，已断开或已有更新读取的旧结果不再绑定。客户端帧协议不变。
