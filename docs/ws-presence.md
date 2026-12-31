# 在线 WebSocket 协议

客户端对接见 [ws-presence-client.md](ws-presence-client.md)。下面是协议与运维备忘。

地址：`wss://{host}/ws/presence`。本机 `ws://127.0.0.1:8082/ws/presence`。健康检查 `GET /ws/health`。

握手请求头：`Authorization: Bearer {accessToken}`。不要把 Token 放进 URL。服务端用现有登录会话校验，`renew=false`。封禁或注销拒绝握手。

成功后服务端 `connect`，下发 `hello`。客户端每 30 秒发 `ping`。连接有效期 90 秒。心跳还在就是在线，包括进后台、锁屏、后台语聊。

Access Token 30 分钟过期后，已建立的连接靠 sessionId 仍有效维持。Token 刷新不要求重连。旧设备被顶号后 session 变了，心跳拒绝并关闭。

全站心跳只续期连接，成功后先回 `pong`。随后按本机路由决定是否续房，未进房或待确认时不发起房间 Redis 请求。已确认进房时，房间服务独立核对房间号、登录、确认状态、关闭标记和截止时间。若续期被拒，重新校准该连接的路由。临时故障时保留路由，下一次心跳重试，已过期的会话无法恢复。客户端 `ping` 和 `pong` 字段保持不变。

不做「某人上线」推送。音频走 Agora。

帧 `type` 在 `PresenceFrameType`。客户端发来的标 inbound。入站按策略分发：`PresenceFrameHandler` 一个 type 一个类，`PresenceFrameDispatcher` 按 type 查找。现在只有 `PingFrameHandler`。以后加客户端帧：加枚举常量（inbound=true），再加一个 Handler。不认识或还没策略的 type 忽略，不断连接。

## 举报回执

`report_received` 复用用户出站通道。仅此类帧需要客户端持久化后回送 `report_ack`。重连时按接收人、帧类型查询最早未确认记录。确认成功后继续下一条。重复或跨账号确认不改变记录，也不触发补发。确认可早于出站发布回写，确认时清除领取令牌并转为 `ACKED`。其余事件的发布语义保持不变。详见[客户端帧示例](../../voice-app/voice-app-web/docs/report.md#系统受理回执)。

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

## 全站敏感词变更

每个实例独立订阅 Redis 频道 `{presence}:sensitive-words`。词库写入提交并完成缓存失效后发布信号。节点复用同一帧 `{"type":"sensitive_words_changed"}` 向本机所有登录连接广播。独立单线程最多再排一轮广播，连续修改可合并。Redis 恢复订阅后再次广播。现有连接的排队、超时和关闭策略保持不变。

客户端登录和重连时主动[拉取全部敏感词](../../voice-app/voice-app-web/docs/sensitive-words.md)。信号不携带词表，无离线回放或确认。

## 网关

心跳 30 秒，ALB 空闲超时建议 ≥ 90 秒。Nginx：`proxy_http_version 1.1`、`Upgrade`/`Connection`、`proxy_read_timeout` ≥ 120 秒。

## 房间广播

默认频道 `{presence}:push:room`。每个事件只发布一条 JSON，使用顶层 `eventType`、`roomNo`、`version` 和 `data`，按原报文下发。连接登记、用户加入及离开时核对已确认的登录编号，按本机房间索引分发。重订阅时恢复路由，版本跳跃时校准名单。`ROOM_DISSOLVED` 只向解散前的本机成员发送一次。`voice.ws.send-timeout-ms` 默认 10000，`voice.ws.buffer-bytes` 默认 524288。每条连接按入队顺序发送，超时从入队算起，字节预算包含正在发送的帧。超时、字节超限、单连接积压超过 1024 帧或发送线程池饱和时关闭对应连接。客户端沿用断线重连与校准流程。

连接恢复按账号去重，每批最多 200 人。重新订阅时校准本机全部连接。版本跳跃时只校准该房间 Redis 成员和本机已有路由涉及的连接，同房间并发修复共享一个结果。恢复前复核登录、进房确认、关闭标记和心跳截止时间。每条连接在读取前领取序号，已断开或已有更新读取的旧结果不再绑定。订阅恢复后向恢复前或恢复后有房间路由的连接下发 `ROOM_SYNC_REQUIRED`。

房间广播按房号进入四条有界串行队列，同一节点每帧只准备一次。普通帧实际写出前还要匹配原房间会话，退出再加入时会丢弃旧帧。队列饱和时暂停受影响的路由并登记恢复，解散可转入独立终止队列。

读取失败的账号按 1、3、10 秒加少量抖动重试。独立的低频校准会检查仍未确认的连接及临期的房间心跳索引，默认每 10 秒检查剩余 35 至 55 秒的候选。该操作只修复路由，不执行续期。未进房连接的正常心跳不增加房间查询。

## 房间变更推送

### 更新房间展示

```json
{"eventType":"ROOM_INFO_CHANGED","roomNo":"0123456","version":16,"data":{"changedFields":["roomName","announcement"],"roomName":"Night Talk","announcement":null}}
```

所有已确认在房的用户（含操作人）接收变更。按当前 `roomNo` 过滤，与成员事件共用顶层数字 `version`，忽略旧版本和重复版本。版本连续时，按 `data.changedFields` 读取 `data` 下的同名字段，直接更新页面，无需逐次查详情。上例修改了名称并清空公告，简介保持不变。

- 显式 `null` 表示清空，图片为空使用占位图。未列出的字段保持原值。忽略不认识的字段。列出的已知字段缺少对应值时，重新请求详情。
- 基础资料可能包含 `roomName`、`introduction`、`announcement`、`coverUrl`。
- 封面只推送当前可展示的 `coverUrl`，审核改变展示结果时也会通知。编辑页从详情获取原始 `coverKey`。
- 其他字段有 `backgroundKey`、`backgroundUrl`、`countryCode`、`seatCount`、`seatMode`、`queueMode`、`accessType`。设置或取消密码会更新 `accessType`，仅改密码不推送。

### 恢复房间状态

```json
{"eventType":"ROOM_SYNC_REQUIRED","roomNo":"0123456"}
```

WS 服务恢复订阅后可能发送此帧，没有 `version`。收到本房此帧、普通事件版本跳跃或长连接重连时，先请求 `GET /app/room/current`。返回为空、已切房或原房返回 `40315` 时，只清理原会话。仍在本房时，使用最新会话刷新 `POST /app/room/detail/{roomNo}` 和 `POST /app/room/members` 首页，管理员页已打开时同步刷新 `POST /app/room/admins`。丢弃旧会话的迟到响应。

### 单独通知原会话退出

```json
{"eventType":"ROOM_KICKED","roomNo":"0123456","data":{"sessionId":"sid","retryAfterSeconds":180}}
```

踢出复用个人推送频道，携带原房间会话和本房冷却秒数。仅当房间号与会话号均匹配时退出本次 RTC，保留登录与 WS。其他成员只收到 `ROOM_MEMBER_LEFT`，不撤销管理员身份。处理顺序见[被踢出房间](ws-presence-client.md#被踢出房间)。

### 拉黑导致的退房

```json
{"eventType":"ROOM_BLACKLISTED","roomNo":"0123456","data":{"sessionId":"sid"}}
```

上面是房间黑名单事件。下面是通用强制退房事件，客户端不提示个人拉黑原因。

```json
{"eventType":"ROOM_FORCED_LEAVE","roomNo":"0123456","data":{"sessionId":"sid"}}
```

以上两类帧只发给退出者，没有 `version`。仅当 `roomNo` 和 `data.sessionId` 都匹配时，退出 RTC、关闭房间和浮窗，清理本次房间会话及名单，保留登录和 WS 连接。其他成员收到 `ROOM_MEMBER_LEFT`。被拉黑者原为管理员时，还会广播 `ROOM_ADMIN_REMOVED`。
