# 客户端在线长连接

本文给 App 对接。协议仓库是 `voice-websocket`。在线状态只表示「这条登录会话上还有有效心跳」，不做「某人上线」推送。语聊音频走 Agora，不走这条连接。

测试环境：`wss://api-test.aerynlabs.com/ws/presence`  
本机：`ws://127.0.0.1:8082/ws/presence`  
健康检查（HTTP）：`GET /ws/health`，成功时 `data` 为 `UP`

登录、刷新凭证仍走 `/app`。重连与 HTTP 请求共用[同一个刷新任务](../../voice-app/voice-app-web/docs/token-auth.md)。刷新返回 `40906` 时，停止重试旧凭证，保留最新凭证或等待正在进行的刷新。取得最新 Access Token 后再握手。无法取得最新凭证时重新登录。

## 什么时候连

登录成功、本地 Access Token 仍有效时，建立 **一条** 长连接，跟着整个 App 生命周期走。进后台、锁屏、后台语聊都保持心跳。不要每个页面各连一条。

退出登录、被顶号、账号封禁时关掉连接，并且不要自动重连。

```mermaid
flowchart TD
  start[进入已登录态] --> token{Access Token}
  token -->|有效| connect[握手连 WS]
  token -->|过期| refresh["POST /app/auth/refresh"]
  refresh -->|成功| connect
  refresh -->|40906| latest[保留或等待最新凭证] -->|取得新凭证| connect
  refresh -->|40104 40105 40106| login[清凭证并登录]
  connect -->|hello| ping[按间隔发 ping]
  ping -->|pong| ping
  connect -->|握手 HTTP 401| refresh
  connect -->|握手 HTTP 403| banned[停在封禁页]
  ping -->|kick REPLACED 或 LOGOUT| stop[关掉连接，不要自动重连]
  ping -->|kick UNAUTHORIZED 且关闭码 1008| refresh
  ping -->|网络断开 / 关闭码 1001 / 4500| backoff[指数退避重连]
```

## 握手

原生 iOS / Android 在握手 HTTP 请求头里带 Access Token。不要把 Token 放进 URL。这条连接 **不需要** `X-Device-Id`、`X-App-Version`、`X-Platform`。

```text
Authorization: Bearer {accessToken}
```

Flutter 示例（`IOWebSocketChannel`，仅原生；浏览器 WebSocket 不能自定义头，本项目不走浏览器）：

```dart
final channel = IOWebSocketChannel.connect(
  Uri.parse('wss://api-test.aerynlabs.com/ws/presence'),
  headers: {'Authorization': 'Bearer $accessToken'},
);
```

握手失败时连接不会升级，只有 HTTP 状态：

| HTTP | 原因 | 下一步 |
|---|---|---|
| 401 | 没带 Token、Token 无效或过期、账号已注销 | 按 `40103` 刷新一次再连；刷新失败则清凭证并登录 |
| 403 | 账号已封禁 | 停在封禁页，不要重连 |

握手成功后服务端登记连接，并立刻下发第一帧 `hello`。没收到 `hello` 之前不要发 `ping`，也不要停掉旧 socket。

Access Token 大约 30 分钟过期。**已经连上的 socket 不靠 Token 续命**，靠登录会话 `sessionId`。刷新 Token 成功后不要主动重连。只有断线后再次握手才需要一张仍有效的 Access Token。

## 帧

全部是文本 JSON。客户端发送 `ping` 保活，收到举报受理回执时再发 `report_ack`，无需另发订阅帧或用户号。收到消息后先区分顶层字段，忽略不认识的事件和字段。

- 有 `eventType` 时按大写房间事件分发。房间帧没有 `type`。有数字 `version` 时按 `roomNo` 和版本去重。`ROOM_SYNC_REQUIRED`、`ROOM_KICKED`、`ROOM_FORCED_LEAVE` 和 `ROOM_BLACKLISTED` 单独处理。
- 有 `type` 时按小写类型分发。`hello`、`pong`、`kick` 是连接控制帧。`red_dot_changed`、`user_relation_changed`、`user_followed`、`moment_publish_result`、`report_received` 按字符串 `eventId` 去重。

所有业务帧都不能代替 `ping`。心跳维持已确认的房间在线状态，不会延长尚未确认的进房申请。

服务端空字段可能是 `null`，按 `type` 读用到的字段即可。

### hello（服务端 → 客户端）

握手成功后的第一帧。用这里的间隔起心跳定时器。记下 `connectionId` 便于排障，后续 `ping` **不必**回传。

```json
{
  "type": "hello",
  "connectionId": "服务端生成的连接编号",
  "heartbeatIntervalSec": 30,
  "expireAt": 1760000000000
}
```

| 字段 | 含义 |
|---|---|
| connectionId | 本条 socket 的编号，服务端生成 |
| heartbeatIntervalSec | 客户端发 ping 的间隔，秒。按这个值定时，不要写死 30 |
| expireAt | 本条连接到期的 Unix 毫秒。每次 pong 会更新 |

### ping（客户端 → 服务端）

每 `heartbeatIntervalSec` 秒发一次。可以只有 `type`。

```json
{ "type": "ping" }
```

### pong（服务端 → 客户端）

心跳被接受。用新的 `expireAt` 更新本地到期时间。

```json
{
  "type": "pong",
  "expireAt": 1760000000900
}
```

心跳被拒绝时不会回 `pong`，会先下发 `kick` 再关连接。

### sensitive_words_changed（服务端 → 全部登录连接）

```json
{"type":"sensitive_words_changed"}
```

包括游客和房外用户。收到后调用 `POST /app/sensitive-words/list` 全量替换本地词库。没有 `eventId`、版本或词表，无需确认。断线期间不补发，首次连接或重连收到 `hello` 后主动同步。失败保留旧词库，成功得到 `[]` 才清空。详见[敏感词对接](../../voice-app/voice-app-web/docs/sensitive-words.md)。

### red_dot_changed（服务端 → 客户端）

关注变化后推红点。版本是字符串。人离线时不推，只落 MySQL；登录、重连、回前台仍要 `GET /app/red-dot/list`。

```json
{
  "type": "red_dot_changed",
  "eventId": "81001",
  "redDots": [
    {
      "type": "FOLLOWER",
      "hasRedDot": true,
      "latestVersion": "3",
      "readVersion": "1",
      "unreadCount": 2
    }
  ]
}
```

### moment_publish_result（服务端 → 动态作者）

带图动态审核结束或人工改判改变发布结果时发送。按字符串 `eventId` 去重。`data.momentId` 对应动态列表项的 `id`。发布接口成功时不返回动态 ID。

```json
{
  "type": "moment_publish_result",
  "eventId": "81004",
  "data": {"momentId": 1001, "status": "FAILED"}
}
```

- `COMPLETED` 清除上传中状态，刷新动态详情。
- `FAILED` 移除动态，可选弹窗提示「上传失败」。
- 离线期间错过通知时，重新进入个人主页或恢复连接后刷新当前主页，无需补弹窗。

### 举报受理回执

收到 `report_received` 后，保存系统消息并发送 `report_ack`。帧示例、去重及重连补发见[举报功能前端对接文档](../../voice-app/voice-app-web/docs/report.md#系统受理回执)。

### user_relation_changed / user_followed（服务端 → 客户端）

关系变化和「有人关注了我」。`userId` 是对方 8 位号。`relationStatus` 是接收者视角：`0` 无、`1` 已关注、`2` 被关注、`3` 好友。取关不推。忽略未知字段。

```json
{
  "type": "user_followed",
  "eventId": "81003",
  "userId": "37261948",
  "relationStatus": 2
}
```

### 房间广播（服务端 → 客户端）

```json
{
  "eventType": "ROOM_MEMBER_JOINED",
  "roomNo": "4829173",
  "version": 13,
  "data": { "userId": "37261949", "onlineCount": 4, "roomRole": "MEMBER" }
}
```

`roomNo` 是 7 位字符串。`version` 是该房间的数字版本，`data.onlineCount` 是事件发生后的在房人数。`data.userId` 指变动的目标用户。事件不含昵称或头像，缺少展示资料时重新请求名单。

- `ROOM_MEMBER_JOINED` 表示已确认进房，`data.roomRole` 是进房身份。
- `ROOM_MEMBER_LEFT` 表示离房，不含 `roomRole`。管理员离房后仍保留身份。
- `ROOM_ADMIN_ADDED` 和 `ROOM_ADMIN_REMOVED` 分别携带 `ADMIN` 和 `MEMBER`。撤销对象可能已经离线，不能因此把用户加入在线列表。
- `ROOM_DISSOLVED` 表示整房解散，不会逐个推送离房事件。仅清理该房间的状态，退出 RTC、关闭浮窗并丢弃名单、游标和房间会话。保持正常登录和长连接。

```json
{
  "eventType": "ROOM_DISSOLVED",
  "roomNo": "4829173",
  "version": 16,
  "data": { "userId": "", "onlineCount": 0 }
}
```

### kick（服务端 → 客户端）

服务端主动踢人。先到这一帧，随后连接关闭。

```json
{
  "type": "kick",
  "reason": "REPLACED"
}
```

`reason` 只有这三种：

| reason | 何时 | 客户端 |
|---|---|---|
| REPLACED | 同一账号在别的设备登录，当前登录失效 | 关掉连接，**不要**自动重连。清凭证并回到登录，和 HTTP `40105` 相同 |
| LOGOUT | 本账号退出或注销 | 关掉连接，**不要**自动重连 |
| UNAUTHORIZED | 握手后校验失败、心跳时会话已失效、本条连接过期、或进程关机 | 看下面的关闭码 |

## 关闭码与重连

先看有没有 `kick`，再看 WebSocket 关闭码。

| 情况 | 关闭码 | 是否自动重连 |
|---|---|---|
| `kick` `REPLACED` / `LOGOUT` | 1008 | 否。重新登录拿到新 Token 后再连 |
| `kick` `UNAUTHORIZED` | 1008 | 会话失效。先刷新 Access Token，成功后再连一次；刷新失败则登录 |
| `kick` `UNAUTHORIZED` | 1001 | 服务端关机。指数退避重连 |
| `kick` `UNAUTHORIZED` | 4500 | 超过 `expireAt` 仍没心跳。短延迟后重连 |
| 没有 `kick`，网络断开、`1006`、传输错误 | 任意 | 指数退避重连 |
| 握手 HTTP 401 | 连不上 | 刷新 Token 后再握一次 |
| 握手 HTTP 403 | 连不上 | 否 |

指数退避：1 秒起，翻倍，封顶 15 秒。重连时用 **当前有效的 Access Token** 重新握手。

同设备重连允许新旧 socket 短暂重叠：

1. 先开新连接。
2. 新连接收到 `hello` 之后，再停旧 socket。
3. 旧连接在重叠期间继续 ping，不要提前停心跳。

前台、后台、锁屏都继续 ping。连上之后保持一条连接即可。

## 在线状态怎么展示

长连接只负责「我还在线」。别人是否在线，读 HTTP 接口里的 `online`，不会推「某人上线」。

| 接口 | 字段 |
|---|---|
| `GET /app/auth/account` | 自己的 `online` |
| `GET /app/user/account/{userId}` | 对方的 `online` |
| 动态列表 / 详情 | 作者的 `MomentVO.online` |

`true` 表示该用户当前有仍有效的实时连接。刚登录、还没收到 `hello` 时，自己的 `online` 经常是 `false`，属正常。

这些接口读 Redis 失败时返回业务码 `50301`，HTTP 503。这时不要把列表里的人改成离线，保持上次结果或稍后重试。

## 不要做的事

- 不要把 Token 放进 URL 或 ping 体。
- 不要在 `ping` 里带 `userId`、`accountId`。
- 不要按 JVM / 手机时钟自己算在线；展示以 HTTP 的 `online` 为准，保活用 `hello` 里的间隔。
- 不要收到任意 `kick` 都当掉线重连。`REPLACED` 和 `LOGOUT` 必须停。
- 不要刷新 Token 成功后主动拆掉现有 socket。
- 不要用这条连接传语音。

## 重复与漏帧

1. 关注和红点通知用字符串 `eventId` 去重。一次关注可产生多条不同事件，不能按用户号去重。重连后拉取 `GET /app/red-dot/list`。
2. 忽略其他房间的帧。以当前房间已确认的最新状态为准，忽略重复或更旧的版本。收到更新的 `ROOM_DISSOLVED` 时直接清理，即使版本不连续也不必等待补帧。
3. 普通房间事件版本出现跳跃、断线重连或恢复浮窗时，请求 `GET /app/room/current`。未确认在房或原房已解散时清理原房。仍在房时使用返回的 `sessionId` 作为 `X-Room-Session-Id`，刷新 `POST /app/room/detail/{roomNo}` 和 `POST /app/room/members` 首页，打开管理员页时再拉 `POST /app/room/admins`。不要用旧请求的响应覆盖新会话。
4. 名单翻页遇到 `40905` 时清空旧页和游标。恢复时如需新 RTC 凭证，按[房间会话约定](../../voice-app/voice-app-web/docs/room-members.md)向同房续签。服务端不会回放断线期间的房间事件。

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

### 强制退出指定会话

```json
{"eventType":"ROOM_FORCED_LEAVE","roomNo":"0123456","data":{"sessionId":"sid"}}
```

用户单播，未携带版本号。仅当房间号与会话号都匹配时取消待确认、退出 RTC、关闭本次房间及浮窗。保留登录和 WS 连接，不提示具体原因。忽略已切换或重新进房前的旧会话通知。

### 被踢出房间

```json
{"eventType":"ROOM_KICKED","roomNo":"0123456","data":{"sessionId":"sid","retryAfterSeconds":180}}
```

仅发给被踢用户，没有 `version`。只在 `roomNo` 和 `data.sessionId` 均匹配时立即退出 RTC、关闭房间及浮窗，丢弃原会话和语音凭证，保留业务登录和 WS 连接。忽略旧会话的迟到通知。此事件与登录控制帧 `type=kick` 分开处理。

按 `data.retryAfterSeconds` 提示本房冷却时间。再次申请或确认时收到 `40323`，按接口返回的剩余秒数更新提示。其他成员仅收到 `ROOM_MEMBER_LEFT`，管理员保留身份。详见[踢出房间](../../voice-app/voice-app-web/docs/room-members.md#踢出房间)。

### 被拉黑退房

```json
{"eventType":"ROOM_BLACKLISTED","roomNo":"0123456","data":{"sessionId":"sid"}}
```

此帧单独发给被拉黑者，没有 `version`。仅当 `roomNo` 和 `data.sessionId` 都匹配时，退出 RTC、关闭房间和浮窗，清理本次房间会话及名单，保留登录和 WS 连接。其他成员收到 `ROOM_MEMBER_LEFT`。被拉黑者原为管理员时，还会广播 `ROOM_ADMIN_REMOVED`。
