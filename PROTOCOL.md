# Alma-style E2E Relay Protocol — `relay-e2e/v1`

沉淀自 Alma v0.4.213 逆向（经作者 yetone 许可；协议常量原值 `alma-relay-e2e/v1`）。
本文档是规范：服务器、桌面 agent、手机 client 三方都按此实现，互相兼容。

## 0. 角色

```
┌──────────┐  出站 WS (注册一次,常驻)     ┌─────────────┐   出站 WS (用时连)    ┌────────┐
│ Desktop  │ ────────────────────────▶ │    Relay     │ ◀────────────────── │ Phone  │
│ agent    │   /agent?th=<tokenHash>   │  (盲转字节)   │  /c/<rt>/__e2e__    │ client │
└──────────┘                           └─────────────┘                      └────────┘
     │                                                                        │
     └───────────────── E2E 加密隧道（relay 只见密文）──────────────────────────┘
```

- **Desktop agent**：内网里的机器。向 relay 建立一条常驻出站 WebSocket 并注册；收到隧道帧后代理到本地 `127.0.0.1:<localPort>`（HTTP 与 WS）。
- **Relay**：只做配对路由与字节盲转。**永远看不到明文**（E2E 模式下）。
- **Phone client**：在外网的设备。与 desktop 在 relay 上会合，跑 E2E 握手，然后在加密隧道内收发 HTTP/WS 帧。

## 1. 配对凭证

| 值 | 生成 | 用途 |
|---|---|---|
| `code` | `randomBytes(32).toString("base64url")` | 共享密钥（PSK）。只存在于两端，永不上传 |
| `routingToken` | `HKDF-SHA256(code, salt="relay-e2e/v1/routing", info=∅, 128bit)` → base64url | 手机连接用的路由键；relay 日志只见它 |
| `tokenHash` | `sha256hex(routingToken)` | desktop 注册用的路由键 |

routingToken 是 code 的确定性派生 —— 拿到 code 即可算出（这是设计使然，code 即一切凭证）；
confirm 机制保证没有 code 无法完成握手。code 为 256-bit 随机数，不可暴力。

## 2. E2E 加密（`relay-e2e/v1`）

### 2.1 套件

- ECDH **P-256**（双方均生成一次性密钥对）
- HKDF-**SHA-256**
- **AES-GCM**（128-bit tag）
- 全部走 WebCrypto（Node ≥18 全局 `crypto.subtle`，浏览器同）

### 2.2 握手（3 步，PAKE 风格）

```
I → R:  {"t":"hi", "epk":<b64u>, "n":<b64u>}          // 临时公钥 + 16B nonce
R → I:  {"t":"hi", "epk":<b64u>, "n":<b64u>, "cr":<b64u>}
I → R:  {"t":"ok", "ci":<b64u>}
任一 →  {"t":"err", "message":"..."}                   // 拒绝/失败
```

密钥派生（双方对称计算）：

```
shared       = ECDH(my_eph_priv, peer_eph_pub)                     // 256 bit
transcript   = SHA256( "relay-e2e/v1" ‖ I_pub ‖ R_pub ‖ I_nonce ‖ R_nonce )
c2s          = HKDF(shared, salt=code, info="c2s|"‖transcript)      // 256 bit → AES-GCM key
s2c          = HKDF(shared, salt=code, info="s2c|"‖transcript)      // 256 bit → AES-GCM key
confirmR     = HKDF(shared, salt=code, info="confirm-r|"‖transcript) // 256 bit, 原始字节
confirmI     = HKDF(shared, salt=code, info="confirm-i|"‖transcript) // 256 bit, 原始字节
```

验证：initiator 常量时间比对 `cr`；通过后发 `ci`；responder 常量时间比对 `ci`。
任一比对失败 → `{"t":"err","message":"auth-failed"}`，会话作废。
**transcript 把双方公钥与 nonce 绑入所有密钥** → 防降级/交叉协议；**code 进 HKDF salt** → 无 code 的 MITM（包括 relay 本身）算不出 confirm。

### 2.3 帧加密

握手后所有应用帧 = JSON → UTF-8 → AES-GCM：

```
wire := IV(12B) ‖ ciphertext
IV   := 0x00×4 ‖ counter(BigEndian uint64)   // 每方向独立、从 0 严格递增
```

方向密钥分离（c2s / s2c）。**顺序完整性是接收端行为**：发送端严格递增只保证 nonce
不重复（GCM 下重用 IV 是灾难性的）；接收端**只接受恰好等于期望值的 counter**（从 0
开始，每成功解密一帧 +1），其余一律拒绝并作废会话：`counter < 期望` 是重放，
`counter > 期望` 是有帧被丢弃（或乱序）。只拒绝 `counter ≤ 已见最大值` 不够——那样
恶意 relay 可以悄悄删掉中间任意一帧（例如一个 `hchunk`），两端都察觉不到。
期望值仅在 AES-GCM 认证通过后才前进，伪造帧不能推动窗口。WS 交付有序且不丢，诚实
对端不可能触发此检查——只有复制、重排或删除帧的中间盒（恶意 relay）会。客户端/agent
双端都执行该检查。

## 3. Relay 线协议（agent ↔ server）

agent 连接 `wss://<server>/agent?th=<tokenHash>`，open 后发送：

```json
{"t":"register", "tokenHash":"<64-hex>", "name":"<device name>", "proto":2, "key":"<可选密钥>", "resume":["<tunnelId>"]}
```

server 回复：
- `{"t":"registered", "proto":2, "resumed":["<keptTunnelId>"]}` —— 注册成功（未发 `resume` 时不含 `resumed` 字段）
- `{"t":"error","message":"..."}` —— 拒绝（agent 进入 error 态）

**抢占语义**：同一 `tokenHash` 已有 agent 时，第二个注册成功，**旧连接被以 close code `4000` 踢掉**。agent 收到 4000 进入 `replaced` 状态，不再自动重连（用户显式 reconnect 才恢复）。旧连接上未被新 agent `resume` 的打开中手机隧道会被服务器立即以 `1011` 关闭，避免手机继续往已失效的 tunnel id 发送帧。
本 kit 的 `RelayAgent` 另提供**可选的自动回收**（`reclaimMs`，默认关闭，语义仍是上句）：被抢占后延迟重新注册抢回配对——适合无人值守的常驻部署；连续被顶（注册存活 < 60s）按 ×2 退避到上限，稳定注册（≥ 60s）后退避复位。两个都开自动回收的常驻 agent 会以递增间隔互换配对而不是震荡风暴。

服务器**以连接 URL 的 `th` 查询参数定位房间**；`register` 帧内的 `tokenHash` /
`name` 字段对通用服务器是保留字段，可忽略（本 kit 的两种服务器实现均忽略）。

**注册密钥（可选）**：服务器配置了 `RELAY_REGISTRATION_KEY` 时，`register` 必须带
`key` 且与之相等（常量时间比较），否则服务器回 `{"t":"error","message":"Invalid registration key"}`
并以 **`4003`** 关闭。**校验先于抢占**：被拒的 `register` 不会踢掉当前 agent。agent
收到 4003 进入 `error` 态且**不自动重连**（同一个 key 重试只会再被拒）。未配置时
`key` 被忽略，行为与旧版一致（开放 relay）。

服务器侧约束（两种实现一致）：
- 只有**已注册**的 agent 连接的帧会被处理；未注册或已被抢占（正在关闭）的连接发来的
  `wmsg` / 二进制帧 / `wclose` 一律丢弃——否则任何连上 `/agent?th=…` 的 socket 都能往该配对的
  手机隧道里注入帧。
- agent 连接后须在 **10s** 内发 `register`，否则以 **`1008`** 关闭。
- 每个配对最多 **256** 条并发手机连接，超出的 WebSocket 升级直接回 HTTP **503**。
- 服务器在转交 `wclose` 或主动完成 Hibernation close 握手时，对关闭码与 reason 做规范化
  （`1000` 与 `3000–4999` 原样透传，其余归一化为 `1000`；reason 按码点截断至 ≤ 120 UTF-8 字节），
  避免保留码或超长 reason 触发 runtime 异常导致连接悬死。

### 3.1 协议版本协商（agent ↔ relay）

`register` 带 `proto`：agent 支持的**最高**版本；`registered` 回 `proto`：本连接使用
的版本 = `min(agent 的 proto, relay 支持的最高版本)`。

| agent | relay | 结果 |
|---|---|---|
| 不带 `proto`（旧 agent） | 任意 | 1 |
| 带 `proto: n` | 旧 relay：回 `{"t":"registered"}`（无 `proto`） | 1（回复里没有 `proto` 即 1） |
| 带 `proto: n` | 新 relay，最高 m | `min(n, m)` |

当前最高版本为 **2**（v1 保持全兼容；relay 可用 `RELAY_PROTOCOL=1` 压低对外最高版本作为回退开关）：
- **Protocol 1**：`agent ↔ relay` 间所有隧道消息均走 JSON 文本帧（`{t:"wmsg", id, s|b}`）。
- **Protocol 2**：`agent ↔ relay` 间已打开隧道的消息改走紧凑二进制 WebSocket 帧，消除外层 Base64 与 JSON 包装开销（JSON `wmsg` 依然兼容接受）：

```
[kind: u8][idLen: u8][id: idLen bytes, UTF-8][payload: rest of frame]
  kind = 3 (WBIN)  : 二进制 WebSocket 负载
  kind = 4 (WTEXT) : UTF-8 文本 WebSocket 负载
```

`GET /healthz` → `{"ok":true,"edition":"workers"|"node","version":"<relay 版本>","protocol":<最高协议>}`，
用于确认部署的是哪个版本。Cloudflare Worker 还可配置可选环境变量 `LOCATION_HINT`
（如 `apac`、`enam`、`weur`），作为首次创建 DO 房间时的区域偏好提示（Cloudflare 仅尽力满足，不会迁移已存在的 DO）。

### 3.2 Agent 断线无感恢复（Resume）

agent 在 `register` 中携带 `resume` 数组（首次连接为 `[]`，重连时为仍持有的 `E2EResponder` 隧道 id 列表）即可启用 Resume（`RelayAgent` 设 `resumeGraceMs: 0` 可关闭）：
- 当开启 `resume` 的 agent 连接**非正常关闭**（`close code !== 1000`）时，relay 保留已打开的手机 WebSocket（默认 `RESUME_GRACE_MS = 30_000` ms，即 30s），期间手机发往隧道的帧按隧道分别暂存（每隧道上限 **256 帧 / 256 KiB**；Worker 写入 DO storage `park:<id>`，超限则以 `1011` 关闭该手机隧道）。`RelayAgent` 侧同步在内存中按隧道暂存待发下行帧（单隧道上限 **4 MiB**，可覆盖完整的 `1 MiB` `STREAM_WINDOW` 与 WS 缓冲；超限则销毁本地 responder）。
- 若 agent 主动正常关闭（`code === 1000`，如 `agent.stop()`）或超时未回归，服务器立即以 `1011` 关闭所有挂起的手机隧道。
- agent 在宽限期内带着 `resume: [id, ...]` 重新注册后，relay 保留交集中的手机隧道，其余未在列隧道立即以 `1011` 关闭，并在发送 `registered{ ..., resumed: [...] }` **之后**按序回放暂存的手机帧。若本地 responder 在等待 `registered` 期间刚好过期或 E2E 会话出错，agent 对保留 id 回发 `wclose` `4002` 关闭该隧道。
- Resume 不在 `agent ↔ relay` 跳额外做逐帧序号重传，因此仅保证断线瞬间链路静止（无半途丢失帧）的隧道无感续传：若断线瞬间 `agent → relay` 或 `relay → agent`（含 v2 流控回传的 `ack`）旧 TCP 发送缓冲区中尚有未送达对端的在途帧，或暂存期间 DO 意外被逐出导致帧丢失，上层 E2ESession 的严格递增 counter 校验（§2.3）都会立即捕获缺口并报错断开（绝不静默截断），端上重连重建隧道即可。

心跳：agent 每 15s `ws.ping()`，一个周期无 `pong` → `terminate()` 并按退避重连（1s 起、翻倍、上限 30s；任何成功注册即复位 1s）。

agent ↔ server 的其余帧即第 4 节的隧道帧（server 转）加 `pushed`（本文档范围外，可省略；无 APNs key 的服务器不实现，agent 不得依赖）。

## 4. 隧道帧（隧道内帧，E2E 下为密文）

Tunnel v1 全为 JSON 文本帧；Tunnel v2（§4.1 协商成功后）在密文内部启用紧凑二进制帧（`[kind: u8][idLen: u8][id: UTF-8][payload]`，与外层同构，首字节 `1..4` 与 JSON 首字符 `{` 天然互斥）：

| `kind` | 方向 | 含义 |
|---|---|---|
| `1` `HCHUNK` | agent → phone | HTTP 响应体分块（取代 v1 `{t:"hchunk", b}`） |
| `2` `HBODY` | phone → agent | HTTP 流式请求体分片（≤ `64 KiB` / 片） |
| `3` `WBIN` | 双向 | 内层 WebSocket 二进制帧 |
| `4` `WTEXT` | 双向 | 内层 WebSocket UTF-8 文本帧 |

HTTP 代理（phone → agent）：

| 帧 | 字段 | 说明 |
|---|---|---|
| `hreq` | `id, method, path, headers{}, b?, stream?` | v1 与 v2 下已知长度且 `≤ 512 KiB` 的请求体走内联 `b`（base64，保留上游 `Content-Length`）；v2 下 `> 512 KiB` 或 `ReadableStream` 带 `stream: true` 并随后发 `HBODY` 二进制分片 |
| `hreqend` | `id` | v2 流式请求体发送完毕 |
| `hcancel` | `id` | 中止未完成的 hreq；client 端应立即本地 settle，不等待 agent 确认 |
| `ack` | `id, n` | v2 下行流控：client 确认已消费/收妥 `n` 字节响应或 WS 负载 |

HTTP 响应（agent → phone）：

| 帧 | 字段 | 说明 |
|---|---|---|
| `hres` | `id, status, headers{}` | 始终先发；响应头过滤 hop-by-hop |
| `hchunk` / `HCHUNK` | `id, b` 或二进制 `1` | body 分块（32KB/块），背压见 §6 |
| `hack` | `id, n` | v2 上行流控：agent 确认本地请求体流已拉取 `n` 字节，退还上传信用额度 |
| `hend` | `id` | body 结束 |
| `herr` | `id, message` | 失败。被 `hcancel` 中止的请求**尽力**回 `herr`（`message:"cancelled"`）——client 通常已在本地 settle 并删除 pending，迟到的 herr 无对应请求时忽略即可 |

agent 侧 HTTP 规则：剥离 `host / connection / content-length / accept-encoding`，
强制 `accept-encoding: identity`，`redirect: "manual"`（30x 原样回传，由 client 决定跟随）。

WebSocket 隧道：

| 帧 | 方向 | 字段 | 说明 |
|---|---|---|---|
| `wopen` | phone→agent* | `id, path` | 开一条本地 WS 到 `ws://127.0.0.1:port<path>` |
| `wopened` | agent→phone | `id` | 本地 WS 已建立 |
| `wmsg` / `WBIN` / `WTEXT` | 双向 | `id, s?` 或 `id, b?` 或二进制 `3/4` | 文本帧 `s`/`WTEXT`；二进制帧 `b`/`WBIN` |
| `wclose` | 双向 | `id, code, reason?` | 关闭（经 `sanitizeCloseCode` / `sanitizeCloseReason` 消毒） |
| `werr` | agent→phone | `id, message` | 建立失败（仅 CONNECTING 阶段） |

\* `wopen` 有两个来源：① **非 E2E 模式**（本 kit 不实现）phone 在隧道明文里直接发；
② **E2E 模式** phone 直接 WS 连 `/c/<rt>/__e2e__`，由 **server 合成** `wopen{id, path:"/__alma_e2e__"}` 给 agent —— phone 对此无感知。

### 4.1 隧道版本（phone ↔ agent，E2E 内）

隧道帧在密文里，relay 看不到也帮不上，所以两端自己协商：握手完成后，**每一方发出的
第一个加密帧**是 `{"t":"hello","v":<该方支持的最高隧道版本>}`。收到对方第一个加密帧时：
是 `hello` 就记下 `v`（该帧不交给上层）；不是 `hello` 说明对方是不发 `hello` 的 v1 端，
记为 1、照常处理该帧。双方使用 `min(己方, 对方)`；**在收到对方第一个加密帧之前一律按
v1 行事**（若需上传 `> 512 KiB` 或 `ReadableStream` 请求体，client 可短暂 `waitVersion()` 等 `hello` 落地）。

`hello` 走加密且受 counter 约束（§2.3），relay 无法删掉或伪造它来降级会话；版本信息
不进握手 transcript，所以密钥派生不变、与 v1 端兼容。v1 端对未知帧类型一律忽略，收到
`hello` 无副作用。当前隧道版本为 **2**，启用二进制负载帧、流式请求体与按流信用窗口。

## 5. Phone 连接路径（E2E 模式）

```
1. phone  WS 连接  wss://<server>/c/<routingToken>/__alma_e2e__
2. server 计算 sha256hex(routingToken) → 定位 room（与 agent 的 tokenHash 同键）
   └─ agent 不在线：phone 挂起等待；agent 注册时对挂起者补发 wopen；60s 仍无 agent → close 4404
      （挂起期间早帧缓冲上限 **256 帧 / 64 KiB**——正常握手 3 帧合计 <1 KB，上限只约束
       恶意客户端的存储滥用；超限帧静默丢弃）
      client 的握手超时预算应 **大于 60s**，否则本地超时先到，4404 这个"桌面端不在线"
      的明确信号永远送不到端上（`@hsinsekai-nanami/client` 的 `handshakeTimeoutMs`，
      默认 70s；"socket 一直没打开"仍用较短的 `connectTimeoutMs`，两类失败因此可区分）
3. server 向 agent 发 {"t":"wopen","id":<tunnelId>,"path":"/__alma_e2e__"}
4. agent 创建 E2E responder（responder 角色）→ 回 {"t":"wopened","id":<tunnelId>}
5. phone 的 E2ESession 握手消息（JSON 字符串）与密文（二进制）：
   server 包装为 {"t":"wmsg","id":<tunnelId>,"s":...} / {"t":"wmsg","id":...,"b":...} 发给 agent
   agent 回给同 id 的 wmsg 由 server 解包后原样发回 phone WS
6. 任一侧 WS 关闭 → server 向对侧发 {"t":"wclose","id":...}（agent 侧）或直接 close（phone 侧）
```

**server 全程只做：** hash 定位、id 分配、wmsg 的包/解包转发。密文与明文对它不可区分。

## 6. 背压与尺寸限制

- **Tunnel v2 按流信用窗口（消除队头阻塞）**：
  - **上行请求体**：`BODY_SLICE = 64 KiB`、`BODY_WINDOW = 1 MiB`。client 发送每片 `HBODY` 时按剩余额度切片（不超过 `min(BODY_SLICE, credit)`），扣减对应信用额度，因此单条请求在途未确认上行字节严格 `≤ 1 MiB`；agent 本地 `fetch` 流消费后通过 `AckBatcher`（满 `64 KiB` 立即发、否则 `5 ms` 合并）回发 `{t:"hack", id, n}` 退还额度。
  - **下行响应与 WS**：`STREAM_WINDOW = 1 MiB`。HTTP `HCHUNK` 切片严格不超过剩余额度（`min(32 KiB, STREAM_WINDOW - unacked)`），单条 HTTP 流在途未确认字节严格 `≤ 1 MiB`；WebSocket 隧道消息保持消息边界原子发送——当 `unacked < STREAM_WINDOW` 时整条发送，若单条大消息使 `unacked >= STREAM_WINDOW` 则暂停本地 socket 读取直至 `ack` 退还额度使 `unacked < STREAM_WINDOW`。client（`fetchStream()` 在 `ReadableStream.pull()` 消费后、`fetch()` / WS 在收到后）通过 `AckBatcher` 回 `{t:"ack", id, n}`。单条慢流只会暂停它自己，不影响同一隧道上的其他并发请求与 Socket。
- **Tunnel v1 回退**：agent 在 `ws.bufferedAmount > 16 MiB` 时暂停读取 HTTP body（50ms 轮询）再继续发 `hchunk`。

尺寸限制（实现相关，两套服务器不同）：

| | Workers relay（DO） | Node fixture |
|---|---|---|
| 单条 WS 消息上限 | **32 MiB**（CF DO 平台入站 WebSocket 帧上限） | 256 MiB（agent 侧 `maxPayload`） |
| 响应 body | 32KB/块分块（v2 走 `HCHUNK` 二进制帧，按 `1 MiB` 窗口流控） | 同左 |
| 请求 body（v2 流式） | **已知长度 `≤ 512 KiB` 走内联 `b`；`> 512 KiB` 或 `ReadableStream` 走 `64 KiB` 分片 `HBODY` 流式上传**（按 `1 MiB` 信用窗口背压） | 同左 |
| 请求 body（v1 回退） | 单帧不分块：整个请求体经 base64(+33%) + JSON 一次性整包发送，受单帧与内存限制 | 受 `maxPayload` 限制 |

## 7. 与 Alma 官方的兼容性

本 kit 保留握手密码学编排与帧格式原样（协议字符串改为 `relay-e2e/v1`，如需与官方
Alma 手机端互通可改回 `alma-relay-e2e/v1` 并实现其 `/c/<code>` 非 E2E 路径——默认不做）。
官方 Alma 的配对 URI 为 `alma://connect?u=<server>&k=<code>&e2e=1`，`u` 可指向任意兼容服务器。

## 8. 本 kit 明确不实现（Alma 有、通用件不需要）

- APNs 推送（`push`/`pushed` 帧、device token 管理）
- community OAuth / registrationKey 账号绑定（`key` 字段保留，服务器可忽略）
- team relay（同一通道复用、关 E2E 的变体）
- 非 E2E 兼容模式（code 明文路由，安全性降级，不沉淀）

## 9. 关闭码速查

| code | 谁发 | 含义 | 端上反应 |
|---|---|---|---|
| `1000` | 任一侧 | 正常关闭（用户 stop / 请求结束） | 清理状态，无需重连 |
| `1011` | server → phone | 注册的 agent 掉线，隧道被拆 | client `error`，可重连等 agent 回来 |
| `4002` | agent → phone (`wclose`) | E2E 会话出错或本地重连宽限期已过 | client `error`，重新连接握手即可 |
| `4003` | server → agent | 注册密钥缺失或错误（§3） | agent 进 `error`，**不自动重连**；改正 key 后显式 reconnect |
| `1008` | server → agent | 连接后 10s 内未 `register` | 正常 agent 不会触发；按退避重连 |
| `4000` | server → agent | 新 agent 抢占同一配对，旧连接被踢 | agent 进 `replaced`，默认**不自动重连**等用户显式 reconnect（opt-in 自动回收见 §3） |
| `4404` | server → phone | 挂起 60s 仍无 agent 注册 | client `error`，提示"桌面端未上线" |
| `1006` | 传输层 | 异常断开（无 close 帧，射频掉线/网络切换） | client `error`，结合 watchdog/lastFrameAt 判断重连 |

握手阶段的拒绝不走关闭码，走隧道内 `{"t":"err","message":"auth-failed"}`（错误码
见 §2.2）；服务器对非法路由（`th` 非 64-hex、路径不匹配）直接 HTTP 400/404；配对的手机连接数已满时回 503。
Worker 的 `webSocketClose` 始终显式回完 close 握手并规范化 `code`/`reason`（`1000` / `3000–4999`，≤ 120 UTF-8 字节），避免对端卡在 `CLOSING` 约 10s 后退化成 `1006`。
