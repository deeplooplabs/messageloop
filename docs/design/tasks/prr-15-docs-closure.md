# PRR-15 规格 — 文档收口

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-29；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §7 DOC-1 至 DOC-23、§4.3 P1-18 至 P1-25、§6 P2-12、P2-17、§10 D18、D26；PRR-01 至 PRR-14 各规格与完成报告的「对外事实变化清单」 |
| 依赖 | 全部前置 PR（01 至 14）落地并验收 |
| 文件面 | `docs/protocol.md`（重写）、`docs/developer/**`、`docs/design/README.md` 之外的 `README.md`、`ROADMAP.md`、`sdks/go/README.md`、`sdks/ts/README.md`、`sdks/go/MIGRATION_GUIDE.md`。**不改代码、不改 proto、不重新生成** |

## 1. 目标与边界

协议发布前的最后一件事：让文档说真话。`docs/protocol.md` 按实施后的现实重写（不是打补丁——§7 的 23 条勘误加上 PRR-01 至 14 改变的每一件对外事实，叠加后接近重写）；开发文档、README、ROADMAP 对齐；`AGENTS.md` 与 `CLAUDE.md` **不在文件面**——把其中过时的事实列在完成报告里，由维护者决定。

## 2. `docs/protocol.md` 重写

结构自定，内容必须覆盖（来源标注：审查文档 §4.3 的现状描述可直接作素材，各 PR 的规格/事实清单为最终语义）：

**基础**：概览与传输（WS/gRPC/QUIC/**KCP**——P1-23 补 KCP：TLS 上 4 字节大端长度前缀、ALPN 协商、无首流时限、TLS 握手 10 s、FEC 分片两端一致）；连接生命周期（connect/resume——**resume 的三种来源**与「恢复起点 = max(快照, 已落盘, 客户端 cursor)」按 P1-11 展开如实写；正常断线立即释放会话，`resume_window` 只约束交接残留与死亡清理）；频道语法（**PRR-05 定稿**：段 1-64 字节 `[A-Za-z0-9_-]`、整串 255、`*`/`**` 完整段、`**` 仅末段、命名空间 `[a-z0-9-]{1,32}`）。

**信封规范**：信封 ID 规则（D5：响应帧回显请求 ID、一请求可多帧、服务器主动帧随机 UUID 仅日志关联、去重用位点）；`Error.message` **不属于契约**（D8，固定文案）；`Error.metadata` 键表（D16：`channel`、`request_id`、`disconnect_code`）；错误码表（21 码——含 `NAMESPACE_*`；`POLICY_DENIED` 三用：presence 查询、add_history 拒绝；`RATE_LIMITED` 三处）；断连码表（3000、3500-3516 语义按 `internal/wire/disconnect.go` 注释）；断连承载（P1-21：四传输各自的形态、`DISCONNECT_ERROR` 1 s 预算、`disconnect_code` 为 JSON 数值的例外）；JSON 编码规则（P1-22 全部：字符串化 64 位整数、缺省省略、枚举名、2^53、`payload.json` 必须对象等）。

**消息与投递**：`Message` 全字段（含 `publish_time`/`client_info`——与信封 `time` 的区别，回放还原原始时间；Server API 发布不带 `client_info`）；顺序与投递保证（P1-19 展开：双 lane、非阻塞扇出、`publish_ack` 语义、位点=已确认传输写、至少一次、去重键 `(epoch, channel, offset)`）；发布选项（`exclude_self` 的投递/检查点/resume 语义、`idempotency_key` 的 2 分钟窗口与 epoch 规则、memory broker 进程内语义）；`MessageBatch`（攒批不跨频道）；`presence_snapshot` 键名。

**订阅与 presence**：`Subscription` 全字段（含 `rewind`/`since_time` 的优先级/互斥/钳制）；`Unsubscribe{channels}` 与逐频道失败；`SubRefresh` 三分语义；presence（`PresenceAction` 枚举**裸值名** `JOIN/LEAVE/UPDATE`、`PresenceInfo.data` 整体覆盖、`presence_update` 校验族、gen 与快照自愈、UPDATE 排除本人）；服务端发起的 `subscribed`/`unsubscribed`（触发矩阵与 reason）；survey（信封 ID 回显、排除为节点级）。

**Server API**：逐 RPC 的新形状（`PublishResponse` 逐目标结果、`GetHistory` 双模式与分页契约 §2.2、`GetPresence` 带 occupancy/truncated/data、`Survey` 的 asked、`Disconnect.code` 合法取值、`HistoryPublication` 无 id）。

**代理契约**：`SessionIdentity` 块、`$on_*` 方法名、HTTP 九路径后缀表、`AuthenticateRequest` 的 headers/query（WS 有值其余为空、含握手头不过滤）、鉴权缓存键 sha256(token)、钩子触发时机的**不对称现状**（P0-5 第三点照实）、UserInfo 只有 id+namespace。

**版本规则**（P1-25/D22）：代际是唯一兼容单位、闸门只看主代际、服务端与两套 SDK 协同发布、旧 SDK 与混合版本集群不支持。

**限制值表**（P1-20 全表，含新成员：`idempotency_key` ≤128 字节、rewind 钳制）。

## 3. 开发文档与其余

- `docs/developer/02-configuration.md`：`:581` 代理路由改「最具体者胜」；`:628-631` 四钩子描述按 PRR-06 重写（方法名、接收方、身份块）；`legacy_presence_channel` 段删除。
- `docs/developer/03-server-api.md`：`:400` 服务端订阅改「与客户端一致的三件套校验 + subscribed/unsubscribed 通知」；`:509` `GetPresence` 的 occupancy/truncated/data；Publish/GetHistory/Survey/Disconnect 新形状。
- `docs/developer/05-observability.md`：`:138` `Connected.presence` → `presence_snapshot`；新增 `publish_idempotent_duplicates_total`。
- `README.md:282`（presence 一等事件，legacy 已删）；`ROADMAP.md:82`（`__presence` 行按现实改写）与 P2-17 的预留号说明重写（`reserved` 的现实状态）。
- 两套 SDK 的 README/MIGRATION_GUIDE：PRR-14 的新选项段、Redirect 手动重连说明、断连码 3500-3516（已改的两行复核）。
- `internal/occupancy/defaults.go:3-5` 与 `README` 的 `Connected.presence` 残留（P2-12 表尾行）。

## 4. 测试与验收

文档 PR 的验收：`git diff --stat` 只含文件面；逐条对照本规格的覆盖清单打勾；`grep` 抽查——`docs/protocol.md` 无 3500-3513 旧码段、无 `username`（代理钩子语境）、无 legacy presence 表述；`buf lint` 与 `go build ./...` 仍绿（防误改代码）。主 agent 验收：对照 §7 的 23 条勘误逐条销号，对照各 PR 事实清单抽查 15 条以上。

## 5. 非目标

- 任何代码、proto、产物的改动；`AGENTS.md`/`CLAUDE.md`（清单进报告）；`docs/design/**`（设计档案不动，`docs/design/README.md` 的索引状态行由主 agent 维护）。
