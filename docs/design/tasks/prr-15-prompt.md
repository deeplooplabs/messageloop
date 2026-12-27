# PRR-15 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：全部前置 PR（01 至 14）已落地并验收。行号以派发时的 `main` 为准（文档行号漂移小，仍 grep 重锚）。本 PR 不改代码、不改 proto、不重新生成。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-15（文档收口）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-15-docs-closure.md

事实来源（按权威顺序）：
1. 各 PR 的规格书：docs/design/tasks/prr-01 至 prr-14（每份的 §2/§3 就是最终语义；其中 PRR-07 的 §2.2 分页契约、PRR-09 的枚举裸值名、PRR-11 的 §3.3 优先级、PRR-12 的三分语义、PRR-13 的两条裁决都要原文进文档）。
2. 审查文档的素材段：docs/design/2026-12-26-protocol-release-review.md 的 §4.3（P1-18 至 P1-25 的现状描述）、§7（DOC-1 至 23）、P1-11 展开、P1-19/P1-20/P1-21/P1-22 表。
3. 代码为最终事实：文档与代码冲突时读代码（`internal/wire/disconnect.go` 的码表注释、`protocol/marshaler.go` 的 JSON 规则、`pkg/topics` 的语法常量、`internal/serverapi/scope.go` 等）。

规格与本提示冲突时以规格为准。写作语言与现有文档一致（英文为主的技术文档）。

## 动手前先读

- 规格书全文与上面三类来源。
- 现有 `docs/protocol.md` 全文（结构可沿用或重排，内容以规格覆盖清单为准）。
- `docs/developer/{02-configuration,03-server-api,05-observability}.md` 的相关段。
- `README.md:270-300`、`ROADMAP.md:75-90` 与 `:195-215`、两套 SDK 的 README/MIGRATION_GUIDE。

## 硬性约束

- 只改规格文件面列出的文档。**不改任何代码、proto、产物**（`go build ./...`、`buf lint` 在你完成后必须仍绿——这是防呆断言）；`AGENTS.md`、`CLAUDE.md`、`docs/design/**` 不动。
- 文档与代码冲突时代码为准；发现疑似代码 bug 不要改代码，写进完成报告。
- 每一处陈述要可追溯到规格/代码；不臆造未实现的承诺（尤其：不做兼容的规则要写明，不写"向前兼容"类措辞）。
- 不要 `git commit` / `git push`；改动留在工作树。临时文件只放 `/tmp`。
- 校验命令（不需要 Redis）：

  go build ./... && buf lint
  grep -nP '3500-3513|legacy_presence|__presence' docs/protocol.md README.md ROADMAP.md（应为空）
  grep -n 'username' docs/protocol.md（代理钩子语境应为零命中）

## 完成报告（必须交回，中文）

1. 改动文件清单与 `git diff --stat` 尾行。
2. 上面校验命令的输出尾行。
3. 覆盖清单打勾表：规格 §2/§3 的每一个小项 → 落在哪个文件哪一节。
4. §7 的 DOC-1 至 DOC-23 逐条销号（勘误 → 落点）。
5. `AGENTS.md`/`CLAUDE.md` 里过时事实的清单（file:line + 现实是什么，供维护者决定）。
6. 写作中发现的可疑代码点（若有；不改代码）。
````

---

主 agent 验收提示（不随 PR 派发）：

- `git diff --stat` 只含文档文件面；`go build`/`buf lint` 仍绿。
- 对照 §7 的 23 条勘误逐条销号；对照各 PR 事实清单抽查 ≥15 条（重点：分页契约原文、枚举裸值名、resume 三来源、钩子不对称、no-compat 规则、限制值表全表）。
- 抽查文档陈述与代码一致（断连码表、JSON 规则、频道语法常量）。
