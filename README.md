# TalkThatTalk

基于 Rust 构建的高性能、零拷贝 AI 统一网关。单二进制部署，内嵌 Web 控制台与本地 SQLite，同时支持 **API Key** 与 **OAuth 2.0**（兼容 Codex / Claude Code）上游鉴权、跨协议互转、Clash 多协议代理调度以及多用户权限管理。

---

## 核心特性

### 1. 高性能零拷贝数据面（`ttt-proxy`）
- **极低延迟转发**：基于 `Tokio` + `Hyper 1.x` + `rustls`，支持 HTTP/1.1 与 HTTP/2 多路复用、`TCP_NODELAY` 及长连接池复用。
- **流式直通与模型改写**。仅有通配 Chat API Key 渠道、无需检查模型或会话、无需切换渠道时，可直接转发请求流。Playground、精确路由、模型限制、别名映射、协议转换或 OAuth 重放等场景会缓冲请求。检查上限由 `server.max_inspect_body_bytes` 控制，默认 4 MiB。需检查的请求超限统一返回 HTTP 413。
- **模型提取**。`memchr2` 辅助扫描顶层 `model`，简单别名替换通过 `SegmentedBody` 复用原始字节。原生 Gemini 从 URL 提取模型名，保留操作名和查询参数。
- **SSE 计量**。`TapBody` 共享字节块，后台批量接收事件，逐条写入 SQLite。队列饱和时读取会等待消费者，慢磁盘可能增加时延。
- **故障切换**。按最终候选池中最大的 `max_retries` 计算切换次数，最多遍历所有候选一次。单渠道配置不会因 5xx 重放。同一 OAuth 渠道遇到可刷新的 401 可以刷新后重放一次。已开始输出的响应不会自动重放。
- **超时**。`pool.response_header_timeout_secs` 从发送请求起算，包含连接及上传。`pool.response_idle_timeout_secs` 限制等待下一个上游正文帧的时间。两者默认均为 120 秒，必须为正数。等待响应头超时可切换候选，未能切换时返回 504。

### 2. 多协议支持与互转（`ttt-protocol`）
- 支持 **OpenAI Chat Completions**（`/v1/chat/completions`）、**OpenAI Responses**（`/v1/responses`）、**Anthropic Messages**（`/v1/messages`）、**Google Gemini** 以及 **OpenCode Go** 接入。
- 下表列出可转换方向。相同协议可原生转发，Anthropic 的 token 计数要求原生渠道。

| 客户端入口 | 可转换到的上游协议 |
| --- | --- |
| OpenAI Chat | Anthropic、Gemini、Antigravity、OpenAI Responses |
| Anthropic Messages | OpenAI Chat、OpenAI Responses |
| OpenAI Responses、Gemini、System One、Decisions | 仅原生 |

Chat 转 Gemini 或 Antigravity 时，用户消息可包含文本和内嵌 base64 图片（PNG、JPEG、WebP、HEIC、HEIF）。远程图片链接或不支持的内容块会返回 400。原生 Gemini 使用 `/v1beta/models/{模型}:generateContent` 或 `/v1beta/models/{模型}:streamGenerateContent`。

- 决策模型支持 **System One**（`/v1/systemone`）和 **OpenAI Decisions**（`/v1/decisions`）原生透传。

### 3. 双模式上游鉴权（`ttt-auth`）
- **API Key 模式**：无锁轮询多 Key 池（预编码 `HeaderValue`，热路径零分配），支持独立 Key 输入块管理与单 Key `429` 冷却。池中还有可用 Key 时保持渠道可用，所有 Key 都在冷却时将渠道降级。
- **原生 OAuth 2.0 模式（Codex & Claude Code 预设）**：
  - 支持 Authorization Code + PKCE（RFC 7636）、Device Code（RFC 8628）与 Client Credentials。
  - `ArcSwap` 无锁读取、后台主动续期、`Singleflight` 并发去重以及 **AES-256-GCM** 加密持久化。

### 4. 内置代理调度（`clash_manager`）
- 在网关进程内通过 `clash-lib` 直连 SOCKS5、Shadowsocks、Trojan、VMess、VLESS、AnyTLS 和 Hysteria2 节点。HTTP 节点使用网关的 HTTP CONNECT。[ClashRS](https://github.com/Watfaq-legacy/clash-rs/tree/v0.10.12)
- 控制台继续使用 SQLite 中的节点配置与上游代理绑定，并提供连通性测试。旧配置中启用了 REALITY 的 Trojan 或 VMess 节点会显示为未加载。
- 管理员可在「代理管理 → 导入订阅」输入返回 Clash YAML 的公网订阅地址。同名节点会跳过，导入结果会显示新增与跳过的数量。

### 5. 控制面与内嵌前端（`ttt-control` / `ttt-server` / `web`）
- **单二进制内嵌前端**：`web/`（React + Vite）构建产物通过 `ttt-server/build.rs` 直接编译进 Rust 二进制，无需额外 Nginx 或 Node 运行时。
- **多用户与 RBAC**：支持管理员与普通用户注册/登录、普通用户默认授权渠道、用户自建私有渠道开关、API Key 独立配额与用户限制。
- **数据看板隔离**：普通用户仅查看个人用量与请求日志，管理员可切换查看全局数据。
- **模型目录与路由预览**：控制台「模型」页按账号权限列出模型和渠道，从 OpenCode Go 官方目录与 Models.dev 补充输入输出模态和公开参考价。多渠道模型可按入口协议预览候选顺序、权重和渠道状态。

---

## 历史性能数据

历史测试未记录完整的硬件、提交、归档配置和响应断言，以下结果仅供参考。当前仓库可用 `cargo run --locked --release -p ttt-proxy --example bench_gateway` 测量本地 Mock 和代理路径。示例每组并发 32、4000 次请求，预热时检查 JSON 正文及 SSE 内容和结束标记。计量队列由空消费者排空，不含 SQLite 和归档成本。

测试环境：同宿主机、本地 Mock 上游（`127.0.0.1:19000`）、Docker `--network host`、并发 `32`、每轮 `2000` 请求（全部 `200 OK`）。

### 同协议透传（OpenAI → OpenAI）

| 网关 | 非流式 RPS | 非流式 P50 / P99 | 流式 SSE RPS | 流式 P50 / P99 | 运行内存 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **TalkThatTalk（Release）** | **88,297.4 req/s** | **0.32 ms / 0.84 ms** | **87,197.2 req/s** | **0.34 ms / 0.70 ms** | **~24.9 MiB** |
| **Sub2API（PG + Redis）** | 1,998.2 req/s | 14.68 ms / 34.35 ms | 2,112.0 req/s | 14.83 ms / 19.33 ms | 293.03 MiB（含组件） |
| **New API（SQLite）** | 145.7 req/s | 20.37 ms / 2436.69 ms | 155.2 req/s | 19.72 ms / 2345.09 ms | 81.89 MiB |

### 跨协议互转（OpenAI `/v1/chat/completions` → Anthropic `/v1/messages`）

| 网关 | 非流式 RPS | 非流式 P50 / P99 | 流式 SSE RPS | 流式 P50 / P99 |
| :--- | :---: | :---: | :---: | :---: |
| **TalkThatTalk（Release）** | **88,221.5 req/s** | **0.33 ms / 1.25 ms** | **43,030.7 req/s** | **0.56 ms / 4.46 ms** |
| **Sub2API（PG + Redis）** | 2,258.6 req/s | 13.31 ms / 23.04 ms | 2,293.1 req/s | 13.19 ms / 22.69 ms |
| **New API（SQLite）** | 150.2 req/s | 21.82 ms / 2149.10 ms | 157.1 req/s | 20.79 ms / 2142.09 ms |

---

## 仓库结构

```text
├── Cargo.toml
├── config.example.toml
├── crates/
│   ├── ttt-core/       # 配置模型、错误信封、协议类型定义
│   ├── ttt-auth/       # ApiKeyPool、OAuthTokenManager、PKCE、AES-256-GCM 存储
│   ├── ttt-protocol/   # OpenAI / Anthropic / Gemini / Responses 协议互转与流式改写
│   ├── ttt-proxy/      # 零拷贝代理引擎、TapBody、SegmentedBody、Clash 代理调度、计量
│   ├── ttt-control/    # SQLite 控制面、用户/权限/渠道/Key/代理/统计 API
│   └── ttt-server/     # 主程序入口（talkthattalk）、内嵌前端资源、CLI 与优雅停机
└── web/                # React + Vite 管理控制台源码
```

---

## 快速开始

### 启动前确认数据保留方式

默认开启正文归档，提示词、图片、工具参数和回答可能写入 SQLite 同目录下的 `payloads/YYYY-MM-DD.jsonl`。归档为明文。服务和登录 CLI 将 OAuth 令牌加密保存在 SQLite 中。请为每个实例使用独立归档目录。按需编辑当前配置文件中的以下字段，重启生效。

```toml
[telemetry]
archive_payloads = true
max_archive_body_bytes = 16777216
archive_retention_days = 0
```

单次请求累计计算客户端和上游的正文，默认超过 16 MiB 时跳过该次归档，仍记录用量。保留期为 0 时不自动清理。启用归档并将保留期设置为正数后，启动时及每小时清理过期的已索引日文件和索引，按 UTC 自然日计算，今天算第一天。清理不会删除 SQLite 请求日志。关闭 `archive_payloads` 停止新增归档及自动清理，已有文件保留。

### Linux 一键安装

适用于运行 systemd 的 Linux x86_64 和 ARM64 系统。发布包基于 Ubuntu 22.04 构建，已内嵌 Web 控制台。

```bash
# 安装或升级到最新发布版
curl -fsSL https://github.com/Jlan45/TalkThatTalk/releases/latest/download/install.sh | sudo bash

# 安装指定版本
curl -fsSL https://github.com/Jlan45/TalkThatTalk/releases/download/v0.0.13/install.sh | sudo bash -s -- v0.0.13

# 卸载服务，保留配置和数据
curl -fsSL https://github.com/Jlan45/TalkThatTalk/releases/latest/download/uninstall.sh | sudo bash
```

安装后访问 `http://127.0.0.1:18080` 初始化管理员。监听地址可在 `/etc/talkthattalk/config.toml` 中修改，修改后运行 `sudo systemctl restart talkthattalk`。SQLite 数据保存在 `/var/lib/talkthattalk`。若要一并删除配置和数据，在卸载命令末尾传入 `-s -- --purge`。

使用支持网页升级的安装器部署后，管理员可在「概览 → 版本升级」检查并安装最新正式版。升级器校验发布包的 SHA-256 和程序版本，替换二进制后等待网关重启就绪。若新版未能启动，升级器会尝试恢复旧版程序。配置和 SQLite 数据继续使用当前路径。通过旧版安装器部署的实例需要先用新版安装器升级一次，才能启用网页升级。

GitHub Actions 会在提交到 `main` 或向它发起 PR 时构建前端并运行 Rust 测试。推送 `vX.Y.Z` 标签会为两种架构编译 Release、生成 SHA-256 校验文件，并发布到 [GitHub Releases](https://github.com/Jlan45/TalkThatTalk/releases)。

### 1. 构建并启动（含内嵌前端）

```bash
# 构建前端静态资源（会被 ttt-server 内嵌进二进制）
cd web && pnpm install && pnpm build && cd ..

# 导入 pi-antigravity 的默认桌面 OAuth 客户端（GitHub Actions 会自动执行）
node scripts/prepare-antigravity-oauth.mjs

# 编译 Release 二进制
cargo build --release --bin talkthattalk

# 启动网关（默认持久化到 SQLite，浏览器访问管理后台即可完成初始化）
./target/release/talkthattalk serve --listen 127.0.0.1:18080 --db data/talkthattalk.db
```

无配置且未指定监听地址时，程序默认监听 `0.0.0.0:8080`。上面的源码启动示例及安装器均使用 `127.0.0.1:18080`。显式指定的配置文件必须存在。命令行参数优先于环境变量和文件，`--db` 切换 SQLite 数据库，连同其中的渠道、客户端 Key 和 OAuth 令牌一起切换。未设置主密钥环境变量时，服务使用数据库旁的 `<db_path>.key`，迁移时应一同保留。

### 2. 完成第一次调用

1. 打开 `http://127.0.0.1:18080` 初始化管理员，在「渠道」添加上游和凭据，并配置一个明确的 Chat 模型名。
2. 在「模型」确认可见性，在「令牌」创建有权访问该模型的客户端 Key。将客户端 Key 和模型名分别设为环境变量 `TTT_API_KEY` 和 `TTT_MODEL`。
3. 查询模型并发起请求，随后在「日志」核对实际渠道和用量。

```bash
curl -fsS http://127.0.0.1:18080/v1/models -H "Authorization: Bearer $TTT_API_KEY"
curl -fsS http://127.0.0.1:18080/v1/chat/completions \
  -H "Authorization: Bearer $TTT_API_KEY" -H 'Content-Type: application/json' \
  -d "{\"model\":\"$TTT_MODEL\",\"messages\":[{\"role\":\"user\",\"content\":\"你好\"}]}"
```

### 3. CLI OAuth 登录（可选）

在服务相同的工作目录下运行，复用相同配置文件和主密钥环境。以下示例假设已配置 `config.toml`。无配置启动时省略 `--config`，并保持与服务相同的 `--db`。

```bash
# 登录 OAuth 上游（传入渠道 ID）
./target/release/talkthattalk auth login --upstream '<渠道 ID>' --config config.toml

# 查看 Token 状态
./target/release/talkthattalk auth status --config config.toml
```

渠道名称可以修改或重复。管理接口、OAuth 和用户渠道授权都使用渠道 ID。`X-TTT-Preferred-Upstream` 优先接受渠道 ID，也兼容唯一的旧渠道名称。响应里的 `X-TTT-Upstream-Id` 标识实际渠道，`X-TTT-Upstream` 显示其名称。升级时 SQLite 会为旧渠道生成 ID，并迁移可识别的权限、额度和请求记录。旧 OAuth 账户键若被多个渠道共用，对应渠道需要重新授权。

Claude Code 建议使用控制台的「Anthropic API · Claude Code」渠道。CLI 设置 `ANTHROPIC_BASE_URL` 为网关地址，并用 `ANTHROPIC_AUTH_TOKEN` 传 TalkThatTalk 的客户端 Key。可用 `CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY=1` 在 CLI 中发现已配置且当前 Key 有权使用的 Claude 模型。原生 Anthropic 渠道支持 `/v1/messages` 和 `/v1/messages/count_tokens`。使用支持函数调用的 OpenAI Chat 或 Responses 上游时，网关会转换普通函数调用和结果。Claude 原生的思考签名、原生服务器工具和专属 beta 功能适用于原生 Anthropic 渠道。

Antigravity 预设沿用 `pi-antigravity 0.15.0` 发布包中的桌面 OAuth Client ID（App ID）、配套 Client Secret 和授权范围。Release 构建会导入默认客户端，保存渠道即可发起授权。控制台显示实际使用的 App ID。离线构建或使用自己的 OAuth 应用时，可为渠道填写配套的 Client ID 和 Client Secret，或在服务端同时设置 `ANTIGRAVITY_CLIENT_ID` 和 `ANTIGRAVITY_CLIENT_SECRET`。通过安装脚本部署时，可将环境变量写入仅管理员可读的 `/etc/talkthattalk/environment`，再重启服务。默认 Redirect URI 为 `http://localhost:51121/oauth-callback`，也可填写与 OAuth 客户端配置一致的地址。授权后网关会发现并保存账号的 Project ID，供模型请求和后续令牌刷新使用。

指定偏好时可传 `-H "X-TTT-Preferred-Upstream: $TTT_UPSTREAM_ID"`。旧名称含中文时可用 UTF-8 百分号编码。不可用或无权访问的偏好会被忽略。详见[路由设计](docs/routing-design.html)。

### OpenCode Go 决策模型

「OpenCode Go」预设的 Base URL 为 `https://opencode.ai/inference/go`。网关将该地址与各协议的相对端点拼接。编辑旧渠道时，同时核对 Base URL 和各协议端点。填入 Go API Key 后，可通过「获取模型」或手动添加 `jev-1.14`、`gemini-decision-1`、`gpt-6-luna-decision`。

| 渠道协议 | 网关入口 | OpenCode Go 相对端点 |
| --- | --- | --- |
| `openai` | `POST /v1/chat/completions` | `/openai/v1/chat/completions` |
| `openai_responses` | `POST /v1/responses` | `/openai/v1/responses` |
| `anthropic` | `POST /v1/messages` | `/anthropic/v1/messages` |
| `systemone` | `POST /v1/systemone` | `/systemone/v1/systemone` |
| `openai_decisions` | `POST /v1/decisions` | `/openai/v1/decisions` |

客户端使用 TalkThatTalk 的 API Key，向对应入口发送 JSON。System One 使用 `state` 和以问题名为键的 `questions` 对象。OpenAI Decisions 使用 `input` 和 `questions` 数组。这两个入口都返回上游的结构化 JSON 答案。 [OpenCode Go 决策模型文档](https://opencode.ai/zh/docs/console/go#decision-models)

```bash
curl http://127.0.0.1:18080/v1/decisions \
  -H "Authorization: Bearer $TTT_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"jev-1.14","input":"包裹迟到了三天","questions":[{"name":"late","type":"predicate","instructions":"这条消息是否提到包裹迟到？"}]}'
```

### 4. 运行测试与代码检查

CI 使用 Rust 1.97.1、Node 24，执行前端构建和锁定依赖的工作区测试。本地还建议运行格式与 Clippy 检查。端到端用例需要监听回环端口。

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```
