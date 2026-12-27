# openai-stream-bridge

把「非流式」的 OpenAI 兼容请求，在网关这一层改成 **向上游流式收、向客户端一次性返回**。

```
客户端 (AstrBot 等，stream:false)
   │  POST /v1/chat/completions  (非流式)
   ▼
openai-stream-bridge  (局域网，例：OpenWrt 192.168.3.11:8099)
   │  POST /v1/chat/completions  stream:true + stream_options.include_usage
   ▼
上游中转 (New API 等，可套 Cloudflare)
   │  逐块 SSE 返回
   ▼
网关把 delta 拼成完整 chat.completion JSON → 一次性回给客户端
```

为什么需要：非流式请求要等上游把整段生成完才回响应，经过 Cloudflare 时超过等待上限（100 秒）会被 504/524 掐断；上游改成流式后首字节立刻回来，网关和客户端在局域网里慢慢收，不受那个上限影响。

## 行为

- `POST …/chat/completions`
  - 请求 `stream: true` → **原样透传**（SSE 直通，不改请求体）
  - 其余（`stream: false` 或没写）→ 强制 `stream: true`，并补 `stream_options.include_usage=true`，聚合后返回标准非流式 `chat.completion` JSON
  - 聚合字段：`content`、`reasoning_content` / `reasoning`、`tool_calls`（按 index 合并 id / name / arguments 分片）、`finish_reason`、`usage`
  - 上游非 200 → 原样返回上游状态码与响应体；流中出现 `{"error":…}` 块 → 返回 HTTP 502 + `{"error": …}`
- 其他路径（`/v1/models` 等）：原样反向代理（不缓冲，逐块 flush）
- `GET /healthz` → `{"ok":true,"version":"v1.0.0"}`
- 网关不保存任何密钥：`Authorization` 等请求头原样透传；日志不打请求体和密钥

## 参数 / 环境变量

| 参数 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `-listen` | `LISTEN` | `0.0.0.0:8099` | 监听地址 |
| `-upstream` | `UPSTREAM_BASE` | （必填） | 上游 base URL，如 `https://relay.example.com`（不要带 `/v1`，带了也会自动去重） |
| `-timeout` | `UPSTREAM_TIMEOUT` | `15m` | 单次上游请求最长耗时 |
| `-verbose` | `VERBOSE` | `false` | 详细日志 |
| `-no-usage-opt` | `NO_USAGE_OPT` | `false` | 不自动加 `stream_options.include_usage=true` |

## 使用

```sh
openai-stream-bridge -listen 0.0.0.0:8099 -upstream https://relay.example.com
```

然后把客户端的 OpenAI base URL 改成 `http://<网关IP>:8099/v1`（API Key、模型名都不变）。

## OpenWrt 部署（procd 自启动）

1. 下载对应架构的二进制（release 提供 `amd64` / `arm64` / `armv7` / `mipsle-softfloat` / `mips64le-softfloat`），例如：
   ```sh
   scp openai-stream-bridge-linux-mipsle-softfloat root@192.168.3.11:/usr/bin/openai-stream-bridge
   ssh root@192.168.3.11 'chmod +x /usr/bin/openai-stream-bridge'
   ```
2. 配置 `/etc/config/openai_stream_bridge`（模板：`deploy/openwrt/openai_stream_bridge.config`），把 `upstream` 改成你的中转 base URL：
   ```
   config service 'main'
       option listen '0.0.0.0:8099'
       option upstream 'https://relay.example.com'
       option timeout '15m'
       option verbose '0'
   ```
3. 安装 init 脚本：
   ```sh
   scp deploy/openwrt/openai_stream_bridge.init root@192.168.3.11:/etc/init.d/openai_stream_bridge
   ssh root@192.168.3.11 'chmod +x /etc/init.d/openai_stream_bridge'
   ```
4. 启用并启动：
   ```sh
   /etc/init.d/openai_stream_bridge enable
   /etc/init.d/openai_stream_bridge start
   ```
5. 检查：`wget -qO- http://127.0.0.1:8099/healthz`、`logread -e openai-stream-bridge | tail -n 30`
6. 防火墙：从 LAN 访问路由器本机端口通常默认放行；若被拒，在 `/etc/config/firewall` 的 lan 区域加一条允许 8099/tcp 的规则。

## 构建

```sh
go test ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o openai-stream-bridge .
# 例：OpenWrt mipsel 软浮点
CGO_ENABLED=0 GOOS=linux GOARCH=mipsle GOMIPS=softfloat go build -trimpath -ldflags "-s -w" -o openai-stream-bridge-linux-mipsle .
```

只用 Go 标准库，无第三方依赖。

## 许可

MIT
