# kratos-gateway

基于 Go、Kratos v3 和 kratos-kit 的 HTTP API 网关，为前端和外部客户端提供统一入口。网关根据请求匹配路由，将流量转发到 Consul 中的健康实例或指定的 HTTP(S) 地址，支持负载均衡、灰度分流、限流、被动熔断和安全请求重试。

```text
客户端 → 路由匹配 → 路由过滤器 → 负载均衡 → 反向代理 → 上游服务
                                 ↑
                         Consul 发现 / 静态地址
```

网关负责入口流量治理，鉴权、审计和脱敏等业务逻辑由上游服务处理。服务间 RPC 通过服务发现直接互调。

## 快速开始

运行源码需要 Go 1.27 和 Make。下面的静态转发示例还需要 Python 3 和 curl，使用临时目录保存示例文件和网关配置。

### 本地静态转发

1. 在一个终端启动测试上游。

   ```bash
   demo_root="$(mktemp -d)"
   printf 'kratos-gateway demo\n' > "$demo_root/demo"
   python3 -m http.server 9001 --bind 127.0.0.1 --directory "$demo_root"
   ```

2. 在另一个终端进入仓库根目录，将网关绑定到 `127.0.0.1:18080` 并配置静态路由。

   ```bash
   demo_conf="$(mktemp -d)"
   cat > "$demo_conf/server.yaml" <<'YAML'
   server:
     http:
       addr: 127.0.0.1:18080
   YAML
   cat > "$demo_conf/gateway.yaml" <<'YAML'
   gateway:
     routes:
       - id: demo
         predicates:
           - path: /demo
         target:
           urls:
             - http://127.0.0.1:9001
   YAML
   make run CONF="$demo_conf"
   ```

3. 从第三个终端验证网关就绪和请求转发。最后一条命令应输出 `kratos-gateway demo`。

   ```bash
   curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18080/healthz
   curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18080/readyz
   curl -fsS http://127.0.0.1:18080/demo
   ```

### 接入 Consul

仓库自带的配置启用了 Consul 注册与发现。启动前确认 Consul 可达，并按实际服务调整 `gateway.routes`。示例配置引用了 `kratos-admin` 和 `bi-service`，每条服务发现路由都需要匹配到实例，`/readyz` 才会返回 `200`。仅接入 Admin 时可先删除 `bi-service` 示例路由。

```bash
export CONSUL_HTTP_ADDR=127.0.0.1:8500
# Consul 启用 ACL 时，通过环境变量提供 CONSUL_HTTP_TOKEN。
make run CONF=configs APP_ENV=dev
# 等价命令：go run ./internal/cmd/server -c configs -e dev
```

当 `kratos-admin` 已注册且验证码接口可用时，可用下面的命令验证发现与转发。

```bash
curl -i http://127.0.0.1:8080/api/v1/base/captcha
```

## 配置与路由

| 文件 | 用途 |
| --- | --- |
| [`server.yaml`](configs/server.yaml) | 通用 HTTP 服务和中间件，默认监听 `:8080` |
| [`registry.yaml`](configs/registry.yaml) | Consul 注册与发现，`health_check: true` 启用注册实例的 TCP 健康检查 |
| [`gateway.yaml`](configs/gateway.yaml) | 网关超时、观测端点、服务目录和路由表，包含过滤器和灰度配置示例 |

`-c` 指定配置目录，`-e` 指定环境。启动时先加载基础文件，再合并匹配的 `*.{env}.yaml`。例如 `gateway.prod.yaml` 可以覆盖生产路由，`gateway.routes` 按整表替换。

### 路由匹配与上游

- 一条路由的所有谓词都须命中。`path` 按路径段匹配，例如 `/api/v1/base` 会命中自身和 `/api/v1/base/captcha` 等子路径。重叠路由优先匹配路径更深的一条，同深度按声明顺序。`method` 列表命中任一方法即可，`header` 要求配置的键值全部匹配。
- `target.urls` 非空时使用静态地址，否则按 `target.service` 查询 Consul。发现路由可以通过 `scheme` 和 `version` 筛选实例。`lb` 默认使用 `round_robin`，也支持平滑加权轮询 `wrr`，发现实例的权重来自元数据 `weight`。
- 灰度由同组路由的 `weight` 谓词配置。组内 `key` 一致，权重总和为 `100`。网关按指定请求头做稳定哈希，请求头缺失或未配置时取客户端连接的 IP。可配合 `target.version` 将不同份额的请求转发到不同版本。
- `gateway.catalog.enabled` 可开启 Consul 自描述路由。服务实例用 `gateway_routes` 声明逗号分隔的路径前缀，按需用 `gateway_lb` 声明负载均衡算法。聚合路由只使用声明了对应前缀的实例，`gateway.catalog.service_prefixes` 可限制扫描范围。同一前缀下，符合条件的手写路由优先于目录路由。

### 过滤器与故障处理

| 过滤器 | `args` | 行为 |
| --- | --- | --- |
| `rewrite` | `prefix`, `replacement` | 改写转发路径的前缀 |
| `add-header` | `key`, `value` | 设置上游请求头 |
| `response-header` | `key`, `value` | 覆盖响应头，支持 WebSocket 升级响应 |
| `rate-limit` | `rate`, `burst` | 对路由使用进程内令牌桶，超过限额返回 `429` |
| `timeout` | `duration` | 限制该路由的请求时长 |

服务发现上游池支持节点级被动熔断，默认连续失败 `5` 次后熔断 `10s`。同一上游池的路由共享熔断参数，显式配置须一致。`target.max_retry` 默认允许一次重试，仅处理 `GET`、`HEAD`、`OPTIONS`、`TRACE` 在响应开始前的连接类错误，且请求体须为空或可重放。没有可用上游时返回 `503`，路由超时（含 `timeout` 过滤器到点）返回 `504`，代理转发失败时通常返回 `502`。

### 热更新与长连接

- 本地模式轮询 `gateway.routes` 的变化。配置解析或装配失败时保留旧路由表。切换到新的服务发现上游池时，已有路由表继续服务，直到新上游池收到首次快照。
- 配置远程 Provider 时，启动阶段加载合并后的配置，后续通过重启加载配置变更。HTTP 监听、观测开关和目录设置也在启动时读取。
- SSE 和 WebSocket 直接转发。长连接路由应保持全局 `server.http.timeout` 未设置，并省略路由级 `timeout`。`target.sticky` 可在同一客户端连接内按上游池优先复用节点，新连接会重新选择。

## 健康检查与部署

| 端点 | 行为 |
| --- | --- |
| `/healthz` | 存活探针，HTTP 服务响应时返回 `200` |
| `/readyz` | 接流探针，停机、启用的目录尚未发布首个快照，或任一已发布的发现路由缺少匹配节点时返回 `503`。上游节点检查仅适用于服务发现路由 |
| `/metrics` | Prometheus 指标，默认开启，可用 `gateway.server.metrics` 关闭 |
| `/gw-stats` | 上游池统计，包含内网拓扑，默认关闭。通过 `gateway.server.stats` 开启后限内部访问 |

代理默认在 `X-GW-Upstream` 响应头中返回所选节点地址，对外部署时可由入口代理移除。停机时网关将就绪探针切为 `503`，并在 `gateway.server.shutdown_timeout`（默认 `30s`）内排空 HTTP 请求和 WebSocket 连接，超时后关闭剩余连接。

在 Docker Desktop 上，容器可通过 `host.docker.internal` 访问宿主机的 Consul。其他部署环境应使用容器可达的 Consul 地址，并确认 Consul 返回的上游地址也可从容器访问。

```bash
docker build -t kratos-gateway .
docker run --rm -p 8080:8080 \
  -e CONSUL_HTTP_ADDR=host.docker.internal:8500 \
  kratos-gateway
```

镜像默认使用 `-c /app/configs -e prod` 启动，并在容器的 `8080` 端口探测 `/readyz`。bootstrap 默认在配置目录创建 `root.key`。只读挂载配置时，需提供容器用户可读取的根密钥，或在 `key.yaml` 中配置密钥 Provider。

## 开发与验证

| 目录 | 职责 |
| --- | --- |
| `api/proto`、`api/gen/go` | 网关配置 Proto 与 Buf 生成产物 |
| `internal/cmd/server`、`internal/module` | 命令入口、Wire 装配和生命周期管理 |
| `internal/config` | 网关配置解码与本地路由监听 |
| `internal/biz/gateway` | 路由装配、匹配、过滤器和反向代理 |
| `internal/data` | Consul 目录、健康实例订阅和上游池管理 |
| `internal/server` | HTTP 服务、观测端点和连接排空 |

```bash
make build          # 构建 bin/gateway
make test           # 执行 go test ./...
make check          # 执行 go vet ./... 和测试
make gen            # 重新生成 Proto 和 Wire 代码
```

`make gen` 需要 `buf`、`protoc-gen-go` 和 `wire`。生成器可放在 `PATH` 或 Go 的二进制安装目录中。

## 相关仓库

- 首个接入验证的业务服务 [kratos-admin](https://github.com/liujitcn/kratos-admin)
- 提供启动、配置和注册组件的 [kratos-kit](https://github.com/liujitcn/kratos-kit)

许可证见 [MIT](LICENSE)。
