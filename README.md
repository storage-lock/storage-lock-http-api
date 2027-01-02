# storage-lock HTTP 锁服务

把 `Storage` 暴露成无状态 HTTP 锁服务：租约、owner、fencing token 语义全部在
服务端实现，客户端只做 HTTP 调用，不需要本地 CAS 逻辑。

## 读写接口（`admin.Service`）

- `GET    /locks`                   列出锁。
- `GET    /locks/{id}`              查看一把锁（持有者、读写模式、剩余租约、等待队列、fencing 版本）。
- `GET    /locks/{id}/waiters`      只返回等待队列。
- `GET    /locks/{id}/events`       **SSE 推送**：订阅锁状态变更（首次推送 snapshot，
  之后持有/释放/过期/等待队列变化实时推送），可替代轮询。底层复用 `StorageLock.Subscribe`
  与存储原生 Watch（跨进程/跨实例可见）。
- `POST   /locks/{id}/acquire`      获取锁，body `{"owner_id","mode","ttl","wait","fair"}`。
- `POST   /locks/{id}/renew`        续租，body `{"owner_id","ttl"}`。
- `POST   /locks/{id}/release`      释放锁，body `{"owner_id"}`（等价 `DELETE /locks/{id}`）。

SSE 消费示例：

```bash
curl -N http://host:8080/locks/order-1/events
# event: snapshot
# data: {"lock_id":"order-1","owner_id":"...","held":true,...}
# event: lock
# data: {"lock_id":"order-1","owner_id":"...","held":false,...}
```

语义要点：

- **租约模式**：服务端不启动看门狗（`DisableWatchDog=true`），租约按 `ttl`（如 `"5s"`）
  自然过期；客户端拿到锁后必须周期 `renew`，否则会被他人抢占（类似 Redisson lease 模式）。
- **fencing token**：`acquire` 返回 `fencing_token`，业务资源侧用它做原子护栏。
- **错误映射**：404 = 锁不存在，409 = 被他人持有（`ErrLockBusy`），400 = 请求体问题。
- **命名空间隔离**：`NewService(storage, namespace, opts)` 会为所有 lock ID 加
  `namespace/` 前缀。不同租户可共享同一份存储，同一端口挂在不同前缀下：

```go
mux := http.NewServeMux()
mux.Handle("/tenant-a/", http.StripPrefix("/tenant-a", svcA.Handler()))
mux.Handle("/tenant-b/", http.StripPrefix("/tenant-b", svcB.Handler()))
```

## 生产部署能力（`NewServiceWithOptions`）

`NewService` 保持原有零配置行为。挂到公网时改用 `NewServiceWithOptions`
把下面五项按需打开——零值即关闭，与原行为完全一致：

```go
svc, err := admin.NewServiceWithOptions(storage, "tenant-a", opts, admin.ServerOptions{
	Metrics:          true,                        // GET /metrics（Prometheus）
	MetricsNamespace: "storage_lock_http",         // 指标前缀，默认同此
	AdminToken:       os.Getenv("ADMIN_TOKEN"),    // 启用 POST /admin/sweep
	LockToken:        os.Getenv("LOCK_TOKEN"),     // /locks* 与 /coordination/* 鉴权
	Limiter: &admin.LimiterConfig{
		PerIPPerMin:     600,                      // 每 IP 每分钟
		PerTenantPerMin: 3000,                     // 每租户每分钟（X-Storage-Lock-Tenant）
	},
	Retention: &admin.RetentionConfig{             // 后台清理已释放墓碑
		Retention: 30 * 24 * time.Hour,            // 保留期，零值同上
		Interval:  time.Hour,
	},
})
defer svc.Close()                                  // 停后台限流回收与清理循环，幂等
err = svc.StartRetention(ctx)                      // 显式启动后台清理
```

> [!WARNING]
> **锁接口默认没有鉴权。** 不配置 `LockToken` 时，任何能连到端口的客户端都可以
> 用任意 `owner_id` 对任意 lock ID acquire / renew / release——`owner_id` 只是
> 请求体里的一段自报字符串，不是凭证。`/locks*` 与 `/coordination/*` 会把锁的读
> 与写全部暴露出去。只在内网/回环地址上运行不配 token 的服务；
> 一旦绑到 `0.0.0.0` 或公网，**必须**配置 `LockToken`（再配 `AdminToken`），并在
> 前面加一层 TLS 终止——服务本身只监听明文 HTTP，不提供 TLS。
>
> `LockToken` 是单租户共享密钥：所有客户端同一串，服务端不做按用户授权。
> 需要多租户隔离时用 `NewService` 的 namespace，每个租户起一个实例、各配各的 token。

- **锁接口鉴权**（`LockToken`）：配置后 `/locks`、`/locks/{id}` 及其子动作、
  `/coordination/*` 全部要求凭证，两种携带方式等价：
  `Authorization: Bearer <token>`（标准客户端）或 `X-API-Key: <token>`（
  不方便改 Authorization 头的网关/脚本）。缺失或错误一律 `401` +
  `WWW-Authenticate: Bearer realm="storage-lock"`，并计入 `auth_failures_total`。
  `LockToken` 为空时这些路径不做任何检查，与加该选项之前完全一致（向后兼容）。
  鉴权在限流之前执行，无效凭证不消耗配额。`/health`、`/metrics`、`/admin/*` 不受
  `LockToken` 影响：探针不带凭证，`/admin/*` 只认 `AdminToken`。

- **限流**：容量即"一分钟额度"，NAT 后多客户端共享同一 IP 不会彼此挤掉；
  超限返回 `429` + `Retry-After`。`/metrics` 与 `/health` 不计入限流
  （否则 Prometheus 抓取会把指标抓成 429）。
  `X-Forwarded-For` 可伪造，限流只防误用/扫描，不是权限边界。
- **指标**：`http_requests_total{method,route,status_class}`、
  `http_request_duration_seconds` 直方图、`rate_limited_total{scope}`、
  `auth_failures_total`、`panics_total`、`sweep_*`。
  `route` 已归一化（`/locks/{id}`），**不会**把 lock_id 当 label（基数会爆）。
- **运维端点**：`POST /admin/sweep`，需要 `Authorization: Bearer <AdminToken>`。
  未配置 token 时该路径直接 404（不暴露"有管理端点"）。
  - `?dry_run=1` 只统计不删除；
  - `?stale=1h` 额外清理"仍标记持有但租约已过期超过 1h"的僵尸锁——
    这是运维手动动作，时钟漂移可能误判，日常清理**从不**碰 `LockCount>0` 的记录；
  - 清理范围限定本实例的 namespace 前缀，多租户共用存储时不会删别的租户。
  - 返回 `{"swept","eligible","skipped_held","failed","truncated","stale","dry_run","duration"}`。
- **健康检查**：`GET /health`，无需鉴权，供探针使用。
  - 存储未实现 `storage.HealthCheckable` 时：HTTP 200，`{"status":"ok","health_storage":"unsupported"}`，
    只表示"服务与路由活着"，不误摘实例（截至 2027-01-01 已有 16 个内置后端实现：
    memory / filesystem / sqlite3 / leveldb / redis / etcd / mongodb / zookeeper / mysql /
    postgresql / mariadb / percona / oceanbase / tidb / cassandra / firebird，其余未接线）；
  - 存储实现了该接口且健康：200，`"health_storage":"ok"`；
  - 存储实现了该接口但探测失败：**503**，`{"status":"unhealthy","health_storage":"error","error":"<原因>"}`，
    探针据此把后端已挂的实例摘掉。

## 协调原语端点（信号量 / 队列 / 单次任务 / 计数器 / 限流）

这五类原语来自 `go-storage-lock-coordination`，与 `/locks` 共用同一个 `Storage`、
同一个 namespace、同一套租约与 fencing 语义。语义与客户端用法的权威文档在
`go-storage-lock-coordination/README.md`，这里只列 HTTP 契约。

**什么时候挂载**：`ServerOptions.Semaphores` 与 `ServerOptions.RateLimits` 声明了
至少一项时才挂载 `/coordination/`。容量与限流参数是部署契约，由运维在启动时写死；
未声明的名字一律 `404`——不让第一个到达的请求"顺手"把容量定下来，否则两个客户端
会各用各的容量，配额形同虚设。

```go
svc, err := admin.NewServiceWithOptions(storage, "tenant-a", lockOpts, admin.ServerOptions{
	Semaphores: map[string]int{"workers": 2},              // 名字 → 固定容量
	RateLimits: map[string]admin.RateLimitConfig{"api": {Rate: 5, Burst: 5}},
})
```

**无状态凭证**：服务端不保存任何句柄。信号量许可返回 `permit_id`，它把
`(slot_id, owner_id)` 编成不透明串；单次任务返回 `run_id`，它把 `(任务锁名, owner)`
编成不透明串。后续 `renew/release/complete/abandon` 都靠这组凭证重新装配（
`Semaphore.AdoptPermit` / `OnceTask.AdoptRun`），服务端会校验凭证里的 owner 确实
仍持有那个 slot / 执行权。凭证即持有权，泄露它等于泄露持有权，与 `owner_id` 同一安全模型。

**端到端顺序**（信号量，容量 2）：

```bash
B=http://127.0.0.1:18080
curl -s $B/coordination/semaphore/workers/acquire -XPOST -d '{"ttl":"30s"}'      # 201
# {"permit_id":"...","slot_id":"tenant-a/workers/permit/0","fencing_token":3,"ttl":"30s"}
curl -s $B/coordination/semaphore/workers/acquire -XPOST -d '{"ttl":"30s"}'      # 201（另一个 slot）
curl -s $B/coordination/semaphore/workers/acquire -XPOST -d '{}'                 # 409 满载
curl -s $B/coordination/semaphore/workers/renew -XPOST -d '{"permit_id":"..."}'  # 200 + 剩余租期
curl -s $B/coordination/semaphore/workers/release -XPOST -d '{"permit_id":"..."}'# 200
```

完整契约：

| 方法 | 路径 | 请求体 | 成功 | 失败 |
|---|---|---|---|---|
| POST | `/coordination/semaphore/{name}/acquire` | `{"ttl"}` | `201 {"permit_id","slot_id","fencing_token","ttl"}` | `409` 满载；`404` 未声明 |
| POST | `/coordination/semaphore/{name}/renew` | `{"permit_id","ttl"}` | `200 {"renewed","ttl"}` | `409` 凭证失效 |
| POST | `/coordination/semaphore/{name}/release` | `{"permit_id"}` | `200 {"released"}` | `409` 凭证失效 |
| GET | `/coordination/semaphore/{name}` | — | `200 {"capacity","declared"}` | — |
| POST | `/coordination/queue/{name}/push` | `{"id","payload"}` | `201 {"pushed"}` | `409` 同 id 仍在排队 |
| POST | `/coordination/queue/{name}/claim` | `{"owner","ttl"}`（owner 省略则服务端生成） | `201 {"queue","id","payload","owner","fencing_token"}` | `404` 空队列 |
| POST | `/coordination/queue/{name}/ack` | `{"id","owner"}` | `200 {"item_id","state"}` | `409` owner 不符 |
| POST | `/coordination/queue/{name}/cancel` | `{"id","owner"}` | `200 {"item_id","state"}` | `409` owner 不符 |
| GET | `/coordination/queue/{name}/peek` | — | `200 [{"id","payload","ready_at"}]` | — |
| POST | `/coordination/once/{task}/run` | `{"owner","ttl"}` | `201 {"run_id","owner","fencing_token","ttl"}` | `409` 他人正在执行；`404` 已执行 |
| POST | `/coordination/once/{task}/complete` | `{"run_id"}` | `200 {"task","state"}` | `404` 已完成/凭证无效；`409` 执行权丢失 |
| POST | `/coordination/once/{task}/abandon` | `{"run_id"}` | `200 {"task","state"}` | `409` 执行权丢失 |
| GET | `/coordination/counter/{name}` | — | `200 {"value"}` | — |
| POST | `/coordination/counter/{name}/add` | `{"delta"}` | `201 {"value"}` | `400` 参数非法 |
| POST | `/coordination/ratelimit/{name}/take` | `{"tokens"}` | `201 {"taken"}` | `429` 额度不足；`404` 未声明 |
| POST | `/coordination/ratelimit/{name}/refill` | `{"tokens"}` | `200 {"refilled"}` | `404` 未声明 |
| GET | `/coordination/ratelimit/{name}` | — | `200 {"tokens","rate","burst"}` | — |

**状态码语义**（与 Cloud API 共用同一张映射表）：

- `409` 资源被占着，稍后重试（满载 / 任务在执行 / 凭证失效 / owner 不符）；
- `404` 不存在或没有这样的东西（未声明 / 队列空 / 任务已执行完毕）；
- `429` 额度不足（限流桶）；
- `400` 请求本身有问题（非法 ttl / 凭证编错 / 名字含斜杠或过长）；
- `409` 与 `403` 的区别：`/locks` 用 `403` 表达"不是你的锁"，协调原语统一用 `409`，
  因为调用方的动作相同——重试或放弃，不需要区分"被占用"与"被拒绝"。

**租约与崩溃恢复**：许可、队列元素、单次任务都靠租约锁占住。调用方必须在返回的
`ttl` 内 `renew`（许可）/ `complete|abandon`（任务）；超时没续租，租约到期后
其他参与者按 D2 规则接管——这不是 bug，而是"至少执行一次"语义。队列元素被领走后
如果处理方崩溃，租约到期后元素自动重新可见（`peek` 里会再出现）。

## 客户端

- Python：`python-storage-lock/lock_client.py`，`LockClient(base_url)`。
- Java：`java-storage-lock/src/main/java/lock/storage/LockClient.java`（无依赖，
  JDK 11+ 原生 `java.net.http`）。

错误码按"调用方下一步该做什么"分类，两个语言完全对齐：

| 状态码 | 含义 | Python | Java | 调用方动作 |
|--------|------|--------|------|-----------|
| 409 | 别人正持有 | `LockBusyError` | `LockBusyException` | 等或排队（`wait=true`） |
| 429 | 被限流 / 重入层数超限 | `LockThrottledError`（带 `retry_after`） | `LockThrottledException`（`retryAfterSeconds()`） | 按 `Retry-After` 退避 |
| 410 | 租约已过期/已释放 | `LockNotHeldError` | `LockNotHeldException` | 重新 acquire，换新 fencing token |
| 404 | 这把锁不存在 | `LockNotFoundError` | `LockNotFoundException` | 检查 lock_id / 租户前缀 |

两者都提供结构化视图（字段与 `storage-lock-cli skills inspect` 同名）：
Python `inspect_view()` / `list_views()`，Java `inspectView()` / `AdminClient.listLocks()`。
视图里的 `status` 取 `held`/`free`，`fencing_token` 与 `version` 同源。

跨语言语义一致性由 `admin/cross_language_test.go` 验证：同一份存储 + 同一服务，
Python 与 Java 客户端依次跑 acquire/conflict/renew/release/inspect/租户隔离，
并断言 fencing token 严格递增、墓碑视图为 `free`、不存在的锁为 404。
测试内用 `python3 -c` 与 `javac`（编译客户端整套源码）/`java` 执行。
差异清单与遗留风险见 `docs/audits/2027-01-02-cross-language-contract.md`。

## 只读管理接口（`admin.Server`）

`admin.Server` 只读接口依然可用（上面的 GET 路由）。没有强制解锁/删除接口：
删除墓碑会让 fencing token 回退，管理面不允许做这件事。
