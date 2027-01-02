# Changelog

## v0.4.4
_发布日期：2027-01-02_

### 新增

- **`go-storage-lock-coordination` v0.3.1 → v0.3.3**：带上可过期许可续租、CAS 重试尊重 ctx
  与退避、版本耗尽返回 `ErrVersionExhausted`。
- **跨语言契约测试 A1-A9**：`admin/cross_language_test.go` 对着 http-api 的线上接口
  逐条验证 Java / Python 客户端所依赖的契约（字段名、状态词、错误码、租约语义），
  `admin/testdata/CrossLangMain.java` 纳入 `javac` 编译，客户端新增类漏编译会被测出来。
  审计记录 `docs/audits/2027-01-02-cross-language-contract.md`。
- `docs/README.md` 建立文档索引（审计 / 运维 / 指南分类，`docs/` 根只留索引）。

## v0.4.3
_发布日期：2027-01-01_

- feat: 锁接口可选鉴权（`ServerOptions.LockToken`）：配置后 `/locks*` 与
  `/coordination/*` 必须带 `Authorization: Bearer <token>` 或 `X-API-Key: <token>`，
  缺失/错误回 401 并计入 `auth_failures_total`；鉴权排在限流之前，无效凭证不消耗配额。
  `LockToken` 为空时行为与之前完全一致（向后兼容），`/health`、`/metrics`、`/admin/*` 不受影响。
  README 增加显著警告段：不配 token 时任意客户端可用任意 `owner_id` 读写任意锁。
- ci: workflow 增加每周 `schedule` 触发（周一 03:00 UTC），上游依赖发新版后可自动发现下游退化
- feat: `/health` 真实存储级探活落地（P1-4）：memory / filesystem / sqlite3 / sql-based（含
  mysql、postgresql）/ redis / etcd 六个内置后端实现 `storage.HealthCheckable` 后，`/health`
  对它们返回真实探活结果（不健康 503 且带原因），未实现的后端仍回 `unsupported` + 200；
  过时注释「目前 53 个后端都没有实现」已更新
- test: 新增 `TestHealth_RedisEndToEnd`，连真实 Redis 验证 200 → health_storage=ok，关闭客户端
  后翻成 503 且 error 指明 redis；`TestHealth_MemoryStorageStaysUnsupported` 随内存存储接线
  改写为 `TestHealth_BuiltinBackendsImplementHealthCheckable`

## v0.4.1
_发布日期：2026-12-30_

### 修复

- 队列 payload 不再丢失：go-storage-lock 升到 v0.3.8。v0.3.2 缺「抢占过期锁时保留 Extra」
  的修复，而队列把元素内容放在 `Extra` 里跨租约存活，于是 push 后再 claim 拿到空 payload
  （`admin/coordination_test.go:125` expected payload-1 actual 空）。go-storage 一并升到 v0.2.0。
- `go-storage-lock-coordination` 升到 v0.3.1（补齐 GOWORK=off 测试依赖 + redis v0.2.1）。

## v0.4.0
_发布日期：2026-12-30_

### 变更

- **依赖 `go-storage-lock-coordination` v0.2.0 → v0.3.0**：此前代码已经调用
  `Semaphore.AdoptPermit` / `OnceTask.AdoptRun`，但 go.mod 还指在 v0.2.0，外部视角
  （`GOWORK=off`，不读工作区 replace）构建会 `undefined: sem.AdoptPermit`。另外带上
  队列按入队顺序交付、payload 跨租约存活、`RateLimiter` 令牌饿死三个上游修复。

### 新增

- **协调原语端点**（`/coordination/{semaphore,queue,once,counter,ratelimit}/...`）：
  把 `go-storage-lock-coordination` 的五类原语暴露成无状态 HTTP，与 `/locks` 共用
  同一个 Storage、namespace、限流与指标。用 `ServerOptions.Semaphores` /
  `ServerOptions.RateLimits` 声明容量与限流参数后才挂载，未声明的名字 404。
  许可与单次任务用 `permit_id` / `run_id` 不透明凭证跨请求装配
  （`Semaphore.AdoptPermit` / `OnceTask.AdoptRun`，新增于 coordination v0.2.x）。
  契约见 README「协调原语端点」一节，端到端测试见 `admin/coordination_test.go`。

- `POST /locks/{id}/acquire` 接受 `fair`（JSON 布尔）。配合 `wait=true` 时
  按锁记录里的等待队列登记顺序发放，而不是所有等待者一起 CAS 抢；
  非等待模式下 `fair=true` 仍只尝试一次，拿不到返回 409。
  Java/Python 客户端已同步支持该参数。

- **服务端生产能力**（`NewServiceWithOptions` + `admin.ServerOptions`，全部可选，
  零值等于原行为）：
  - **限流**：按 IP 与租户（`X-Storage-Lock-Tenant`）两维令牌桶，超限 429 +
    `Retry-After`。容量按一分钟额度设计，避免 NAT 后共享 IP 互相挤掉；
    `/metrics` 与 `/health` 不占配额。
  - **指标**：`/metrics` 暴露 `http_requests_total`、`http_request_duration_seconds`
    直方图、`rate_limited_total{scope}`、`auth_failures_total`、`panics_total`、
    `sweep_*`；路由标签已归一化为 `/locks/{id}`，不把 lock_id 放进 label。
  - **运维端点**：`POST /admin/sweep`（Bearer `AdminToken`），支持 `dry_run=1`
    与 `stale=1h`（清理僵尸锁）。未配置 token 时该路径 404。清理限定本实例
    namespace 前缀，不会跨租户删除。
  - **后台清理**：`Retention` 配置后由 `SweepRunner` 定期删除已释放墓碑，
    **绝不**删除 `LockCount>0` 的记录。
  - `GET /health` 健康检查；`Service.Close()` 幂等停止后台任务。
  - **`/health` 接线 `storage.HealthCheckable`**（此前只回常量 `{"status":"ok"}`，
    存储挂了探针也看不出来）：存储实现了该可选接口时调用 `Health`，失败回 **503**
    （`status=unhealthy` + 错误原因）；未实现时保持 200 并标 `health_storage=unsupported`，
    不会因为"没接线"把实例误摘。目前 53 个后端都还没实现该接口，需要存储级探测的
    部署应优先实现它，而不是靠探针重试。回归：`admin/health_test.go`（4 个用例）。
- 中间件顺序：metrics 在外、限流在内，被 429 / 401 拒绝的请求同样计入指标。

### 构建

- `go 1.23.0`，依赖 `go-storage-lock v0.3.0`（Sweep/SweepRunner）与
  `go-storage-lock-prometheus v0.2.0`（ratelimit/servermetrics）。
- CI 改用 `go-version-file: go.mod`，不再硬编码 1.25。

## v0.2.1

### 安全修复

- **`handleList` 跨租户越权泄露**：此前经 `admin.New(...).list` 走空前缀
  `ListLocks(storage, "")`，挂了 namespace 的实例会把所有租户的锁一起列出。
  现在按本租户前缀列出并二次校验前缀，附两个回归测试（对旧实现会 FAIL）。

## v0.0.5
_发布日期：2026-10-23_

- ci: skip unavailable private cross-language clients

## v0.0.4
_发布日期：2026-10-23_

- build: use published lock and storage-events modules

## v0.0.3
_发布日期：2026-10-23_

- build: use published go-events v0.0.5
- feat: HTTP 锁服务完整化——acquire/renew/release + SSE 推送 + 跨语言客户端测试

## v0.0.2
_发布日期：2026-10-12_

- build: 去掉最后一批本地 replace，改为已发布版本

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace
