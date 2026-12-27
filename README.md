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
把下面四项按需打开——零值即关闭，与原行为完全一致：

```go
svc, err := admin.NewServiceWithOptions(storage, "tenant-a", opts, admin.ServerOptions{
	Metrics:          true,                        // GET /metrics（Prometheus）
	MetricsNamespace: "storage_lock_http",         // 指标前缀，默认同此
	AdminToken:       os.Getenv("ADMIN_TOKEN"),    // 启用 POST /admin/sweep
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
    只表示"服务与路由活着"，不误摘实例（目前 53 个后端都还没实现该可选接口）；
  - 存储实现了该接口且健康：200，`"health_storage":"ok"`；
  - 存储实现了该接口但探测失败：**503**，`{"status":"unhealthy","health_storage":"error","error":"<原因>"}`，
    探针据此把后端已挂的实例摘掉。

## 客户端

- Python：`python-storage-lock/lock_client.py`，`LockClient(base_url)`，
  409 → `LockBusyError`。
- Java：`java-storage-lock/src/main/java/lock/storage/LockClient.java`（无依赖，
  JDK 11+ 原生 `java.net.http`），409 → `LockBusyException`。

跨语言语义一致性由 `admin/cross_language_test.go` 验证：同一份存储 + 同一服务，
Python 与 Java 客户端依次跑 acquire/conflict/renew/release/inspect/租户隔离，
全部通过（测试内用 `python3 -c` 与 `javac`/`java` 编译执行）。

## 只读管理接口（`admin.Server`）

`admin.Server` 只读接口依然可用（上面的 GET 路由）。没有强制解锁/删除接口：
删除墓碑会让 fencing token 回退，管理面不允许做这件事。
