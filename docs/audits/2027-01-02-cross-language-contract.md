# 跨语言客户端契约审计（2027-01-02）

本轮的收口文档：`java-storage-lock`、`python-storage-lock` 两个手写客户端和
`storage-lock-http-api` 服务端的契约核对。这些都是**同一套锁语义的第二/第三实现**，
它们和 Go 核心库不一致的地方，运维侧就是"同一份脚本换个语言行为就变了"，最难排查。

结论先说：找到 **9 处不一致**，其中 **5 处会静默出错**（不报错但拿到错数据/错判断），
本轮全部修掉并补了 18 个 Java 测试 + 18 个 Python 测试 + 一条编译源码跑的跨语言集成测试。

## 一、差异清单（每条有出处）

| # | 位置 | 问题 | 会怎样出错 | 严重度 |
|---|------|------|-----------|--------|
| A1 | `java-storage-lock/src/main/java/lock/storage/LockClient.java` `AcquireResult`（旧实现 `field()` + `parseLong()`） | 用手工字符串搜索解析 JSON：找 `"key":` 再截引号/数字 | 字段顺序变化、值里有转义引号、数字后跟字符串 → **静默返回空串或 0**；`fencing_token=0` 会被当成合法值写进下游 | 高 |
| A2 | 同上 `send()` | 只把 409 映射成 `LockBusyException`，429/410/404 一律裸 `IOException` | 调用方分不清"限流等一会儿"和"租约没了要重新 acquire"，只能整体重试 → 加重限流 | 高 |
| A3 | 同上 `doPostRaw` 的 `escape()` | 只转义 `\` 和 `"` | `owner_id` 含换行/控制字符时发出非法 JSON，服务端只回 400，真实原因丢失 | 中 |
| A4 | `java-storage-lock/.../AdminClient.java` | `listLocks`/`getLock`/`waiters` 返回**原始字符串** | 调用方必须自己解析；字段名一改就静默拿不到值，且与 `LockClient` 已有结构化结果不一致 | 中 |
| A5 | `python-storage-lock/admin_client.py` | 三个方法返回**原始字符串**，与同仓 `LockClient`（返回解析后结构）不一致 | 同上；而且旧测试 `assertIn("orders", client.list_locks())` 恰好把错误行为锁死了（字符串里确实含 "orders"） | 中 |
| A6 | `python-storage-lock/lock_client.py` | 只对 409 抛 `LockBusyError`，429/410/404 直接 `raise` 原始 `HTTPError` | 同 A2 | 高 |
| A7 | 两个客户端 | 都没有结构化视图：服务端 `/locks/{id}` 返回 `held/version/remaining_lease/waiters`，客户端只能拿到文本 | 运维脚本要去处理各语言自己的 JSON 解析，跨语言无法直接 diff | 中 |
| A8 | 两个客户端 vs CLI | CLI 的 `skills inspect` 输出 `status`（`held`/`free`）与 `fencing_token`；HTTP 服务端只给 `held` 布尔、不发 `fencing_token` | 同一个脚本读 CLI 的 `status` 能跑，读客户端输出就得改键名 → 两套代码路径 | 中 |
| A9 | `storage-lock-http-api/admin/cross_language_test.go` | `javac` 只编译 `LockClient.java` 一个文件 | 客户端只要新增任何类（本轮加了 `LockView`/`Json`），跨语言测试就整条编译失败 → 这条守卫实际不存在 | 中 |

服务端侧确认无误的部分（也已用真实服务验证，见第三节）：状态码划分与 Go 核心错误
一一对应 —— 404 `ErrLockNotFound`、409 `ErrLockBusy`、410 `ErrLeaseExpired`、
429 `ErrMaxReentrantDepth`（`admin/server.go:148` 的 `writeError`）。

## 二、改了什么

**Java**（`java-storage-lock`）

- `LockClient.AcquireResult` 改成真解析：新增 `Json.java`（约 200 行、零依赖的严格
  RFC 8259 子集解析器），取字段走 `optString`/`optLong`/`optBoolean`。缺字段仍按
  `omitempty` 语义返回空串/0（那是合法状态），但**类型不对就抛 `IOException`**，
  不再静默归零。
- 错误分类拆成四个具名异常：`LockBusyException`(409)、`LockThrottledException`(429)、
  `LockNotHeldException`(410)、`LockNotFoundException`(404)，前两个带
  `retryAfterSeconds()`（解析服务端 `Retry-After`）。
- 请求体改由 `jsonOf` 生成，按 RFC 8259 转义（含控制字符、`\n`、`\u`），布尔发裸
  `true/false`（服务端按 bool 解码）。
- 新增 `LockView`（结构化视图，字段与 Go `lockView`、CLI 同名）+ `AdminClient` 返回
  `List<LockView>`/`LockView`/`List<Waiter>`，原始文本保留为 `*Raw()`。
- 新增 `ErrorContract.java`：状态码 ↔ 异常 ↔ 调用方动作的对照表，作为三语言共用的锚点。
- **决定不引入 Gson**：这个库是薄网络客户端，用户为加一把锁不该被迫接受额外依赖；
  而且跨语言测试是用裸 `javac` 编译源码跑的，没有类路径。自带解析器 6 个测试覆盖。

**Python**（`python-storage-lock`）

- `lock_client.py`：新增 `StorageLockError` 基类与 `LockThrottledError`/`LockNotHeldError`/
  `LockNotFoundException`，`retry_after` 解析；新增 `inspect_view()`/`list_views()`，
  补齐 CLI 的 `status`/`fencing_token`（由 `version` 派生，两者同源）；`renew()` 支持 `ttl`。
- `admin_client.py`：三个方法返回解析后结构，原来的原始文本改名为 `*_raw()`；
  404/429 也走结构化异常。
- 旧测试 `admin_client_test.py` 里 `assertIn("orders", ...)` 改为按字段断言——它原本
  正好把"返回字符串"这个缺陷锁成绿灯。

## 三、验证

```
$ cd java-storage-lock && mvn -o test
[INFO] Tests run: 9 ... in lock.storage.JsonContractTest
[INFO] Tests run: 3 ... in lock.storage.LockClientSmokeTest
[INFO] Tests run: 6 ... in lock.storage.JsonTest
[INFO] Tests run: 18, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS

$ cd python-storage-lock && python3 -m unittest discover -p "*_test.py"
Ran 18 tests in 9.050s
OK

$ cd storage-lock-http-api && go test -count=1 -run TestCrossLanguageClients -v ./admin/
    cross_language_test.go:127: python client: PY-OK
    cross_language_test.go:148: java client: JAVA-OK
--- PASS: TestCrossLanguageClients (1.24s)

$ go test -count=1 ./...   # storage-lock-http-api 全量
ok  	github.com/storage-lock/storage-lock-http-api/admin	6.619s
```

**反向验证**（证明测试真能抓到回归，不是摆设）：把 `LockClient.java` 里 `case 429`
改回旧行为（吞成 `IOException`）后重跑：

```
[ERROR] Tests run: 12, Failures: 1 ... JsonContractTest.errorStatusesMapToDistinctExceptions
[ERROR] BUILD FAILURE
（改回后 BUILD SUCCESS）
```

**跨语言集成测试新增的断言**（用真实的 Go 内存存储起服务，只绑 127.0.0.1）：

- Python 与 Java 各自验证：fencing token 每次成功获取**严格递增**（`r3 > r`）；
- 释放后的墓碑记录 `status` 必须是 `free` 且 `owner_id` 必须清空（CLI 也是这样）；
- 持有中 `fencing_token == version`；
- 不存在的锁必须是 404 → `LockNotFoundError`/`LockNotFoundException`；
- `AdminClient.listLocks()` 里能找到这把锁且状态一致。

## 四、遗留风险

1. **403/423 仍未结构化**：服务端 `ErrNotYourTurn`(403)、`ErrLockNotBelongYou`(423)
   目前只到裸 `IOException`。它们出现在公平队列和 owner 校验里，调用方通常应该"按
   队列重试"或"检查 owner_id"，语义和其它错误不同，下一轮应补上具名异常。
2. **`status` 是客户端本地派生的**：服务端 HTTP 层不返回 `status` 与 `fencing_token`，
   两个客户端各自从 `held`/`version` 派生。如果哪天派发逻辑改了（比如引入 `expired`
   第三态），三处要同时改。更彻底的做法是让服务端直接发这两个字段。
3. **Java 侧未做读锁/公平队列的集成断言**：`AcquireOptions.read()/wait()/fair()`
   的请求体由 `LockClientSmokeTest` 用桩覆盖（布尔必须裸 true），但没有对着真实服务
   跑过"两个读者同时持有、写者被挡"的场景；Python 侧也没有。Go 侧的
   `cross_language_test.go` 只覆盖写锁互斥与租户隔离。
4. **`Java Json` 解析器是自己写的**：只覆盖 RFC 8259 核心子集（没有大数精度策略、
   没有 `\uD800` 代理对的特殊处理）。它只解析本库自己的响应体，边界已由 `JsonTest`
   固定，但不适合被别处拿来解析任意外部 JSON。
