# Changelog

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

## Unreleased

- build: 升级依赖到 go-storage/go-storage-lock v0.1.0
