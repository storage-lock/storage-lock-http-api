package admin

// /health 接线 storage.HealthCheckable 的回归测试。
//
// 背景：go-storage 早就定义了可选接口 HealthCheckable，但 HTTP 服务端的 /health 只回
// 常量 {"status":"ok"}，存储挂了探针也看不出来。这里锁定新的判定口径：
//   - 存储没实现接口 → 200 + health_storage=unsupported（不误摘实例）
//   - 实现且健康   → 200 + health_storage=ok
//   - 实现且不健康 → 503 + status=unhealthy + error（探针据此摘除实例）

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	memory_storage "github.com/storage-lock/go-memory-storage"
	redis_storage "github.com/storage-lock/go-redis-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// failingHealthStorage 包装内存存储并额外实现 storage.HealthCheckable。
// 用包装而不是改内存存储：Health 是可选能力，只有显式实现它的实现才应被探测。
type failingHealthStorage struct {
	*memory_storage.MemoryStorage
	err    error
	called int
}

func (f *failingHealthStorage) Health(ctx context.Context) error {
	f.called++
	return f.err
}

func healthService(t *testing.T, store storage.Storage) *Service {
	t.Helper()
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 3 * time.Second
	svc, err := NewServiceWithOptions(store, "", options, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc
}

func getHealth(t *testing.T, svc *Service) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("健康检查响应不是 JSON: %q", rec.Body.String())
	}
	return rec.Code, body
}

// noHealthStorage 是一个"只有基础 Storage 能力、没有 Health"的实现样本。
// 内存存储自 v0.4.0 起实现了 Health，不能再用它代表 unsupported 分支，
// 所以这里用组合类型把 Health 方法藏起来（方法集里没有 Health）。
type noHealthStorage struct {
	storage.Storage
}

func TestHealth_StorageWithoutHealthCheckableIsOK(t *testing.T) {
	// 用 noHealthStorage 包装真实内存存储作为"没接线"的样本。
	svc := healthService(t, &noHealthStorage{Storage: memory_storage.NewMemoryStorage()})

	code, body := getHealth(t, svc)
	if code != http.StatusOK {
		t.Fatalf("未实现 HealthCheckable 时 /health 状态码 = %d，期望 200", code)
	}
	if body["status"] != "ok" || body["health_storage"] != "unsupported" {
		t.Fatalf("未实现时应回 status=ok / health_storage=unsupported，实际 %v", body)
	}
}

func TestHealth_HealthyStorageReportsOK(t *testing.T) {
	store := &failingHealthStorage{MemoryStorage: memory_storage.NewMemoryStorage()}
	svc := healthService(t, store)

	code, body := getHealth(t, svc)
	if code != http.StatusOK {
		t.Fatalf("存储健康时 /health 状态码 = %d，期望 200", code)
	}
	if body["status"] != "ok" || body["health_storage"] != "ok" {
		t.Fatalf("存储健康时应回 status=ok / health_storage=ok，实际 %v", body)
	}
	if store.called != 1 {
		t.Fatalf("存储健康时 Health 应被调用 1 次，实际 %d", store.called)
	}
}

func TestHealth_UnhealthyStorageReports503(t *testing.T) {
	store := &failingHealthStorage{
		MemoryStorage: memory_storage.NewMemoryStorage(),
		err:           errors.New("pv 已失联"),
	}
	svc := healthService(t, store)

	code, body := getHealth(t, svc)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("存储不健康时 /health 状态码 = %d，期望 503（探针需要能摘掉实例）", code)
	}
	if body["status"] != "unhealthy" || body["health_storage"] != "error" {
		t.Fatalf("存储不健康时应回 status=unhealthy / health_storage=error，实际 %v", body)
	}
	if body["error"] != "pv 已失联" {
		t.Fatalf("错误原因应原样带回，实际 %v", body["error"])
	}
}

// TestHealth_BuiltinBackendsImplementHealthCheckable 锁定 v0.4.0 的接线范围：
// 内置后端里 memory / filesystem 必须实现 HealthCheckable，而"没接线"的样本
// 仍要用真实内存存储以外的类型来证明 unsupported 分支可达（见
// TestHealth_StorageWithoutHealthCheckableIsOK 用的 noHealthStorage 包装）。
func TestHealth_BuiltinBackendsImplementHealthCheckable(t *testing.T) {
	var memoryTarget any = memory_storage.NewMemoryStorage()
	if _, ok := memoryTarget.(interface{ Health(context.Context) error }); !ok {
		t.Fatal("go-memory-storage 应实现 Health：v0.4.0 起内置后端按 P1-4 接线")
	}
	store := healthService(t, memory_storage.NewMemoryStorage())
	code, body := getHealth(t, store)
	if code != http.StatusOK || body["health_storage"] != "ok" {
		t.Fatalf("内存存储健康时应回 200 + health_storage=ok，实际 %d %v", code, body)
	}
}

// ------------------------------------------------ ---------------------------------------------------------------------

// TestHealth_RedisEndToEnd 是 P1-4 验收项 2/3 的真实介质验证：
//   - 连上真实 Redis（本机 sl-redis-main:16381）后 /health 回 200 + health_storage=ok；
//   - 把底层 Redis 客户端关掉（模拟后端失联）后同一路径回 503，且 error 里必须出现
//     redis —— 运维一眼能看出是哪一层挂了，而不是笼统的 503。
//
// 没设 STORAGE_LOCK_TEST_REDIS_URI 时跳过，保证没有 Redis 的 CI 也能跑。
func TestHealth_RedisEndToEnd(t *testing.T) {
	uri := os.Getenv("STORAGE_LOCK_TEST_REDIS_URI")
	if uri == "" {
		t.Skip("未设置 STORAGE_LOCK_TEST_REDIS_URI，跳过真实 Redis 健康检查用例")
	}
	opts, err := redis.ParseURL(uri)
	if err != nil {
		t.Fatalf("解析 STORAGE_LOCK_TEST_REDIS_URI 失败: %v", err)
	}
	client := redis.NewClient(opts)
	store, err := redis_storage.NewRedisStorage(context.Background(),
		redis_storage.NewRedisStorageOptions().
			SetConnectionManager(redis_storage.NewRedisConnectionManagerFromClient(client)).
			SetKeyPrefix("health-e2e"))
	if err != nil {
		t.Fatalf("创建 redis storage 失败（先确认 %s 可达）: %v", uri, err)
	}
	svc := healthService(t, store)

	code, body := getHealth(t, svc)
	if code != http.StatusOK || body["health_storage"] != "ok" {
		t.Fatalf("Redis 可达时 /health 应为 200 + health_storage=ok，实际 %d %v", code, body)
	}

// 后端失联：关掉底层客户端后 PING 必然失败，/health 必须翻成 503 且指明 redis。
	if err := client.Close(); err != nil {
		t.Fatalf("关闭 redis 客户端失败: %v", err)
	}
	code, body = getHealth(t, svc)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("Redis 失联时 /health 状态码 = %d，期望 503", code)
	}
	if body["status"] != "unhealthy" || body["health_storage"] != "error" {
		t.Fatalf("Redis 失联时应回 status=unhealthy / health_storage=error，实际 %v", body)
	}
	errText, _ := body["error"].(string)
	if !strings.Contains(strings.ToLower(errText), "redis") {
		t.Fatalf("503 的 error 必须指明 redis，实际 %q", errText)
	}
}
