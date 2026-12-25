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
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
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

func TestHealth_StorageWithoutHealthCheckableIsOK(t *testing.T) {
	// 用真实内存存储（不实现 Health）作为"没接线"的真实样本。
	svc := healthService(t, memory_storage.NewMemoryStorage())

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

func TestHealth_MemoryStorageStaysUnsupported(t *testing.T) {
	// 真实内存存储没有实现 Health 方法：用真实类型断言，防止"包装类才是唯一被探测对象"
	// 这类实现被误判成所有存储都能探测。
	var target any = memory_storage.NewMemoryStorage()
	if _, ok := target.(interface{ Health(context.Context) error }); ok {
		t.Fatal("go-memory-storage 不应实现 Health：探测只对显式实现 HealthCheckable 的后端生效")
	}
}
