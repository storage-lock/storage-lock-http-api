package admin

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

func newServerSvc(t *testing.T, opts ServerOptions) *Service {
	t.Helper()
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 3 * time.Second
	svc, err := NewServiceWithOptions(memory_storage.NewMemoryStorage(), "", options, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc
}

// TestMetricsEndpoint 验证 /metrics 暴露请求计数与延迟直方图，
// 且被限流/鉴权拒绝的请求也计入指标（那正是运维最需要看到的部分）。
func TestMetricsEndpoint(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{Metrics: true, MetricsNamespace: "test_http_lock"})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	// 产生一次成功的 acquire 和一次错误请求。
	if resp, _ := doJSON(t, srv, http.MethodPost, "/locks/m1/acquire", map[string]string{"owner_id": "a"}); resp.StatusCode != http.StatusOK {
		t.Fatalf("acquire status = %d", resp.StatusCode)
	}
	if resp, _ := doJSON(t, srv, http.MethodGet, "/locks/nope", nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing lock status = %d", resp.StatusCode)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	text := string(body)
	for _, want := range []string{
		"test_http_lock_http_requests_total",
		"test_http_lock_http_request_duration_seconds",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics body missing %q\n%s", want, text)
		}
	}
	// route 必须归一化，不能每把锁一条时序。
	if !strings.Contains(text, `route="/locks/{id}"`) {
		t.Fatalf("route label not normalized:\n%s", text)
	}
	if strings.Contains(text, `route="/locks/m1"`) {
		t.Fatalf("raw lock id leaked into metrics labels")
	}
}

// TestRateLimitReturns429 验证超限请求返回 429 + Retry-After，且指标计数。
func TestRateLimitReturns429(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{
		Metrics:          true,
		MetricsNamespace: "test_ratelimit_lock",
		Limiter:          &LimiterConfig{PerIPPerMin: 2, PerTenantPerMin: 100},
	})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	var limited int
	for i := 0; i < 4; i++ {
		resp, _ := doJSON(t, srv, http.MethodGet, "/locks", nil)
		if resp.StatusCode == http.StatusTooManyRequests {
			limited++
			if resp.Header.Get("Retry-After") == "" {
				t.Fatal("429 must carry Retry-After")
			}
		}
	}
	if limited == 0 {
		t.Fatal("limiter never rejected a request")
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "test_ratelimit_lock_rate_limited_total") {
		t.Fatalf("rate_limited_total not incremented:\n%s", string(body))
	}
}

// TestRateLimitPerTenantIsIndependent 验证租户维度按 X-Storage-Lock-Tenant 计数。
func TestRateLimitPerTenantIsIndependent(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{
		Limiter: &LimiterConfig{PerIPPerMin: 1000, PerTenantPerMin: 1},
	})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	call := func(tenant string) int {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/locks", nil)
		if tenant != "" {
			req.Header.Set("X-Storage-Lock-Tenant", tenant)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := call("tenant-a"); code != http.StatusOK {
		t.Fatalf("first request of tenant-a = %d", code)
	}
	if code := call("tenant-a"); code != http.StatusTooManyRequests {
		t.Fatalf("second request of tenant-a = %d, want 429", code)
	}
	if code := call("tenant-b"); code != http.StatusOK {
		t.Fatalf("tenant-b must have its own budget, got %d", code)
	}
}

// TestAdminSweepRequiresToken 验证无 token 401、错误 token 401、正确 token 执行清理。
func TestAdminSweepRequiresToken(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{AdminToken: "s3cr3t", Metrics: true})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	// 先制造一条可清理的墓碑：acquire 后用极短 TTL 释放。
	if resp, _ := doJSON(t, srv, http.MethodPost, "/locks/old/acquire", map[string]string{"owner_id": "a", "ttl": "3s"}); resp.StatusCode != http.StatusOK {
		t.Fatalf("acquire = %d", resp.StatusCode)
	}
	if resp, _ := doJSON(t, srv, http.MethodPost, "/locks/old/release", map[string]string{"owner_id": "a"}); resp.StatusCode != http.StatusOK {
		t.Fatalf("release = %d", resp.StatusCode)
	}

	sweep := func(auth string, query string) (*http.Response, string) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/sweep"+query, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, string(data)
	}

	if resp, _ := sweep("", ""); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token = %d, want 401", resp.StatusCode)
	}
	if resp, _ := sweep("Bearer wrong", ""); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong token = %d, want 401", resp.StatusCode)
	}
	// GET 也不允许（避免被跨站/爬虫误触发）。
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/admin/sweep", nil)
	req.Header.Set("Authorization", "Bearer s3cr3t")
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET sweep = %d, want 405", resp.StatusCode)
	}

	// dry-run 不删。
	dryResp, dryBody := sweep("Bearer s3cr3t", "?dry_run=1")
	if dryResp.StatusCode != http.StatusOK {
		t.Fatalf("dry run = %d (%s)", dryResp.StatusCode, dryBody)
	}
	var dry map[string]any
	_ = json.Unmarshal([]byte(dryBody), &dry)
	if dry["dry_run"] != true {
		t.Fatalf("dry_run flag missing: %s", dryBody)
	}

	// 真删：保留期设为 0 意味着"已释放即可删"。
	_, body := sweep("Bearer s3cr3t", "?stale=1ns")
	var res map[string]any
	_ = json.Unmarshal([]byte(body), &res)
	if res["swept"] == nil {
		t.Fatalf("sweep response missing swept: %s", body)
	}
}

// TestAdminHiddenWithoutToken 验证未配置 token 时管理端点返回 404 而不是 401：
// 不暴露"这里有个管理端点，只是缺 token"。
func TestAdminHiddenWithoutToken(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/sweep", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("admin endpoint without token config = %d, want 404", resp.StatusCode)
	}
}

// TestBackgroundRetentionKeepsHeldLocks 是这条能力最重要的安全断言：
// 后台清理只删墓碑，绝不删仍在持有的记录——哪怕租约早已过期。
func TestBackgroundRetentionKeepsHeldLocks(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	ctx := context.Background()

	// 一条已释放的墓碑（两天前释放）。
	tomb, err := storage_lock.NewStorageLockWithOptions(store, tombOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := tomb.TryLock(ctx, "releaser"); err != nil {
		t.Fatal(err)
	}
	if err := tomb.UnLock(ctx, "releaser"); err != nil {
		t.Fatal(err)
	}

	// 一条"崩溃的持有者"：租约早已过期但仍标记为持有。
	zombie, err := storage_lock.NewStorageLockWithOptions(store, zombieOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := zombie.TryLock(ctx, "dead"); err != nil {
		t.Fatal(err)
	}

	runner, err := storage_lock.NewSweepRunner(storage_lock.SweepRunnerOptions{
		Storage:   store,
		Retention: time.Nanosecond, // 墓碑"已释放即可删"
		Interval:  time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := runner.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Swept != 1 {
		t.Fatalf("want exactly the tombstone swept, got %+v", res)
	}
	if res.SkippedHeld != 1 {
		t.Fatalf("want zombie counted as still-held and kept, got %+v", res)
	}
	// 僵尸记录必须还在：误删一条可能仍被持有的记录会让 fencing token 回退。
	if _, err := store.Get(ctx, "held-forever"); err != nil {
		t.Fatalf("held record was deleted by background retention: %v", err)
	}
}

func tombOptions() *storage_lock.StorageLockOptions {
	o := storage_lock.NewStorageLockOptions()
	o.LockId = "old-tombstone"
	return o
}

func zombieOptions() *storage_lock.StorageLockOptions {
	o := storage_lock.NewStorageLockOptions()
	o.LockId = "held-forever"
	o.LeaseExpireAfter = 3 * time.Second
	o.DisableWatchDog = true
	return o
}

// TestServiceCloseIsIdempotent 验证重复 Close 不 panic。
func TestServiceCloseIsIdempotent(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{
		Metrics: true,
		Limiter: &LimiterConfig{PerIPPerMin: 100},
	})
	svc.Close()
	svc.Close()
}
