package admin

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// call 发一个请求并返回状态码；headers 非空时逐个设置。
func call(t *testing.T, srv *httptest.Server, method, path string, headers map[string]string) int {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// TestLockAuthRequiresTokenWhenConfigured 验证配置 LockToken 后业务接口必须带凭证：
// 无凭证/错凭证 401，Authorization: Bearer 与 X-API-Key 两种形式都接受。
func TestLockAuthRequiresTokenWhenConfigured(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{
		LockToken:  "t0k3n",
		Metrics:    true,
		Semaphores: map[string]int{"sem": 1},
	})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	bearer := map[string]string{"Authorization": "Bearer t0k3n"}
	apiKey := map[string]string{"X-API-Key": "t0k3n"}

	// 无凭证：列表、单个锁、协调原语一律 401。
	for _, path := range []string{"/locks", "/locks/x", "/coordination/semaphore/sem/try"} {
		if code := call(t, srv, http.MethodGet, path, nil); code != http.StatusUnauthorized {
			t.Fatalf("GET %s without credentials = %d, want 401", path, code)
		}
	}
	// 写操作同样拦截。
	if code := call(t, srv, http.MethodPost, "/locks/x/acquire", nil); code != http.StatusUnauthorized {
		t.Fatalf("acquire without credentials = %d, want 401", code)
	}
	// 错误凭证。
	if code := call(t, srv, http.MethodGet, "/locks", map[string]string{"Authorization": "Bearer wrong"}); code != http.StatusUnauthorized {
		t.Fatalf("wrong bearer = %d, want 401", code)
	}
	if code := call(t, srv, http.MethodGet, "/locks", map[string]string{"X-API-Key": "wrong"}); code != http.StatusUnauthorized {
		t.Fatalf("wrong api key = %d, want 401", code)
	}
	// 正确凭证：两种形式都放行。
	if code := call(t, srv, http.MethodGet, "/locks", bearer); code != http.StatusOK {
		t.Fatalf("bearer /locks = %d, want 200", code)
	}
	if code := call(t, srv, http.MethodGet, "/locks", apiKey); code != http.StatusOK {
		t.Fatalf("api key /locks = %d, want 200", code)
	}
	// /health 与 /metrics 是运维/探针接口，不参与锁鉴权。
	if code := call(t, srv, http.MethodGet, "/health", nil); code == http.StatusUnauthorized {
		t.Fatalf("/health must stay open, got 401")
	}
	if code := call(t, srv, http.MethodGet, "/metrics", nil); code != http.StatusOK {
		t.Fatalf("/metrics must stay open, got %d", code)
	}
}

// TestLockAuthBackwardCompatible 验证未配置 LockToken 时行为与之前完全一致。
func TestLockAuthBackwardCompatible(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	if code := call(t, srv, http.MethodGet, "/locks", nil); code != http.StatusOK {
		t.Fatalf("open /locks = %d, want 200", code)
	}
	if code := call(t, srv, http.MethodPost, "/locks/x/acquire", nil); code == http.StatusUnauthorized {
		t.Fatalf("open acquire must not require credentials, got 401")
	}
}

// TestLockAuthWithoutMetricsDoesNotPanic 验证未开启指标时鉴权失败不能 panic
// （IncAuthFailure 在 nil Registry 上是解引用崩溃）。
func TestLockAuthWithoutMetricsDoesNotPanic(t *testing.T) {
	svc := newServerSvc(t, ServerOptions{LockToken: "t0k3n", AdminToken: "adm"})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	if code := call(t, srv, http.MethodGet, "/locks", nil); code != http.StatusUnauthorized {
		t.Fatalf("no metrics, no credentials = %d, want 401", code)
	}
	// 管理端点在同样配置下也不能 panic。
	if code := call(t, srv, http.MethodPost, "/admin/sweep", nil); code != http.StatusUnauthorized {
		t.Fatalf("no metrics, admin no credentials = %d, want 401", code)
	}
}
