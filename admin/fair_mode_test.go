package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// T7：服务端此前不接受 fair 参数——README 与 Java/Python 客户端都没法请求公平排队。
// 这里验证 fair=true 走 Wait 时按登记顺序发放，而不是所有等待者一起 CAS 抢
// （后者在高并发下会出现"后来的先拿到"，就是不公平）。
func TestServiceFairAcquireServesInOrder(t *testing.T) {
	svc := newTestService(t)
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	// 先由 holder 占住锁。
	resp, body := doJSON(t, srv, http.MethodPost, "/locks/fair-q/acquire", map[string]any{
		"owner_id": "holder", "ttl": "5s",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("holder acquire = %d, body = %s", resp.StatusCode, body)
	}

	// 三个等待者按顺序发起 fair+wait 请求。
	// 必须逐个确认"已进入等待队列"再发下一个：并发起 goroutine 的顺序不可控，
	// 之前那份写法用 time.Sleep 错开，实测登记顺序仍会反过来（waiter-2 先登记）。
	var (
		mu    sync.Mutex
		order []string
		wg    sync.WaitGroup
	)
	for _, owner := range []string{"waiter-1", "waiter-2", "waiter-3"} {
		wg.Add(1)
		go func(ownerID string) {
			defer wg.Done()
			resp, _ := doJSON(t, srv, http.MethodPost, "/locks/fair-q/acquire", map[string]any{
				"owner_id": ownerID, "wait": true, "fair": true, "ttl": "5s",
			})
			if resp.StatusCode == http.StatusOK {
				mu.Lock()
				order = append(order, ownerID)
				mu.Unlock()
				doJSON(t, srv, http.MethodPost, "/locks/fair-q/release", map[string]any{"owner_id": ownerID})
			}
		}(owner)
		if !waitForWaiter(t, srv, "fair-q", owner) {
			t.Fatalf("%s never joined the wait queue", owner)
		}
	}

	// holder 让出后，等待者应当按登记顺序逐个拿到。
	resp, body = doJSON(t, srv, http.MethodPost, "/locks/fair-q/release", map[string]any{"owner_id": "holder"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("holder release = %d, body = %s", resp.StatusCode, body)
	}
	wg.Wait()

	if len(order) != 3 {
		t.Fatalf("fair waiters served = %v, want 3 in order", order)
	}
	for i, want := range []string{"waiter-1", "waiter-2", "waiter-3"} {
		if order[i] != want {
			t.Fatalf("fair order = %v, want waiter-1,waiter-2,waiter-3", order)
		}
	}
}

// waitForWaiter 轮询等待队列，确认某个 owner 已经登记在排队中。
func waitForWaiter(t *testing.T, srv *httptest.Server, lockID, owner string) bool {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, body := doJSON(t, srv, http.MethodGet, "/locks/"+lockID+"/waiters", nil)
		if resp.StatusCode == http.StatusOK && strings.Contains(body, owner) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// fair 非等待模式下，还没轮到自己时立即 409，而不是排队；请求本身必须被接受（不是 400）。
func TestServiceFairWithoutWaitReturns409NotBadRequest(t *testing.T) {
	svc := newTestService(t)
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	resp, body := doJSON(t, srv, http.MethodPost, "/locks/fair-try/acquire", map[string]any{"owner_id": "holder", "ttl": "5s"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("holder = %d, %s", resp.StatusCode, body)
	}
	time.Sleep(20 * time.Millisecond)
	resp, body = doJSON(t, srv, http.MethodPost, "/locks/fair-try/acquire", map[string]any{
		"owner_id": "other", "fair": true,
	})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("fair try while held = %d, body = %s (want 409)", resp.StatusCode, body)
	}
}
