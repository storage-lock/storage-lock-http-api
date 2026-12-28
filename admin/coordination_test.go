package admin

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	memory_storage "github.com/storage-lock/go-memory-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	coordination "github.com/storage-lock/go-storage-lock-coordination"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCoordinationService 起一个带协调原语声明的服务，返回 handler。
// 用内存存储：这些测试验证的是 HTTP 契约（凭证往返、状态码、错误映射），
// 真实介质的语义另由 go-storage-lock-coordination 的 T5 套件覆盖。
func newCoordinationService(t *testing.T) http.Handler {
	t.Helper()
	store := memory_storage.NewMemoryStorage()
	svc, err := NewServiceWithOptions(store, "tenant-a", *storage_lock.NewStorageLockOptions(), ServerOptions{
		Semaphores: map[string]int{"workers": 2},
		RateLimits: map[string]RateLimitConfig{"api": {Rate: 5, Burst: 5}},
	})
	require.NoError(t, err)
	t.Cleanup(svc.Close)
	return svc.Handler()
}

func doCoordJSON(t *testing.T, h http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body == nil {
		reader = bytes.NewReader(nil)
	} else {
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCoordinationSemaphoreLifecycle(t *testing.T) {
	h := newCoordinationService(t)

	first := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/acquire", nil)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	var permit permitResponse
	require.NoError(t, json.Unmarshal(first.Body.Bytes(), &permit))
	require.NotEmpty(t, permit.PermitID)
	require.Contains(t, permit.SlotID, "tenant-a/workers/permit/")

	second := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/acquire", nil)
	require.Equal(t, http.StatusCreated, second.Code)
	var permit2 permitResponse
	require.NoError(t, json.Unmarshal(second.Body.Bytes(), &permit2))
	require.NotEqual(t, permit.SlotID, permit2.SlotID)
	require.NotEqual(t, permit.PermitID, permit2.PermitID)

	// 容量 2 已满：第三个请求得到 409，且不会留下半个许可。
	full := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/acquire", nil)
	require.Equal(t, http.StatusConflict, full.Code, full.Body.String())

	// 续租用凭证重新装配，返回剩余租期。
	renew := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/renew",
		map[string]string{"permit_id": permit.PermitID, "ttl": "30s"})
	require.Equal(t, http.StatusOK, renew.Code, renew.Body.String())
	var renewed map[string]string
	require.NoError(t, json.Unmarshal(renew.Body.Bytes(), &renewed))
	require.Equal(t, permit.SlotID, renewed["renewed"])
	require.NotEmpty(t, renewed["ttl"])

	// 伪造凭证：拿真实 slot 配别人的 owner，必须被拒（409），
	// 否则凭证就退化成"知道 slot 名就能释放别人的许可"。
	forged := encodeCredential(permit.SlotID, "tenant-a/1/permit-their-owner")
	rec := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/release",
		map[string]string{"permit_id": forged})
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())

	// 释放后凭证失效：同一个凭证再续租得到 409（ErrPermitLost）。
	release := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/release",
		map[string]string{"permit_id": permit.PermitID})
	require.Equal(t, http.StatusOK, release.Code, release.Body.String())
	after := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/renew",
		map[string]string{"permit_id": permit.PermitID})
	require.Equal(t, http.StatusConflict, after.Code, after.Body.String())

	// 释放出的 slot 可以被再次拿到。
	again := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/acquire", nil)
	require.Equal(t, http.StatusCreated, again.Code, again.Body.String())

	// 查询：容量是部署声明，未声明的名字 404。
	get := doCoordJSON(t, h, http.MethodGet, "/coordination/semaphore/workers", nil)
	require.Equal(t, http.StatusOK, get.Code)
	require.Contains(t, get.Body.String(), `"capacity":2`)
	missing := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/nope/acquire", nil)
	require.Equal(t, http.StatusNotFound, missing.Code, missing.Body.String())
}

func TestCoordinationQueueLifecycle(t *testing.T) {
	h := newCoordinationService(t)

	push := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/push",
		map[string]string{"id": "job-1", "payload": "payload-1"})
	require.Equal(t, http.StatusCreated, push.Code, push.Body.String())

	// 空队列：没有可见元素时 claim 是 404，而不是 200 空对象。
	empty := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/empty-queue/claim",
		map[string]string{"owner": "c1"})
	require.Equal(t, http.StatusNotFound, empty.Code, empty.Body.String())

	claim := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/claim",
		map[string]string{"owner": "consumer-1", "ttl": "30s"})
	require.Equal(t, http.StatusCreated, claim.Code, claim.Body.String())
	var item queueItemResponse
	require.NoError(t, json.Unmarshal(claim.Body.Bytes(), &item))
	require.Equal(t, "job-1", item.ID)
	require.Equal(t, "payload-1", item.Payload)
	require.Equal(t, "consumer-1", item.Owner)
	require.NotZero(t, item.FencingToken)

	// 被领走的元素不再可见。
	second := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/claim",
		map[string]string{"owner": "consumer-2"})
	require.Equal(t, http.StatusNotFound, second.Code, second.Body.String())

	// 别人的 owner 不能 ack。
	wrong := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/ack",
		map[string]string{"id": "job-1", "owner": "consumer-2"})
	require.Equal(t, http.StatusConflict, wrong.Code, wrong.Body.String())

	ack := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/ack",
		map[string]string{"id": "job-1", "owner": "consumer-1"})
	require.Equal(t, http.StatusOK, ack.Code, ack.Body.String())

	// ack 之后同一 id 可以再入队，顺序交付不变。
	repush := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/push",
		map[string]string{"id": "job-1", "payload": "again"})
	require.Equal(t, http.StatusCreated, repush.Code, repush.Body.String())

	peek := doCoordJSON(t, h, http.MethodGet, "/coordination/queue/jobs/peek", nil)
	require.Equal(t, http.StatusOK, peek.Code)
	require.Contains(t, peek.Body.String(), "job-1")
}

func TestCoordinationOnceLifecycle(t *testing.T) {
	h := newCoordinationService(t)

	run := doCoordJSON(t, h, http.MethodPost, "/coordination/once/migrate/run",
		map[string]string{"owner": "agent-1", "ttl": "30s"})
	require.Equal(t, http.StatusCreated, run.Code, run.Body.String())
	var task taskRunResponse
	require.NoError(t, json.Unmarshal(run.Body.Bytes(), &task))
	require.Equal(t, "migrate", task.Task)
	require.Equal(t, "agent-1", task.Owner)

	// 别人来抢：任务正在执行 → 409。
	busy := doCoordJSON(t, h, http.MethodPost, "/coordination/once/migrate/run",
		map[string]string{"owner": "agent-2"})
	require.Equal(t, http.StatusConflict, busy.Code, busy.Body.String())

	// 用 run_id 重新装配并完成。
	complete := doCoordJSON(t, h, http.MethodPost, "/coordination/once/migrate/complete",
		map[string]string{"run_id": task.RunID})
	require.Equal(t, http.StatusOK, complete.Code, complete.Body.String())

	// 已完成：再跑是 404（ErrTaskAlreadyRan），重复 complete 也是 404。
	again := doCoordJSON(t, h, http.MethodPost, "/coordination/once/migrate/run",
		map[string]string{"owner": "agent-1"})
	require.Equal(t, http.StatusNotFound, again.Code, again.Body.String())
	repeat := doCoordJSON(t, h, http.MethodPost, "/coordination/once/migrate/complete",
		map[string]string{"run_id": task.RunID})
	require.Equal(t, http.StatusNotFound, repeat.Code, repeat.Body.String())

	// run_id 不能跨任务冒用：拿 migrate 的凭证去完成别的任务必须 400。
	crossTask := doCoordJSON(t, h, http.MethodPost, "/coordination/once/other/complete",
		map[string]string{"run_id": task.RunID})
	require.Equal(t, http.StatusBadRequest, crossTask.Code, crossTask.Body.String())
}

func TestCoordinationCounterLifecycle(t *testing.T) {
	h := newCoordinationService(t)

	add := doCoordJSON(t, h, http.MethodPost, "/coordination/counter/visits/add", map[string]int64{"delta": 3})
	require.Equal(t, http.StatusCreated, add.Code, add.Body.String())
	require.Contains(t, add.Body.String(), `"value":3`)

	addAgain := doCoordJSON(t, h, http.MethodPost, "/coordination/counter/visits/add", map[string]int64{"delta": -1})
	require.Equal(t, http.StatusCreated, addAgain.Code)
	require.Contains(t, addAgain.Body.String(), `"value":2`)

	get := doCoordJSON(t, h, http.MethodGet, "/coordination/counter/visits", nil)
	require.Equal(t, http.StatusOK, get.Code)
	require.Contains(t, get.Body.String(), `"value":2`)

	// 别的名字互不影响。
	other := doCoordJSON(t, h, http.MethodGet, "/coordination/counter/other", nil)
	require.Equal(t, http.StatusOK, other.Code)
	require.Contains(t, other.Body.String(), `"value":0`)
}

func TestCoordinationRateLimitLifecycle(t *testing.T) {
	h := newCoordinationService(t)

	// 桶容量 5，一次拿 3 个。
	first := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/api/take", map[string]int64{"tokens": 3})
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())

	// 还剩 2：再拿 3 个是 429，且不会扣掉部分令牌。
	over := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/api/take", map[string]int64{"tokens": 3})
	require.Equal(t, http.StatusTooManyRequests, over.Code, over.Body.String())

	take := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/api/take", map[string]int64{"tokens": 2})
	require.Equal(t, http.StatusCreated, take.Code, take.Body.String())

	// 手动补充后又能拿。
	refill := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/api/refill", map[string]int64{"tokens": 5})
	require.Equal(t, http.StatusOK, refill.Code, refill.Body.String())
	again := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/api/take", map[string]int64{"tokens": 1})
	require.Equal(t, http.StatusCreated, again.Code, again.Body.String())

	get := doCoordJSON(t, h, http.MethodGet, "/coordination/ratelimit/api", nil)
	require.Equal(t, http.StatusOK, get.Code)
	require.Contains(t, get.Body.String(), `"rate":5`)

	// 未声明的名字 404：桶参数是部署契约。
	missing := doCoordJSON(t, h, http.MethodPost, "/coordination/ratelimit/nope/take", nil)
	require.Equal(t, http.StatusNotFound, missing.Code, missing.Body.String())
}

func TestCoordinationRejectsBadInput(t *testing.T) {
	h := newCoordinationService(t)

	// 缺 action 且不是 GET：405。
	rec := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers", nil)
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)

	// 未知原语 / 未知 action 都是 404。
	unknown := doCoordJSON(t, h, http.MethodPost, "/coordination/nope/x/acquire", nil)
	require.Equal(t, http.StatusNotFound, unknown.Code)
	unknownAction := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/fly", nil)
	require.Equal(t, http.StatusNotFound, unknownAction.Code)

	// 非法 ttl / 非法凭证都是 400。
	badTTL := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/acquire", map[string]string{"ttl": "soon"})
	require.Equal(t, http.StatusBadRequest, badTTL.Code)
	badPermit := doCoordJSON(t, h, http.MethodPost, "/coordination/semaphore/workers/renew",
		map[string]string{"permit_id": "not-base64"})
	require.Equal(t, http.StatusBadRequest, badPermit.Code)

	// 队列 ack 缺 owner 是 400。
	badAck := doCoordJSON(t, h, http.MethodPost, "/coordination/queue/jobs/ack", map[string]string{"id": "x"})
	require.Equal(t, http.StatusBadRequest, badAck.Code)

	// 没有声明任何原语的服务不暴露 /coordination：404。
	plain, err := NewServiceWithOptions(memory_storage.NewMemoryStorage(), "", *storage_lock.NewStorageLockOptions(), ServerOptions{})
	require.NoError(t, err)
	t.Cleanup(plain.Close)
	rec = doCoordJSON(t, plain.Handler(), http.MethodGet, "/coordination/counter/x", nil)
	require.Equal(t, http.StatusNotFound, rec.Code)
}

func TestCoordinationErrorMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
	}{
		{coordination.ErrNoPermitAvailable, http.StatusConflict},
		{coordination.ErrTaskBusy, http.StatusConflict},
		{errors.Join(coordination.ErrPermitLost, storage_lock.ErrLockNotFound), http.StatusConflict},
		{coordination.ErrTaskAlreadyRan, http.StatusNotFound},
		{coordination.ErrQueueEmpty, http.StatusNotFound},
		{coordination.ErrNoTokens, http.StatusTooManyRequests},
		{coordination.ErrInvalidSemaphoreCapacity, http.StatusBadRequest},
		{coordination.ErrTokenBurstCapacity, http.StatusBadRequest},
		{coordination.ErrAtomicNamespaceEmpty, http.StatusBadRequest},
	}
	for _, c := range cases {
		// errors.Join 用于确认包装后的错误仍能命中第一条匹配（ErrPermitLost 优先于 NotFound）。
		assert.Equal(t, c.status, statusForCoordinationError(c.err), c.err.Error())
	}
	// 未知错误落到 500，不会伪装成业务冲突。
	assert.Equal(t, http.StatusInternalServerError, statusForCoordinationError(errors.New("db on fire")))
}
