// 协调原语（信号量 / 队列 / 单次任务 / 计数器 / 限流）的 HTTP 端点。
//
// 为什么放在这里而不是各仓自己起服务：这五类原语都是"同一份 Storage 上的状态机"，
// 与 /locks 共用租约、命名空间、限流与指标。分仓部署会让一个客户端为拿锁连一个端点、
// 为拿许可连另一个端点，跨原语的一致性也就无从保证。
//
// 命名空间（namespace）与 /locks 的 namespace 一致：所有原语记录都落在 <namespace>/ 前缀下，
// 与锁记录共享同一个租户边界。
//
// 无状态约定：每个方法都在一次请求内完成，服务端不持任何句柄。信号量许可与队列元素
// 都有租约，调用方必须在返回的租约内续租（renew），到期没续租就视为崩溃，
// 由其他参与者按 D2 接管。

package admin

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	coordination "github.com/storage-lock/go-storage-lock-coordination"
)

// coordinationPrefix 是协调原语路由的固定前缀。
const coordinationPrefix = "/coordination/"

// coordinationCredentialSep 分隔凭证里"对象名"与"owner"两段，用不会出现在名字里的 NUL。
const coordinationCredentialSep = "\x00"

// coordinatedOptions 返回原语用的锁配置：沿用服务的租约、关掉看门狗（无状态 HTTP）。
func (s *Service) coordinatedOptions(ttl time.Duration) storage_lock.StorageLockOptions {
	options := s.options
	options.DisableWatchDog = true
	if ttl > 0 {
		options.LeaseExpireAfter = ttl
	}
	return options
}

// namespaced 给原语名字加上租户前缀，保证与 /locks 的隔离边界一致。
func (s *Service) namespaced(name string) string {
	if s.namespace == "" {
		return name
	}
	return s.namespace + "/" + name
}

// encodeCredential 把 (对象名, owner) 编成不透明凭证；decodeCredential 反向解回。
//
// 为什么凭证里带 owner：无状态服务不保存句柄，调用方在后续请求里必须能重新装配
// 同一个持有权。凭证因此等价于"许可能力"，泄露即泄露持有权——与 HTTP 持有锁用的
// owner_id 是同一个安全模型。
func encodeCredential(name, owner string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(name + coordinationCredentialSep + owner))
}

func decodeCredential(id string) (name, owner string, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil {
		return "", "", newCoordinationError(http.StatusBadRequest, "invalid credential")
	}
	parts := strings.SplitN(string(raw), coordinationCredentialSep, 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", newCoordinationError(http.StatusBadRequest, "invalid credential")
	}
	return parts[0], parts[1], nil
}

// handleCoordination 把 /coordination/{primitive}/{name}/{action} 分派到具体处理器。
//
//	POST /coordination/semaphore/{name}/acquire   body {"ttl"}     → 201 permit | 409 满载
//	POST /coordination/semaphore/{name}/renew     body {"permit_id","ttl"}
//	POST /coordination/semaphore/{name}/release   body {"permit_id"}
//	GET  /coordination/semaphore/{name}                            → 容量与已声明否
//	POST /coordination/queue/{name}/push          body {"id","payload"}
//	POST /coordination/queue/{name}/claim         body {"owner","ttl"} → 201 元素 | 404 空队
//	POST /coordination/queue/{name}/ack           body {"id","owner"}
//	POST /coordination/queue/{name}/cancel        body {"id","owner"}
//	GET  /coordination/queue/{name}/peek
//	POST /coordination/once/{task}/run            body {"owner","ttl"} → 201 run_id
//	POST /coordination/once/{task}/complete       body {"run_id"}
//	POST /coordination/once/{task}/abandon        body {"run_id"}
//	GET  /coordination/counter/{name}
//	POST /coordination/counter/{name}/add         body {"delta"}
//	POST /coordination/ratelimit/{name}/take      body {"tokens"}    → 201 | 429 额度不足
//	POST /coordination/ratelimit/{name}/refill    body {"tokens"}
//	GET  /coordination/ratelimit/{name}
//
// 路径顺序是 primitive → name → action；name 是单个路径段，不能含斜杠。
func (s *Service) handleCoordination(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, coordinationPrefix)
	parts := strings.SplitN(path, "/", 3)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		writeCoordinationError(w, newCoordinationError(http.StatusNotFound,
			"expected /coordination/{semaphore|queue|once|counter|ratelimit}/{name}/{action}"))
		return
	}
	primitive, name := parts[0], parts[1]
	action := ""
	if len(parts) == 3 {
		action = parts[2]
	}

	var err error
	switch primitive {
	case "semaphore":
		err = s.handleSemaphore(w, r, name, action)
	case "queue":
		err = s.handleQueue(w, r, name, action)
	case "once":
		err = s.handleOnce(w, r, name, action)
	case "counter":
		err = s.handleCounter(w, r, name, action)
	case "ratelimit":
		err = s.handleRateLimit(w, r, name, action)
	default:
		err = newCoordinationError(http.StatusNotFound, "unknown coordination primitive: "+primitive)
	}
	if err != nil {
		writeCoordinationError(w, err)
	}
}

// coordinationHTTPError 是原语错误到 HTTP 状态码的显式映射。
// 409/404/429 的划分依据是调用方该做什么：
// 资源被占着 → 409 稍后重试；没有这样的东西/队列空 → 404；额度不够 → 429。
type coordinationHTTPError struct {
	status int
	msg    string
}

func (e *coordinationHTTPError) Error() string { return e.msg }

func newCoordinationError(status int, msg string) error {
	return &coordinationHTTPError{status: status, msg: msg}
}

func writeCoordinationError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	var ce *coordinationHTTPError
	if errors.As(err, &ce) {
		writeErrorText(w, ce.status, ce.msg)
		return
	}
	writeErrorText(w, statusForCoordinationError(err), err.Error())
}

// statusForCoordinationError 把原语与核心锁的错误统一映射到 HTTP 状态码。
func statusForCoordinationError(err error) int {
	switch {
	case coordination.IsNoTokens(err):
		// 必须排在边界判断之前：限流的"额度不够"不是"资源被占"。
		return http.StatusTooManyRequests
	case errors.Is(err, storage_lock.ErrLockBusy),
		errors.Is(err, storage_lock.ErrNotYourTurn),
		errors.Is(err, storage_lock.ErrLockNotBelongYou),
		errors.Is(err, coordination.ErrTaskBusy),
		errors.Is(err, coordination.ErrNoPermitAvailable),
		errors.Is(err, coordination.ErrPermitLost),
		errors.Is(err, coordination.ErrPermitReleased),
		errors.Is(err, coordination.ErrPermitUncertain):
		return http.StatusConflict
	case errors.Is(err, coordination.ErrTaskAlreadyRan),
		errors.Is(err, storage_lock.ErrLockNotFound),
		errors.Is(err, coordination.ErrQueueEmpty):
		return http.StatusNotFound
	case errors.Is(err, storage_lock.ErrLockIdEmpty),
		errors.Is(err, storage_lock.ErrOwnerIdEmpty),
		errors.Is(err, coordination.ErrInvalidDelay),
		errors.Is(err, coordination.ErrInvalidSemaphoreCapacity),
		errors.Is(err, coordination.ErrInvalidSemaphoreNamespace),
		errors.Is(err, coordination.ErrInvalidRateLimit),
		errors.Is(err, coordination.ErrInvalidRateNamespace),
		errors.Is(err, coordination.ErrTokenBurstCapacity),
		errors.Is(err, coordination.ErrAtomicNamespaceEmpty):
		return http.StatusBadRequest
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// writeJSONStatus 先落状态码再编码 body：writeJSON 的默认 200 不适用于 201/201。
func writeJSONStatus(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeErrorText(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(msg + "\n"))
}

// decodeCoordinationBody 解析 JSON 请求体；空 body 视为全零值。
func decodeCoordinationBody(w http.ResponseWriter, r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			// 空 body 视为全零值：GET 之后的 POST 也可以不带内容。
			return nil
		}
		var syntaxErr *json.SyntaxError
		if errors.As(err, &syntaxErr) {
			return newCoordinationError(http.StatusBadRequest, "invalid json: "+syntaxErr.Error())
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return newCoordinationError(http.StatusRequestEntityTooLarge, "body too large")
		}
		return newCoordinationError(http.StatusBadRequest, "invalid body: "+err.Error())
	}
	return nil
}

func requireCoordinationPost(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		return newCoordinationError(http.StatusMethodNotAllowed, "use POST")
	}
	return nil
}

func requireCoordinationGet(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		return newCoordinationError(http.StatusMethodNotAllowed, "use GET")
	}
	return nil
}

func parseOptionalTTL(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, newCoordinationError(http.StatusBadRequest, "invalid ttl: "+err.Error())
	}
	if d <= 0 {
		return 0, newCoordinationError(http.StatusBadRequest, "ttl must be positive")
	}
	return d, nil
}

// ---- 信号量 ----

type semaphoreRequest struct {
	TTL      string `json:"ttl,omitempty"`
	PermitID string `json:"permit_id,omitempty"`
}

type permitResponse struct {
	PermitID     string          `json:"permit_id"`
	SlotID       string          `json:"slot_id"`
	FencingToken storage.Version `json:"fencing_token"`
	TTL          string          `json:"ttl,omitempty"`
}

// semaphoreFor 按名字取出已声明的容量，构造一个信号量。
// 未声明时返回 404：容量是部署契约（同一 namespace 的所有参与者必须一致），
// 不能由第一个到达的请求"顺手"定下来——那样两个客户端会各用各的容量。
func (s *Service) semaphoreCapacity(name string) (int, bool) {
	if s.state == nil {
		return 0, false
	}
	capacity, ok := s.state.semaphores[name]
	return capacity, ok
}

func (s *Service) rateLimitConfig(name string) (RateLimitConfig, bool) {
	if s.state == nil {
		return RateLimitConfig{}, false
	}
	cfg, ok := s.state.rateLimits[name]
	return cfg, ok
}

func (s *Service) semaphoreFor(name string, ttl time.Duration) (*coordination.Semaphore, error) {
	capacity, ok := s.semaphoreCapacity(name)
	if !ok {
		return nil, newCoordinationError(http.StatusNotFound,
			"semaphore not declared; add it to ServerOptions.Semaphores")
	}
	return coordination.NewSemaphore(s.storage, s.namespaced(name), capacity, coordination.SemaphoreOptions{
		LockOptions: s.coordinatedOptions(ttl),
	})
}

func (s *Service) handleSemaphore(w http.ResponseWriter, r *http.Request, name, action string) error {
	switch action {
	case "acquire":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req semaphoreRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		ttl, err := parseOptionalTTL(req.TTL)
		if err != nil {
			return err
		}
		sem, err := s.semaphoreFor(name, ttl)
		if err != nil {
			return err
		}
		permit, err := sem.TryAcquire(r.Context())
		if err != nil {
			return err
		}
		// 许可只在本次请求内存在：交给调用方 (slot, owner) 凭证，
		// 后续 renew/release 靠它重新装配。不启动 supervisor——续租是调用方的义务。
		writeJSONStatus(w, http.StatusCreated, permitResponse{
			PermitID:     encodeCredential(permit.SlotID(), permit.OwnerID()),
			SlotID:       permit.SlotID(),
			FencingToken: permit.FencingToken(),
			TTL:          s.options.LeaseExpireAfter.String(),
		})
		return nil
	case "renew", "release":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req semaphoreRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		slotID, ownerID, err := decodeCredential(req.PermitID)
		if err != nil {
			return err
		}
		ttl, err := parseOptionalTTL(req.TTL)
		if err != nil {
			return err
		}
		sem, err := s.semaphoreFor(name, ttl)
		if err != nil {
			return err
		}
		permit, err := sem.AdoptPermit(r.Context(), slotID, ownerID)
		if err != nil {
			return err
		}
		if action == "renew" {
			if err := permit.Renew(r.Context()); err != nil {
				return err
			}
			remaining, err := permit.TTL(r.Context())
			if err != nil {
				return err
			}
			writeJSONStatus(w, http.StatusOK, map[string]string{"renewed": slotID, "ttl": remaining.String()})
			return nil
		}
		if err := permit.Release(r.Context()); err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]string{"released": slotID})
		return nil
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		capacity, ok := s.semaphoreCapacity(name)
		writeJSONStatus(w, http.StatusOK, map[string]any{"name": name, "capacity": capacity, "declared": ok})
		return nil
	default:
		return newCoordinationError(http.StatusNotFound, "unknown semaphore action: "+action)
	}
}

// ---- 队列 ----

type queueRequest struct {
	ID      string `json:"id,omitempty"`
	Payload string `json:"payload,omitempty"`
	Owner   string `json:"owner,omitempty"`
	TTL     string `json:"ttl,omitempty"`
}

type queueItemResponse struct {
	Queue        string          `json:"queue"`
	ID           string          `json:"id"`
	Payload      string          `json:"payload"`
	Owner        string          `json:"owner"`
	FencingToken storage.Version `json:"fencing_token"`
}

func (s *Service) queueFor(name string, ttl time.Duration) (*coordination.Queue, error) {
	return coordination.NewQueue(s.storage, s.namespaced(name), s.coordinatedOptions(ttl))
}

func (s *Service) handleQueue(w http.ResponseWriter, r *http.Request, name, action string) error {
	switch action {
	case "push":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req queueRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		if req.ID == "" {
			return newCoordinationError(http.StatusBadRequest, "id is required")
		}
		queue, err := s.queueFor(name, 0)
		if err != nil {
			return err
		}
		if err := queue.Push(r.Context(), req.ID, req.Payload); err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusCreated, map[string]string{"pushed": req.ID})
		return nil
	case "claim":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req queueRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		ttl, err := parseOptionalTTL(req.TTL)
		if err != nil {
			return err
		}
		owner := req.Owner
		if owner == "" {
			owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
		}
		queue, err := s.queueFor(name, ttl)
		if err != nil {
			return err
		}
		item, err := queue.Claim(r.Context(), owner)
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusCreated, queueItemResponse{
			Queue: name, ID: item.ID, Payload: item.Payload, Owner: item.Owner, FencingToken: item.Token,
		})
		return nil
	case "ack", "cancel":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req queueRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		if req.ID == "" || req.Owner == "" {
			return newCoordinationError(http.StatusBadRequest, "id and owner are required")
		}
		queue, err := s.queueFor(name, 0)
		if err != nil {
			return err
		}
		if action == "ack" {
			err = queue.AckByOwner(r.Context(), req.ID, req.Owner)
		} else {
			err = queue.CancelByOwner(r.Context(), req.ID, req.Owner)
		}
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]string{"item_id": req.ID, "state": action})
		return nil
	case "peek":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		queue, err := s.queueFor(name, 0)
		if err != nil {
			return err
		}
		pending, err := queue.Peek(r.Context())
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, pending)
		return nil
	default:
		return newCoordinationError(http.StatusNotFound, "unknown queue action: "+action)
	}
}

// ---- 单次任务 ----

type onceRequest struct {
	Owner string `json:"owner,omitempty"`
	RunID string `json:"run_id,omitempty"`
	TTL   string `json:"ttl,omitempty"`
}

type taskRunResponse struct {
	Task         string          `json:"task"`
	RunID        string          `json:"run_id"`
	Owner        string          `json:"owner"`
	FencingToken storage.Version `json:"fencing_token"`
}

func (s *Service) onceFor(taskID string, ttl time.Duration) (*coordination.OnceTask, error) {
	return coordination.NewOnceTask(s.storage, s.namespaced(taskID), s.coordinatedOptions(ttl))
}

func (s *Service) handleOnce(w http.ResponseWriter, r *http.Request, taskID, action string) error {
	switch action {
	case "run":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req onceRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		ttl, err := parseOptionalTTL(req.TTL)
		if err != nil {
			return err
		}
		owner := req.Owner
		if owner == "" {
			owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
		}
		once, err := s.onceFor(taskID, ttl)
		if err != nil {
			return err
		}
		run, err := once.TryRun(r.Context(), owner)
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusCreated, taskRunResponse{
			Task: taskID, RunID: encodeCredential(s.namespaced(taskID), owner),
			Owner: owner, FencingToken: run.Token(),
		})
		return nil
	case "complete", "abandon":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req onceRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		scoped, owner, err := decodeCredential(req.RunID)
		if err != nil {
			return err
		}
		// 凭证里打包了 task 的完整锁名：跨任务冒用一律拒绝，
		// 否则拿到 A 任务的 run_id 就能去完成 B 任务。
		if scoped != s.namespaced(taskID) {
			return newCoordinationError(http.StatusBadRequest, "run_id does not belong to this task")
		}
		once, err := s.onceFor(taskID, 0)
		if err != nil {
			return err
		}
		run, err := once.AdoptRun(r.Context(), owner)
		if err != nil {
			return err
		}
		if action == "complete" {
			err = run.Complete(r.Context())
		} else {
			err = run.Abandon(r.Context())
		}
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]string{"task": taskID, "state": action})
		return nil
	default:
		return newCoordinationError(http.StatusNotFound, "unknown once action: "+action)
	}
}

// ---- 计数器 ----

type counterRequest struct {
	Delta int64 `json:"delta,omitempty"`
}

func (s *Service) handleCounter(w http.ResponseWriter, r *http.Request, name, action string) error {
	counter, err := coordination.NewAtomicLong(s.storage, s.namespaced(name))
	if err != nil {
		return err
	}
	switch action {
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		v, err := counter.Get(r.Context())
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"name": name, "value": v})
		return nil
	case "add":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req counterRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		v, err := counter.AddAndGet(r.Context(), req.Delta)
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusCreated, map[string]any{"name": name, "value": v})
		return nil
	default:
		return newCoordinationError(http.StatusNotFound, "unknown counter action: "+action)
	}
}

// ---- 限流 ----

type rateLimitRequest struct {
	Tokens int64 `json:"tokens,omitempty"`
}

func (s *Service) handleRateLimit(w http.ResponseWriter, r *http.Request, name, action string) error {
	cfg, ok := s.rateLimitConfig(name)
	if !ok {
		return newCoordinationError(http.StatusNotFound,
			"rate limiter not declared; add it to ServerOptions.RateLimits")
	}
	limiter, err := coordination.NewRateLimiter(s.storage, s.namespaced(name), coordination.RateLimiterOptions{
		TokensPerSecond: cfg.Rate, BurstCapacity: cfg.Burst,
	})
	if err != nil {
		return err
	}
	switch action {
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		tokens, err := limiter.Tokens(r.Context())
		if err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"name": name, "tokens": tokens, "rate": cfg.Rate, "burst": cfg.Burst})
		return nil
	case "take":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req rateLimitRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		n := req.Tokens
		if n <= 0 {
			n = 1
		}
		ok, err := limiter.TryAcquire(r.Context(), n)
		if err != nil {
			return err
		}
		if !ok {
			return newCoordinationError(http.StatusTooManyRequests, "not enough tokens")
		}
		writeJSONStatus(w, http.StatusCreated, map[string]any{"name": name, "taken": n})
		return nil
	case "refill":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req rateLimitRequest
		if err := decodeCoordinationBody(w, r, &req); err != nil {
			return err
		}
		if req.Tokens <= 0 {
			return newCoordinationError(http.StatusBadRequest, "tokens must be > 0")
		}
		if err := limiter.Refill(r.Context(), req.Tokens); err != nil {
			return err
		}
		writeJSONStatus(w, http.StatusOK, map[string]any{"name": name, "refilled": req.Tokens})
		return nil
	default:
		return newCoordinationError(http.StatusNotFound, "unknown ratelimit action: "+action)
	}
}
