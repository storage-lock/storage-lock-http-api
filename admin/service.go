// Package admin 提供锁的管理与读写接口。
//
// 只读接口只报告谁持有、租约还剩多久、谁在等，不提供强制解锁（删除墓碑会回退 fencing token）。
// 读写接口把底层 Storage 的 CAS 租约锁暴露成无状态 HTTP：每次获取/续租/释放都携带 owner，
// 服务端不启动看门狗，客户端必须在租约内续租；获取返回的 fencing token 由业务资源侧原子校验。
package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// Service 把一个 Storage 暴露成锁的读写管理接口。
// Namespace 非空时所有 lock ID 自动加前缀，用于租户/环境隔离。
type Service struct {
	storage   storage.Storage
	options   storage_lock.StorageLockOptions
	namespace string
	// state 承载可选的服务端能力（指标 / 限流 / 管理端点 / 后台清理）。
	// 零值时不启用任何一项，行为与引入它之前完全一致。
	state *serverState
}

// NewService 创建锁服务。options 为空时使用默认租约配置。
// namespace 非空时所有 lock ID 自动加上该前缀，用于租户/环境隔离。
//
// 需要指标/限流/管理端点的部署用 NewServiceWithOptions。
func NewService(s storage.Storage, namespace string, options storage_lock.StorageLockOptions) (*Service, error) {
	return NewServiceWithOptions(s, namespace, options, ServerOptions{})
}

// NewServiceWithOptions 创建带可选服务端能力的锁服务。
func NewServiceWithOptions(s storage.Storage, namespace string, options storage_lock.StorageLockOptions, serverOpts ServerOptions) (*Service, error) {
	if s == nil {
		return nil, storage_lock.ErrStorageNil
	}
	if options.LeaseExpireAfter == 0 {
		options = *storage_lock.NewStorageLockOptions()
	}
	// HTTP 锁服务是无状态请求-响应：服务端不启动看门狗，租约按 TTL 自然过期，
	// 客户端必须在租约内通过 /renew 续租（参考 Redisson 的 lease 模式）。
	options.DisableWatchDog = true

	svc := &Service{storage: s, options: options, namespace: namespace, state: newServerState(serverOpts, s.GetName())}
	if serverOpts.Retention != nil {
		runner, err := storage_lock.NewSweepRunner(storage_lock.SweepRunnerOptions{
			Storage:   s,
			Retention: serverOpts.Retention.Retention,
			Interval:  serverOpts.Retention.Interval,
			Prefix:    namespacePrefix(namespace),
			Observer: func(res storage_lock.SweepResult) {
				svc.state.metrics.ObserveSweep("auto", res.Swept)
			},
		})
		if err != nil {
			svc.Close()
			return nil, err
		}
		svc.state.retention = runner
	}
	return svc, nil
}

func namespacePrefix(namespace string) string {
	if namespace == "" {
		return ""
	}
	return namespace + "/"
}

// Handler 返回完整路由（只读查询 + 读写操作）。
//
//	GET    /locks               列出锁
//	GET    /locks/{id}          查看一把锁
//	GET    /locks/{id}/waiters  查看等待队列
//	POST   /locks/{id}/acquire  获取锁：body {"owner_id","mode","ttl","wait"}
//	POST   /locks/{id}/renew    续租：body {"owner_id","ttl"}
//	POST   /locks/{id}/release  释放锁：body {"owner_id"}
//	DELETE /locks/{id}          释放锁（等价于 release）
//	GET    /health              健康检查
//	GET    /metrics             指标（启用 Metrics 时）
//	POST   /admin/sweep         清理陈旧记录（启用 AdminToken 时）
//	POST   /coordination/{semaphore|queue|once|counter|ratelimit}/{name}/{action}
//	                            协调原语（契约见 README「协调原语」一节）
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/locks", s.handleList)
	mux.HandleFunc("/locks/", s.handleLock)
	if len(s.state.semaphores) > 0 || len(s.state.rateLimits) > 0 {
		mux.HandleFunc(coordinationPrefix, s.handleCoordination)
	}
	mux.HandleFunc("/health", s.adminHealth)
	mux.HandleFunc("/admin/", s.handleAdmin)
	if s.state != nil && s.state.metrics != nil {
		mux.Handle("/metrics", s.state.metrics.Handler())
	}
	if s.state != nil {
		return s.state.wrap(mux)
	}
	return mux
}

// acquireFairly 用 FairLock 阻塞获取：调用方按登记顺序排队，不靠一起 CAS 抢。
func acquireFairly(ctx context.Context, s storage.Storage, options *storage_lock.StorageLockOptions, owner string) error {
	fair, err := storage_lock.NewFairLockWithOptions(s, options)
	if err != nil {
		return err
	}
	return fair.Lock(ctx, owner)
}

// acquireFairlyTry 用 FairLock 只尝试一次：还没轮到自己时返回 ErrNotYourTurn。
func acquireFairlyTry(ctx context.Context, s storage.Storage, options *storage_lock.StorageLockOptions, owner string) error {
	fair, err := storage_lock.NewFairLockWithOptions(s, options)
	if err != nil {
		return err
	}
	return fair.TryLock(ctx, owner)
}

// handleAdmin 把 /admin/{action} 分派到对应的运维处理器。
//
// 未配置 AdminToken 时一律 404：不暴露"这里有个管理端点，只是缺 token"。
func (s *Service) handleAdmin(w http.ResponseWriter, r *http.Request) {
	switch strings.TrimPrefix(r.URL.Path, "/admin/") {
	case "sweep":
		s.adminSweep(w, r)
	default:
		http.NotFound(w, r)
	}
}

// ListenAndServe 在 addr 上提供锁服务接口。
func (s *Service) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, s.Handler())
}

// fullLockID 应用命名空间前缀。
func (s *Service) fullLockID(id string) string {
	if s.namespace == "" {
		return id
	}
	return s.namespace + "/" + id
}

// AcquireRequest 是获取锁的请求体。
type AcquireRequest struct {
	OwnerID string `json:"owner_id,omitempty"`
	// Mode 是 "write"（默认）或 "read"。
	Mode string `json:"mode,omitempty"`
	// TTL 是期望的租约时长（如 "10s"、"5m"）。空时用服务默认。
	TTL string `json:"ttl,omitempty"`
	// Wait 为 true 时阻塞等待直到拿到锁或 ctx 超时（默认 false，立即返回）。
	Wait bool `json:"wait,omitempty"`
	// Fair 为 true 时按锁记录里的排队顺序发放（跨越请求的公平性），
	// 而不是让所有等待者一起 CAS 抢。与 Wait 组合才有意义：
	// 非等待模式下拿不到就返回 409，没有排队可言。
	Fair bool `json:"fair,omitempty"`
}

// AcquireResult 是获取锁成功的响应体。
type AcquireResult struct {
	LockID       string          `json:"lock_id"`
	OwnerID      string          `json:"owner_id"`
	FencingToken storage.Version `json:"fencing_token"`
	LeaseExpire  string          `json:"lease_expire,omitempty"`
}

// ReleaseRequest 是释放/续租的请求体。
type ReleaseRequest struct {
	OwnerID string `json:"owner_id"`
	// TTL 仅在 renew 时使用。
	TTL string `json:"ttl,omitempty"`
}

func (s *Service) handleLock(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/locks/")
	id, action := splitAction(path)
	if id == "" {
		http.NotFound(w, r)
		return
	}
	switch action {
	case "":
		switch r.Method {
		case http.MethodGet:
			s.inspectLock(w, r, id)
		case http.MethodDelete:
			s.release(w, r, id)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	case "waiters":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.waiters(w, r, id)
	case "events":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.events(w, r, id)
	case "acquire":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.acquire(w, r, id)
	case "renew":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.renew(w, r, id)
	case "release":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.release(w, r, id)
	default:
		http.NotFound(w, r)
	}
}

// splitAction 把 "/locks/{id}/{action}" 拆成 id 与 action。
func splitAction(path string) (string, string) {
	if idx := strings.IndexByte(path, '/'); idx >= 0 {
		return path[:idx], path[idx+1:]
	}
	return path, ""
}

func (s *Service) acquire(w http.ResponseWriter, r *http.Request, id string) {
	var req AcquireRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	options := s.options
	if req.TTL != "" {
		ttl, err := time.ParseDuration(req.TTL)
		if err != nil {
			http.Error(w, "invalid ttl: "+err.Error(), http.StatusBadRequest)
			return
		}
		options.LeaseExpireAfter = ttl
	}
	options.LockId = s.fullLockID(id)
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		writeError(w, err)
		return
	}
	owner := req.OwnerID
	if owner == "" {
		owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
	}
	readMode := strings.EqualFold(strings.TrimSpace(req.Mode), "read")
	var acquireErr error
	switch {
	case readMode && req.Wait:
		acquireErr = lock.RLock(r.Context(), owner)
	case readMode:
		acquireErr = lock.TryRLock(r.Context(), owner)
	case req.Wait && req.Fair:
		// 公平锁必须在构造时就打开 Fair（它要维护等待队列），
		// 普通 StorageLock 事后置位不生效。这里用 FairLock 包装同一份配置。
		acquireErr = acquireFairly(r.Context(), s.storage, &options, owner)
	case req.Wait:
		acquireErr = lock.Lock(r.Context(), owner)
	case req.Fair:
		// 非等待 + fair：只试一次且不插队，失败同样是 409。
		acquireErr = acquireFairlyTry(r.Context(), s.storage, &options, owner)
	default:
		acquireErr = lock.TryLock(r.Context(), owner)
	}
	if acquireErr != nil {
		writeError(w, acquireErr)
		return
	}
	token, expire, err := acquiredToken(r.Context(), lock, owner)
	if err != nil {
		releaseAcquired(r.Context(), lock, owner)
		writeError(w, err)
		return
	}
	writeJSON(w, AcquireResult{LockID: id, OwnerID: owner, FencingToken: token, LeaseExpire: expire.String()})
}

// acquiredToken 返回这次获取的 fencing 版本和剩余租约。读锁不能走只认独占持有者的接口。
func acquiredToken(ctx context.Context, lock *storage_lock.StorageLock, owner string) (storage.Version, time.Duration, error) {
	status, err := lock.Inspect(ctx)
	if err != nil {
		return 0, 0, err
	}
	if status.Information.ReadLock {
		if !status.Held || status.Information.ReadDepth(owner) <= 0 {
			return 0, 0, storage_lock.ErrLockNotBelongYou
		}
		return status.Information.Version, status.RemainingLease, nil
	}
	token, err := lock.GetFencingToken(ctx, owner)
	if err != nil {
		return 0, 0, err
	}
	ttl, err := lock.TTL(ctx, owner)
	if err != nil {
		return 0, 0, err
	}
	return token, ttl, nil
}

func releaseAcquired(ctx context.Context, lock *storage_lock.StorageLock, owner string) {
	ctx = context.WithoutCancel(ctx)
	status, err := lock.Inspect(ctx)
	if err == nil && status.Information.ReadLock {
		_ = lock.RUnLock(ctx, owner)
		return
	}
	_ = lock.UnLock(ctx, owner)
}

func (s *Service) renew(w http.ResponseWriter, r *http.Request, id string) {
	var req ReleaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	options := s.options
	if req.TTL != "" {
		ttl, err := time.ParseDuration(req.TTL)
		if err != nil {
			http.Error(w, "invalid ttl: "+err.Error(), http.StatusBadRequest)
			return
		}
		options.LeaseExpireAfter = ttl
	}
	options.LockId = s.fullLockID(id)
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := lock.Renew(r.Context(), req.OwnerID); err != nil {
		writeError(w, err)
		return
	}
	status, err := lock.Inspect(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, AcquireResult{LockID: id, OwnerID: req.OwnerID, LeaseExpire: status.RemainingLease.String()})
}

func (s *Service) release(w http.ResponseWriter, r *http.Request, id string) {
	var req ReleaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	options := s.options
	options.LockId = s.fullLockID(id)
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		writeError(w, err)
		return
	}
	status, inspectErr := lock.Inspect(r.Context())
	var releaseErr error
	if inspectErr == nil && status.Information.ReadLock && status.Information.ReadDepth(req.OwnerID) > 0 {
		releaseErr = lock.RUnLock(r.Context(), req.OwnerID)
	} else {
		releaseErr = lock.UnLock(r.Context(), req.OwnerID)
	}
	if releaseErr != nil {
		writeError(w, releaseErr)
		return
	}
	writeJSON(w, map[string]string{"released": id})
}

func (s *Service) inspectLock(w http.ResponseWriter, r *http.Request, id string) {
	options := s.options
	options.LockId = s.fullLockID(id)
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		writeError(w, err)
		return
	}
	status, err := lock.Inspect(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, viewFromStatus(status))
}

func (s *Service) waiters(w http.ResponseWriter, r *http.Request, id string) {
	server, err := New(s.storage)
	if err != nil {
		writeError(w, err)
		return
	}
	view, err := server.inspect(r.Context(), s.fullLockID(id))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, view.Waiters)
}

func (s *Service) handleList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// 必须带命名空间前缀列出，否则会把其他租户的锁一并返回。
	// 这里不能走 admin.New(...).list：那个只读服务面向单租户部署，
	// 它内部调用 ListLocks(storage, "")，在这里会跨租户泄露。
	prefix := ""
	if s.namespace != "" {
		prefix = s.namespace + "/"
	}
	items, err := storage_lock.ListLocks(r.Context(), s.storage, prefix)
	if err != nil {
		writeError(w, err)
		return
	}
	views := []lockView{}
	for items.Next() {
		if info := items.Value(); info != nil {
			if s.namespace != "" && !strings.HasPrefix(info.LockId, s.namespace+"/") {
				continue
			}
			// 与 Server.view 同口径：用当前时间判断租约是否仍有效。
			held := info.LockCount > 0 && time.Now().Before(info.LeaseExpireTime)
			view := lockView{
				LockID: info.LockId, OwnerID: info.OwnerId, Held: held, ReadLock: info.ReadLock,
				LockCount: info.LockCount, Version: info.Version, WriteIntentOwner: info.WriteIntentOwner,
				Waiters: append([]storage.LockWaiter(nil), info.Waiters...),
			}
			if held {
				view.RemainingLease = info.LeaseExpireTime.Sub(time.Now()).String()
			}
			views = append(views, view)
		}
	}
	writeJSON(w, views)
}
