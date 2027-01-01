// 服务端能力：租户隔离已有（NewService 的 namespace），这里补三件生产必需的事：
//   - 限流：每 IP + 每租户两维度令牌桶。配置错误的客户端或扫描器不能打爆存储。
//   - 指标：Prometheus /metrics（请求计数、延迟直方图、限流命中、鉴权失败）。
//   - 清理：后台清理墓碑，外加 admin 手动触发僵尸清理的运维端点。
//
// 三者都是"可选但推荐"：全部零值时服务行为与之前完全一致，
// 现有单测不受影响；一旦服务挂到公网就必须把限流和管理 token 配上。

package admin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/storage-lock/go-storage-lock-prometheus/ratelimit"
	"github.com/storage-lock/go-storage-lock-prometheus/servermetrics"
)

// ServerOptions 是服务端可选能力的配置。零值 = 全部关闭。
type ServerOptions struct {
	// Metrics 为真时在 /metrics 暴露 Prometheus 指标。
	Metrics bool
	// MetricsNamespace 指标前缀，默认 "storage_lock_http"。
	MetricsNamespace string
	// AdminToken 非空时启用 /admin/* 运维端点，调用方必须在
	// Authorization: Bearer <token> 里带上同一串。
	AdminToken string
	// LockToken 非空时给业务接口上锁：/locks/* 与 /coordination/* 必须带上
	// 同一串，形式为 "Authorization: Bearer <token>" 或 "X-API-Key: <token>"。
	//
	// 空值（默认）= 不鉴权，行为与引入该选项之前完全一致，便于内网/回环部署
	// 平滑升级；一旦服务绑到非回环地址且存储里有关键业务数据，务必配置它。
	// /health 与 /metrics 不参与鉴权：前者是探针，后者供 Prometheus 抓取。
	LockToken string
	// Limiter 非空时对每个请求做限流。按 IP 与租户两维度各自计数。
	Limiter *LimiterConfig
	// Retention 非空时在后台清理已释放的墓碑。
	Retention *RetentionConfig
	// Semaphores 声明本服务提供的固定容量信号量：名字 → 容量。
	//
	// 必须在这里声明，而不是让第一个 acquire 请求顺手定容量：容量是部署契约，
	// 同一 namespace 的所有参与者必须一致。未声明的名字一律 404。
	Semaphores map[string]int
	// RateLimits 声明本服务提供的分布式令牌桶限流器。
	RateLimits map[string]RateLimitConfig
}

// RateLimitConfig 是一个限流桶的部署契约：每秒补充速率与桶容量。
type RateLimitConfig struct {
	// Rate 每秒补充的令牌数，必须为正整数。
	Rate int64
	// Burst 桶容量；零值表示等于 Rate。
	Burst int64
}

// LimiterConfig 是限流参数。零值表示不限。
type LimiterConfig struct {
	PerIPPerMin     float64
	PerTenantPerMin float64
}

// RetentionConfig 是后台清理参数。
type RetentionConfig struct {
	// Retention 墓碑保留期，零值用 storage_lock.DefaultSweepRetention。
	Retention time.Duration
	// Interval 清理间隔，零值用 1 小时。
	Interval time.Duration
}

// 限流与鉴权在 handler 链路里的位置：最外层 metrics → 限流 → 各路由。
// 这样被限流拒绝的请求（429）也会出现在指标里——那正是运维最想看的那部分。
type serverState struct {
	metrics  *servermetrics.Registry
	limiter  *LimiterConfig
	perIP    *ratelimit.Limiter
	perTenan *ratelimit.Limiter

	adminToken string
	lockToken  string
	retention  *storage_lock.SweepRunner
	stopChan   chan struct{}
	semaphores map[string]int
	rateLimits map[string]RateLimitConfig
}

func newServerState(opts ServerOptions, storage string) *serverState {
	st := &serverState{
		adminToken: opts.AdminToken,
		lockToken:  opts.LockToken,
		semaphores: opts.Semaphores,
		rateLimits: opts.RateLimits,
	}
	if opts.Metrics {
		st.metrics = servermetrics.New(opts.MetricsNamespace)
		// 注册顺序 = 匹配顺序，必须从最具体到最宽泛。
		// 协调原语按 primitive 各归一类：路由 label 必须是固定集合（基数受控），
		// 不能把原始路径塞进去。
		st.metrics.Route("/coordination/semaphore/", "/coordination/semaphore").
			Route("/coordination/queue/", "/coordination/queue").
			Route("/coordination/once/", "/coordination/once").
			Route("/coordination/counter/", "/coordination/counter").
			Route("/coordination/ratelimit/", "/coordination/ratelimit").
			Route("/coordination/", "/coordination").
			Route("/locks/", "/locks/{id}").
			Route("/locks", "/locks").
			Route("/admin/sweep", "/admin/sweep").
			Route("/admin/", "/admin").
			Route("/health", "/health").
			Route("/metrics", "/metrics")
	}
	if opts.Limiter != nil {
		st.limiter = opts.Limiter
		st.perIP = ratelimit.NewPerMinute(opts.Limiter.PerIPPerMin, 10*time.Minute)
		st.perTenan = ratelimit.NewPerMinute(opts.Limiter.PerTenantPerMin, 30*time.Minute)
		st.stopChan = make(chan struct{})
		go st.perIP.RunSweeper(st.stopChan, 5*time.Minute)
		go st.perTenan.RunSweeper(st.stopChan, 5*time.Minute)
	}
	return st
}

// stopRateLimitSweepers 让后台限流器回收 goroutine。
func (s *serverState) stopRateLimitSweepers() {
	if s.stopChan != nil {
		close(s.stopChan)
		s.stopChan = nil
	}
}

// wrap 把鉴权、指标与限流中间件包到路由外层。
//
// 鉴权放在最外层：被拒的请求不应该先消耗限流配额，否则攻击者用无限多的
// 无效凭证就能把正当客户端的配额挤掉。
func (s *serverState) wrap(next http.Handler) http.Handler {
	h := next
	if s.limiter != nil {
		h = s.rateLimitMiddleware(h)
	}
	if s.metrics != nil {
		h = s.metrics.Middleware(h)
	}
	if s.lockToken != "" {
		h = s.lockAuthMiddleware(h)
	}
	return h
}

// lockAuthMiddleware 给业务接口加可选鉴权。
//
// 只保护 /locks[*] 与 /coordination/*：
//   - /health 是存活探针，K8s/负载均衡器不带凭证；
//   - /metrics 供 Prometheus 抓取，已经由网络边界保护；
//   - /admin/* 有自己的 AdminToken 语义（未配置时 404 隐藏端点）。
func (s *serverState) lockAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !protectedPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		if credentialOK(r, s.lockToken) {
			next.ServeHTTP(w, r)
			return
		}
		s.metrics.IncAuthFailure()
		w.Header().Set("WWW-Authenticate", `Bearer realm="storage-lock"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
}

// protectedPath 判断该路径是否属于需要 LockToken 的业务接口。
func protectedPath(path string) bool {
	if path == "/locks" || strings.HasPrefix(path, "/locks/") {
		return true
	}
	return strings.HasPrefix(path, coordinationPrefix)
}

// credentialOK 接受两种携带方式，值必须是 lockToken 本身：
// "Authorization: Bearer <token>" 用于标准 HTTP 客户端，
// "X-API-Key: <token>" 用于不方便改 Authorization 头的网关/脚本。
// 比较走定时安全路径，避免前缀时序侧信道。
func credentialOK(r *http.Request, want string) bool {
	candidates := make([]string, 0, 2)
	if h := r.Header.Get("Authorization"); h != "" {
		const prefix = "Bearer "
		if !strings.HasPrefix(h, prefix) {
			return false
		}
		candidates = append(candidates, strings.TrimPrefix(h, prefix))
	}
	if k := r.Header.Get("X-API-Key"); k != "" {
		candidates = append(candidates, k)
	}
	if len(candidates) == 0 {
		return false
	}
	wantBytes := []byte(want)
	ok := false
	// 不提前 return：常数时间比较全部候选，避免"第几个候选"本身成为侧信道。
	for _, c := range candidates {
		if subtle.ConstantTimeCompare([]byte(c), wantBytes) == 1 {
			ok = true
		}
	}
	return ok
}

// rateLimitMiddleware 先按 IP，再按租户限流。
//
// 租户键取请求里显式声明的租户头（X-Storage-Lock-Tenant），不取 namespace：
// namespace 是进程固定的，用它当 tenant 键等于没有租户维度。
func (s *serverState) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 监控与探针不计入限流：Prometheus 抓取 /metrics 的频率固定且高于业务，
		// 让它和业务共用配额会把"抓指标"变成"触发限流"，指标也跟着断流。
		if r.URL.Path == "/metrics" || r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		ip := clientIP(r)
		if ok, retry := s.perIP.Allow(ip); !ok {
			s.metrics.IncRateLimited("ip")
			writeRateLimited(w, retry)
			return
		}
		if tenant := r.Header.Get("X-Storage-Lock-Tenant"); tenant != "" {
			if ok, retry := s.perTenan.Allow(tenant); !ok {
				s.metrics.IncRateLimited("tenant")
				writeRateLimited(w, retry)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// clientIP 取真实客户端地址。优先 X-Forwarded-For 的第一跳。
//
// 注意：X-Forwarded-For 可被伪造，因此限流只是'防误用/防扫'而非安全边界；
// 真正的权限来自 admin token 与锁的 owner 校验。
func clientIP(r *http.Request) string {
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		if idx := strings.IndexByte(fwd, ','); idx >= 0 {
			return strings.TrimSpace(fwd[:idx])
		}
		return strings.TrimSpace(fwd)
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

func writeRateLimited(w http.ResponseWriter, retry time.Duration) {
	if retry > 0 {
		w.Header().Set("Retry-After", itoaSeconds(retry))
	}
	http.Error(w, "rate limited", http.StatusTooManyRequests)
}

func itoaSeconds(d time.Duration) string {
	secs := int(d.Seconds())
	if d > time.Duration(secs)*time.Second {
		secs++
	}
	if secs < 1 {
		secs = 1
	}
	return strconv.Itoa(secs)
}

// adminAuth 校验 Bearer token。没配置 token 时管理端点直接 404：
// 不暴露"这里有个管理端点但你需要 token"这一信息。
func (s *serverState) adminAuth(w http.ResponseWriter, r *http.Request) bool {
	if s.adminToken == "" {
		http.NotFound(w, r)
		return false
	}
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(h, prefix) {
		s.metrics.IncAuthFailure()
		w.Header().Set("WWW-Authenticate", `Bearer realm="storage-lock"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	got := []byte(strings.TrimPrefix(h, prefix))
	want := []byte(s.adminToken)
	// 定时安全比较，避免按字节提前返回造成的 token 前缀时序侧信道。
	if subtle.ConstantTimeCompare(got, want) != 1 {
		s.metrics.IncAuthFailure()
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}

// adminSweep 处理 POST /admin/sweep。
//
// query 参数：
//   - stale=1h   额外清理租约过期超过 1h 的僵尸；缺省只清理墓碑。
//   - dry_run=1  只统计不删除。
//
// 返回 JSON：swept / eligible / skipped_held / failed / truncated / stale / dry_run。
func (s *Service) adminSweep(w http.ResponseWriter, r *http.Request) {
	if s.state == nil || !s.state.adminAuth(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	dryRun := q.Get("dry_run") == "1" || strings.EqualFold(q.Get("dry_run"), "true")
	opts := storage_lock.SweepOptions{
		DryRun: dryRun,
		Prefix: s.sweepPrefix(),
	}
	// 租户隔离：只清理本 namespace 下的记录。多租户共用一个存储时，
	// 让 A 租户的运维动作删掉 B 租户的记录是不可接受的。
	var (
		res storage_lock.SweepResult
		err error
	)
	if staleRaw := q.Get("stale"); staleRaw != "" {
		window, perr := time.ParseDuration(staleRaw)
		if perr != nil || window <= 0 {
			http.Error(w, "invalid stale window: "+staleRaw, http.StatusBadRequest)
			return
		}
		res, err = storage_lock.SweepStale(r.Context(), s.storage, opts, window)
	} else {
		res, err = storage_lock.Sweep(r.Context(), s.storage, opts)
	}
	if err != nil {
		s.state.metrics.ObserveSweepError("manual")
		writeError(w, err)
		return
	}
	s.state.metrics.ObserveSweep("manual", res.Swept)
	writeJSON(w, map[string]any{
		"swept":        res.Swept,
		"eligible":     res.Eligible,
		"skipped_held": res.SkippedHeld,
		"failed":       res.Failed,
		"truncated":    res.Truncated,
		"stale":        res.Stale,
		"dry_run":      dryRun,
		"duration":     res.Duration.String(),
	})
}

// sweepPrefix 是本实例清理时的命名空间边界。
// 与 fullLockID 对齐：加锁时所有 id 都是 "namespace/id"，清理也必须只看这个前缀。
func (s *Service) sweepPrefix() string {
	if s.namespace == "" {
		return ""
	}
	return s.namespace + "/"
}

// adminHealth 是无需鉴权的健康检查，供负载均衡器与容器探针使用。
//
// 两层判定：
//   - "服务活着"（进程与路由在）：始终 200，status=ok；
//   - "存储可用"（能不能真的读写锁记录）：存储实现了 storage.HealthCheckable 时调用
//     Health；不健康返回 503 且带上错误原因，探针据此把实例摘掉，而不是把流量继续
//     导给一个后端已经挂掉的实例。
//
// 未实现 HealthCheckable 的存储保持原行为：health_storage=unsupported、HTTP 200
// —— 探针只判服务活着，不误摘实例。
// 之所以不在没实现接口时用 GetTime 兜底探测：那会给每个探针请求增加一次存储往返，
// 而探针频率通常远高于业务请求。
//
// 已实现 HealthCheckable 的内置后端（v0.4.0 起，见各仓 CHANGELOG）：
// memory / filesystem / sqlite3 / sql-based（mysql、postgresql 等 SQL 方言共用基类）/
// redis / etcd。其余后端仍是 unsupported。
func (s *Service) adminHealth(w http.ResponseWriter, r *http.Request) {
	type healthResponse struct {
		Status  string `json:"status"`
		Storage string `json:"health_storage"`
		Error   string `json:"error,omitempty"`
	}
	resp := healthResponse{Status: "ok", Storage: "unsupported"}
	if hc, ok := s.storage.(storage.HealthCheckable); ok {
		if err := hc.Health(r.Context()); err != nil {
			resp.Status = "unhealthy"
			resp.Storage = "error"
			resp.Error = err.Error()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		resp.Storage = "ok"
	}
	writeJSON(w, resp)
}

var errMetricsDisabled = errors.New("metrics are disabled on this service")

// MetricsHandler 返回 /metrics 的 handler；未启用指标时返回 404 的 handler。
// 供 main/部署脚本按需挂到独立的监听端口。
func (s *Service) MetricsHandler() http.Handler {
	if s.state == nil || s.state.metrics == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, errMetricsDisabled.Error(), http.StatusNotFound)
		})
	}
	return s.state.metrics.Handler()
}

// StartRetention 启动后台清理循环（若配置了）。返回的 stop 函数在 Service 关闭时调用。
func (s *Service) StartRetention(ctx context.Context) error {
	if s.state == nil || s.state.retention == nil {
		return nil
	}
	s.state.retention.Start(ctx)
	return nil
}

// Close 停止后台任务（限流器回收与清理循环）。幂等。
func (s *Service) Close() {
	if s.state == nil {
		return
	}
	s.state.stopRateLimitSweepers()
	if s.state.retention != nil {
		s.state.retention.Stop()
	}
}
