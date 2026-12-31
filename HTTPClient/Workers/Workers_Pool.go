// Package workers implementa un pool concurrente de httpclient.Session
// con backpressure real para miles de goroutines.
//
// Problema resuelto: con N workers llamando Do() simultÃ¡neamente, sin
// lÃ­mite de concurrencia se saturan sockets/FDs del OS y el scheduler
// de Go. El semÃ¡foro (sem) actÃºa como cola de espera eficiente:
// las goroutines excedentes bloquean en un channel sin costo de CPU.
//
// Cada Do/Run adquiere una Session sana del LifecycleManager, la usa
// y la devuelve (o la retira si estÃ¡ insana). Las sesiones conservan
// su transporte keep-alive, cookie jar eTLD+1, proxy y stickyID.
package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	httpclient "github.com/LeanCoder0718/Meteoryn/HTTPClient"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// Job es una unidad de trabajo ejecutada con una Session del pool.
// Puede encadenar varias s.Do() dentro del mismo contexto de sesiÃ³n
// (cookies, keep-alive y stickyID se conservan durante todo el Job).
type Job func(ctx context.Context, s *httpclient.Session) (*httpclient.Result, error)

// PoolOptions configura el escalado del pool.
type PoolOptions struct {
	// MaxInFlight limita cuÃ¡ntos Do()/Run() concurrentes se permiten.
	// 0 = PoolSize*4 (o 100 si PoolSize<=0).
	MaxInFlight int
}

// Pool administra la concurrencia global y el ciclo de vida de sesiones.
type Pool struct {
	cfg         *parametros.Config
	lifecycle   *httpclient.LifecycleManager
	sessionOpts []httpclient.SessionOption

	// sem es el techo duro de concurrencia (cap = maxInFlight).
	// limit es el techo dinÃ¡mico del auto-throttle (<= maxInFlight);
	// inFlight cuenta los requests ejecutÃ¡ndose ahora mismo.
	sem       chan struct{}
	maxFlight int
	limit     atomic.Int64
	inFlight  atomic.Int64
	wakeMu    sync.Mutex
	waiters   []chan struct{}

	closeMu      sync.RWMutex
	inFlightWg   sync.WaitGroup
	closed       atomic.Bool
	stopThrottle chan struct{}
	throttleWg   sync.WaitGroup
	cb           *httpclient.HostCircuitBreaker
	latency      *httpclient.LatencyTracker

	totalRequests   atomic.Uint64
	succRequests    atomic.Uint64
	failRequests    atomic.Uint64
	rateLimited     atomic.Uint64
	retries         atomic.Uint64
	timeouts        atomic.Uint64
	connErrors      atomic.Uint64
	pendingRequests atomic.Int64
	executingReqs   atomic.Int64
	activeSessions  atomic.Int64
	bytesSent       atomic.Uint64
	bytesReceived   atomic.Uint64
	// infraErrors cuenta SOLO fallos de transporte/lectura a nivel
	// Session (no respuestas HTTP ni errores de lÃ³gica del job).
	// Es la seÃ±al del auto-throttle: si la infra sufre, bajar
	// concurrencia; errores de app no deben estrangular el pool.
	infraErrors atomic.Uint64

	lastRPSCheck          time.Time
	startedAt             time.Time
	lastReqSnapshot       uint64
	lastBytesSentSnapshot uint64
	lastBytesRecvSnapshot uint64
	calculatedRPS         float64
	calculatedSentMBps    float64
	calculatedRecvMBps    float64
	rpsMu                 sync.Mutex
}

// New crea un pool listo para producciÃ³n. cfg nil = parametros.Default().
// sessionOpts se propagan a cada Session creada por el lifecycle
// (proxies, proxy source, identity, connection mode, etc.).
func New(cfg *parametros.Config, opts PoolOptions, sessionOpts ...httpclient.SessionOption) (*Pool, error) {
	if cfg == nil {
		cfg = parametros.Default()
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("workers: config invÃ¡lida: %w", err)
	}

	cfgCopy := cfg.Clone()

	maxInFlight := opts.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = cfgCopy.Worker.MaxInFlight
	}
	if maxInFlight <= 0 {
		maxInFlight = cfgCopy.Worker.PoolSize * 4
		if maxInFlight <= 0 {
			maxInFlight = 100
		}
	}

	// Rate limiters/breaker/tracker compartidos: una instancia por
	// pool para que los lÃ­mites y mÃ©tricas sean globales (no por
	// sesiÃ³n). Se anteponen a sessionOpts para que un
	// WithRateLimiter/WithCircuitBreaker/... explÃ­cito del caller
	// pueda sobreescribirlos.
	poolOpts := sessionOpts
	pre := make([]httpclient.SessionOption, 0, 4)
	var cb *httpclient.HostCircuitBreaker
	latency := httpclient.NewLatencyTracker(0)
	if cfgCopy.Worker.CircuitBreakerFailures > 0 {
		cb = httpclient.NewHostCircuitBreaker(
			cfgCopy.Worker.CircuitBreakerFailures,
			cfgCopy.Worker.CircuitBreakerCooldown)
		pre = append(pre, httpclient.WithCircuitBreaker(cb))
	}
	pre = append(pre, httpclient.WithLatencyTracker(latency))
	if cfgCopy.Worker.RateLimitGlobalPerSec > 0 {
		burst := cfgCopy.Worker.RateLimitGlobalBurst
		if burst <= 0 {
			burst = cfgCopy.Worker.PoolSize / 2
			if burst < 1 {
				burst = 1
			}
		}
		pre = append(pre, httpclient.WithGlobalRateLimiter(
			httpclient.NewHostRateLimiter(cfgCopy.Worker.RateLimitGlobalPerSec, burst)))
	}
	if cfgCopy.Worker.RateLimitPerHost > 0 {
		pre = append(pre, httpclient.WithRateLimiter(
			httpclient.NewHostRateLimiter(cfgCopy.Worker.RateLimitPerHost, cfgCopy.Worker.RateLimitBurst)))
	}
	if len(pre) > 0 {
		poolOpts = append(pre, sessionOpts...)
	}

	lifecycle, err := httpclient.NewLifecycleManager(cfgCopy, cfgCopy.Worker.PoolSize, poolOpts...)
	if err != nil {
		return nil, fmt.Errorf("workers: creando lifecycle manager: %w", err)
	}

	p := &Pool{
		cfg:          cfgCopy,
		lifecycle:    lifecycle,
		sessionOpts:  poolOpts,
		sem:          make(chan struct{}, maxInFlight),
		maxFlight:    maxInFlight,
		stopThrottle: make(chan struct{}),
		cb:           cb,
		latency:      latency,
		startedAt:    time.Now(),
	}
	p.limit.Store(int64(maxInFlight))
	if cfgCopy.Worker.AutoThrottle {
		p.throttleWg.Add(1)
		go p.throttleLoop()
	}
	return p, nil
}

// throttleLoop evalÃºa cada 2s la tasa de errores reciente y ajusta
// el lÃ­mite dinÃ¡mico de concurrencia: si falla mucho, reduce; si va
// bien, recupera hacia maxInFlight. Acotado entre 4 y maxInFlight.
func (p *Pool) throttleLoop() {
	defer p.throttleWg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var lastTotal, lastErr uint64
	for {
		select {
		case <-p.stopThrottle:
			return
		case <-ticker.C:
		}

		total := p.totalRequests.Load()
		// infraErrors = fallos de transporte por intento de request
		// (vÃ­a delta de SessionStats.Errors). No incluye respuestas
		// HTTP ni errores de lÃ³gica del job.
		errs := p.infraErrors.Load()
		dTotal := total - lastTotal
		dErr := errs - lastErr
		lastTotal, lastErr = total, errs

		if dTotal < 10 {
			continue // muestra insuficiente: no tocar el lÃ­mite
		}

		cur := p.limit.Load()
		rate := float64(dErr) / float64(dTotal)
		var deltaWake int
		switch {
		case rate > 0.4:
			// Estrangulamiento: -25% por tick, suelo en min(4, maxFlight).
			next := cur * 3 / 4
			min := int64(4)
			if min > int64(p.maxFlight) {
				min = int64(p.maxFlight)
			}
			if next < min {
				next = min
			}
			if next < cur {
				p.limit.Store(next)
			}
		case rate < 0.05 && cur < int64(p.maxFlight):
			// RecuperaciÃ³n suave: +10% por tick.
			next := cur + cur/10 + 1
			if max := int64(p.maxFlight); next > max {
				next = max
			}
			if next > cur {
				p.limit.Store(next)
				deltaWake = int(next - cur)
			}
		}
		// Despertar solo tantos waiters como nuevos cupos abiertos (cero thundering herd).
		if deltaWake > 0 {
			p.notifyN(deltaWake)
		}
	}
}

func (p *Pool) enqueueWaiter() chan struct{} {
	ch := make(chan struct{}, 1)
	p.wakeMu.Lock()
	p.waiters = append(p.waiters, ch)
	p.wakeMu.Unlock()
	return ch
}

func (p *Pool) removeWaiter(ch chan struct{}) {
	p.wakeMu.Lock()
	for i, w := range p.waiters {
		if w == ch {
			copy(p.waiters[i:], p.waiters[i+1:])
			p.waiters[len(p.waiters)-1] = nil
			p.waiters = p.waiters[:len(p.waiters)-1]
			break
		}
	}
	p.wakeMu.Unlock()
}

func (p *Pool) notifyN(n int) {
	if n <= 0 {
		return
	}
	p.wakeMu.Lock()
	count := len(p.waiters)
	if count == 0 {
		p.wakeMu.Unlock()
		return
	}
	if n > count {
		n = count
	}
	toWake := make([]chan struct{}, n)
	copy(toWake, p.waiters[:n])
	remaining := count - n
	copy(p.waiters, p.waiters[n:])
	for i := remaining; i < count; i++ {
		p.waiters[i] = nil
	}
	p.waiters = p.waiters[:remaining]
	p.wakeMu.Unlock()

	for _, ch := range toWake {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// acquireSlot bloquea hasta obtener un slot de concurrencia o hasta
// que el contexto se cancele (backpressure real). Despierta 1 goroutine
// por slot liberado (FIFO sin thundering herd para 5000+ goroutines).
func (p *Pool) acquireSlot(ctx context.Context) error {
	p.pendingRequests.Add(1)
	defer p.pendingRequests.Add(-1)

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		if p.closed.Load() {
			return parametros.ErrPoolClosed
		}

		// Reserva atÃ³mica contra p.limit para evitar overshoot bajo contenciÃ³n.
		reserved := false
		for {
			cur := p.inFlight.Load()
			lim := p.limit.Load()
			if cur >= lim {
				break
			}
			if p.inFlight.CompareAndSwap(cur, cur+1) {
				reserved = true
				break
			}
		}
		if reserved {
			select {
			case p.sem <- struct{}{}:
				p.executingReqs.Add(1)
				p.activeSessions.Add(1)
				return nil
			default:
				p.inFlight.Add(-1)
			}
		}

		waitCh := p.enqueueWaiter()

		// Doble check despuÃ©s de encolar para evitar perder un release concurrente.
		if !p.closed.Load() && p.inFlight.Load() < p.limit.Load() {
			p.removeWaiter(waitCh)
			continue
		}

		if timer == nil {
			timer = time.NewTimer(200 * time.Millisecond)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(200 * time.Millisecond)
		}

		select {
		case <-p.stopThrottle:
			p.removeWaiter(waitCh)
			return parametros.ErrPoolClosed
		case <-ctx.Done():
			p.removeWaiter(waitCh)
			p.timeouts.Add(1)
			return ctx.Err()
		case <-waitCh:
			// releaseSlot o throttleLoop nos despertÃ³ directamente.
		case <-timer.C:
			p.removeWaiter(waitCh)
			// Tick de seguridad por si el lÃ­mite bajÃ³/subiÃ³.
		}
	}
}

func (p *Pool) releaseSlot() {
	select {
	case <-p.sem:
		p.executingReqs.Add(-1)
		p.activeSessions.Add(-1)
		p.inFlight.Add(-1)
		p.notifyN(1)
	default:
	}
}

// acquireSession obtiene una sesiÃ³n sana del lifecycle.
func (p *Pool) acquireSession(ctx context.Context) (*httpclient.SessionHandle, error) {
	return p.lifecycle.Acquire(ctx)
}

// releaseSession devuelve la sesiÃ³n al lifecycle con el resultado.
func (p *Pool) releaseSession(h *httpclient.SessionHandle, execErr error) {
	if h == nil {
		return
	}
	p.totalRequests.Add(1)
	if execErr == nil {
		p.succRequests.Add(1)
	} else {
		p.failRequests.Add(1)
	}
	p.lifecycle.Release(h, execErr)
}

func (p *Pool) enterInFlight() bool {
	p.closeMu.RLock()
	if p.closed.Load() {
		p.closeMu.RUnlock()
		return false
	}
	p.inFlightWg.Add(1)
	p.closeMu.RUnlock()
	return true
}

// Do ejecuta UNA peticiÃ³n Spec con una sesiÃ³n del pool.
// Los reintentos internos de la peticiÃ³n los gestiona Session.Do
// segÃºn cfg.Retry (Spec.MaxAttempts puede sobreescribirlos).
func (p *Pool) Do(ctx context.Context, spec httpclient.Spec) (*httpclient.Result, error) {
	if !p.enterInFlight() {
		return nil, parametros.ErrPoolClosed
	}
	defer p.inFlightWg.Done()

	if err := p.acquireSlot(ctx); err != nil {
		return nil, fmt.Errorf("workers: backpressure - %w: %v", parametros.ErrBackpressureTimeout, err)
	}
	defer p.releaseSlot()

	if p.closed.Load() {
		return nil, parametros.ErrPoolClosed
	}

	handle, err := p.acquireSession(ctx)
	if err != nil {
		p.totalRequests.Add(1)
		p.failRequests.Add(1)
		p.accountResult(nil, err)
		return nil, fmt.Errorf("workers: obteniendo sesiÃ³n: %w", err)
	}

	var execErr error
	defer func() { p.releaseSession(handle, execErr) }()

	// Delta de stats de sesiÃ³n: captura bytes/retries de TODOS los
	// requests e intentos del Do (no solo del Ãºltimo Result).
	before := handle.Session.Stats()
	res, execErr := handle.Session.Do(ctx, spec)
	p.accountSessionDelta(before, handle.Session.Stats())
	p.accountResult(res, execErr)
	return res, execErr
}

// Run ejecuta un Job con una sesiÃ³n gestionada del pool. El Job se
// ejecuta exactamente una vez; si encadena varias s.Do(), todas
// comparten cookies/keep-alive/stickyID de la misma sesiÃ³n.
func (p *Pool) Run(ctx context.Context, job Job) (*httpclient.Result, error) {
	if !p.enterInFlight() {
		return nil, parametros.ErrPoolClosed
	}
	defer p.inFlightWg.Done()

	if err := p.acquireSlot(ctx); err != nil {
		return nil, fmt.Errorf("workers: backpressure - %w: %v", parametros.ErrBackpressureTimeout, err)
	}
	defer p.releaseSlot()

	if p.closed.Load() {
		return nil, parametros.ErrPoolClosed
	}

	handle, err := p.acquireSession(ctx)
	if err != nil {
		p.totalRequests.Add(1)
		p.failRequests.Add(1)
		p.accountResult(nil, err)
		return nil, fmt.Errorf("workers: obteniendo sesiÃ³n: %w", err)
	}

	var execErr error
	defer func() { p.releaseSession(handle, execErr) }()

	// Delta de stats: un Job puede encadenar varias s.Do(); los bytes
	// y retries de TODAS ellas se agregan, no solo del Result final.
	before := handle.Session.Stats()
	res, execErr := job(ctx, handle.Session)
	p.accountSessionDelta(before, handle.Session.Stats())
	p.accountResult(res, execErr)
	return res, execErr
}

// DoBatch ejecuta varios Specs con UNA sola sesiÃ³n del pool: una
// Ãºnica adquisiciÃ³n de slot y sesiÃ³n, los requests comparten
// cookies/keep-alive/stickyID y el costo de acquire/release se paga
// una vez. Cada spec conserva sus propios reintentos internos.
//
// ContinÃºa aunque un spec falle (los resultados fallidos quedan en
// nil); devuelve los resultados en el mismo orden y un error
// agregado (errors.Join) con todos los fallos. Si ctx se cancela a
// mitad, se detiene y devuelve lo acumulado.
func (p *Pool) DoBatch(ctx context.Context, specs []httpclient.Spec) ([]*httpclient.Result, error) {
	if !p.enterInFlight() {
		return nil, parametros.ErrPoolClosed
	}
	defer p.inFlightWg.Done()

	results := make([]*httpclient.Result, len(specs))
	if len(specs) == 0 {
		return results, nil
	}
	if err := p.acquireSlot(ctx); err != nil {
		return nil, fmt.Errorf("workers: backpressure - %w: %v", parametros.ErrBackpressureTimeout, err)
	}
	defer p.releaseSlot()

	if p.closed.Load() {
		return nil, parametros.ErrPoolClosed
	}

	handle, err := p.acquireSession(ctx)
	if err != nil {
		p.totalRequests.Add(1)
		p.failRequests.Add(1)
		p.accountResult(nil, err)
		return nil, fmt.Errorf("workers: obteniendo sesiÃ³n: %w", err)
	}

	var execErr error
	defer func() { p.releaseSession(handle, execErr) }()

	before := handle.Session.Stats()
	var errs []error
	for i := range specs {
		if err := ctx.Err(); err != nil {
			p.accountResult(nil, err)
			errs = append(errs, err)
			break
		}
		res, derr := handle.Session.Do(ctx, specs[i])
		results[i] = res
		if derr != nil {
			p.accountResult(res, derr)
			errs = append(errs, fmt.Errorf("spec[%d] %s: %w", i, specs[i].URL, derr))
		}
	}
	p.accountSessionDelta(before, handle.Session.Stats())

	// MÃ©tricas de resultado: si todos fallaron, execErr != nil para
	// que la sesiÃ³n se evalÃºe como fallida; si hubo al menos un
	// Ã©xito, la sesiÃ³n estÃ¡ sana.
	var firstErr error
	ok := false
	for _, res := range results {
		if res != nil {
			ok = true
			break
		}
	}
	if !ok && len(errs) > 0 {
		firstErr = errs[0]
	}
	execErr = firstErr

	return results, errors.Join(errs...)
}

// accountSessionDelta agrega al pool los bytes y retries acumulados
// por la sesiÃ³n entre dos snapshots de Stats(). Cubre todos los
// intentos de retry y todos los s.Do() de un Job.
func (p *Pool) accountSessionDelta(before, after httpclient.SessionStats) {
	if after.BytesOut > before.BytesOut {
		p.bytesSent.Add(after.BytesOut - before.BytesOut)
	}
	if after.BytesIn > before.BytesIn {
		p.bytesReceived.Add(after.BytesIn - before.BytesIn)
	}
	if after.Retries > before.Retries {
		p.retries.Add(after.Retries - before.Retries)
	}
	if after.Errors > before.Errors {
		p.infraErrors.Add(after.Errors - before.Errors)
	}
}

// accountResult agrega mÃ©tricas de rate-limit y errores.
// Los bytes ya se contabilizaron vÃ­a accountSessionDelta.
func (p *Pool) accountResult(res *httpclient.Result, execErr error) {
	if execErr == nil {
		return
	}
	p.connErrors.Add(1)
	if errors.Is(execErr, parametros.ErrRateLimitExceeded) {
		p.rateLimited.Add(1)
	}
	if errors.Is(execErr, context.DeadlineExceeded) {
		p.timeouts.Add(1)
	}
}

// Metrics devuelve las mÃ©tricas agregadas del pool.
func (p *Pool) Metrics() (total, success, failure uint64) {
	return p.totalRequests.Load(), p.succRequests.Load(), p.failRequests.Load()
}

// HTTPDetailedMetrics encapsula el estado completo del subsistema HTTP.
type HTTPDetailedMetrics struct {
	CreatedSessions uint64
	ReusedSessions  uint64
	RetiredSessions uint64
	ActiveSessions  int
	PendingRequests int
	ExecutingReqs   int
	RPS             float64
	TotalRequests   uint64
	SuccessRequests uint64
	FailureRequests uint64
	Timeouts        uint64
	Retries         uint64
	ConnErrors      uint64
	RateLimited     uint64
	// InFlightLimit es el lÃ­mite dinÃ¡mico actual del auto-throttle
	// (<= MaxInFlight). InFlightLimit == Capacity cuando no hay
	// auto-throttle o el sistema estÃ¡ sano.
	InFlightLimit int64   `json:"in_flight_limit"`
	TotalBytesMB  float64 // alias de TotalBytesReceivedMB (compatibilidad)
	// Bytes y throughput: enviados = requests, recibidos = bodies.
	TotalBytesSentMB     float64
	TotalBytesReceivedMB float64
	ThroughputSentMBps   float64
	ThroughputRecvMBps   float64
	Sticky               httpclient.StickyPoolStats
}

// GetDetailedMetrics captura todas las mÃ©tricas en tiempo real.
func (p *Pool) GetDetailedMetrics() HTTPDetailedMetrics {
	active := int(p.activeSessions.Load())
	if active < 0 {
		active = 0
	}
	pending := int(p.pendingRequests.Load())
	if pending < 0 {
		pending = 0
	}
	executing := int(p.executingReqs.Load())
	if executing < 0 {
		executing = 0
	}

	total, succ, fail := p.Metrics()
	sentNow := p.bytesSent.Load()
	recvNow := p.bytesReceived.Load()

	p.rpsMu.Lock()
	now := time.Now()
	if p.lastRPSCheck.IsZero() {
		// Primera lectura: usar la ventana desde la creaciÃ³n del pool
		// para que runs cortos reporten RPS/throughput Ãºtiles.
		base := p.startedAt
		if base.IsZero() {
			base = now
		}
		elapsed := now.Sub(base).Seconds()
		if elapsed < 0.001 {
			elapsed = 0.001
		}
		p.calculatedRPS = float64(total) / elapsed
		p.calculatedSentMBps = float64(sentNow) / (1024 * 1024) / elapsed
		p.calculatedRecvMBps = float64(recvNow) / (1024 * 1024) / elapsed
		p.lastRPSCheck = now
		p.lastReqSnapshot = total
		p.lastBytesSentSnapshot = sentNow
		p.lastBytesRecvSnapshot = recvNow
	} else if elapsed := now.Sub(p.lastRPSCheck).Seconds(); elapsed >= 0.5 {
		p.calculatedRPS = float64(total-p.lastReqSnapshot) / elapsed
		p.calculatedSentMBps = float64(sentNow-p.lastBytesSentSnapshot) / (1024 * 1024) / elapsed
		p.calculatedRecvMBps = float64(recvNow-p.lastBytesRecvSnapshot) / (1024 * 1024) / elapsed
		p.lastRPSCheck = now
		p.lastReqSnapshot = total
		p.lastBytesSentSnapshot = sentNow
		p.lastBytesRecvSnapshot = recvNow
	}
	rps := p.calculatedRPS
	sentMBps := p.calculatedSentMBps
	recvMBps := p.calculatedRecvMBps
	p.rpsMu.Unlock()

	sentMB := float64(sentNow) / (1024 * 1024)
	recvMB := float64(recvNow) / (1024 * 1024)

	var created, reused, retired uint64
	var sticky httpclient.StickyPoolStats
	if p.lifecycle != nil {
		created, reused, retired, _ = p.lifecycle.Stats()
		sticky = p.lifecycle.StickyStats()
	}

	return HTTPDetailedMetrics{
		CreatedSessions:      created,
		ReusedSessions:       reused,
		RetiredSessions:      retired,
		ActiveSessions:       active,
		PendingRequests:      pending,
		ExecutingReqs:        executing,
		RPS:                  rps,
		TotalRequests:        total,
		SuccessRequests:      succ,
		FailureRequests:      fail,
		Timeouts:             p.timeouts.Load(),
		Retries:              p.retries.Load(),
		ConnErrors:           p.connErrors.Load(),
		RateLimited:          p.rateLimited.Load(),
		InFlightLimit:        p.limit.Load(),
		TotalBytesMB:         recvMB,
		TotalBytesSentMB:     sentMB,
		TotalBytesReceivedMB: recvMB,
		ThroughputSentMBps:   sentMBps,
		ThroughputRecvMBps:   recvMBps,
		Sticky:               sticky,
	}
}

// ResetPool purga las sesiones en espera para que las siguientes
// peticiones creen sesiones nuevas (nuevos sockets/TLS/cookies).
func (p *Pool) ResetPool() int {
	if p.lifecycle == nil {
		return 0
	}
	return p.lifecycle.FlushSessions()
}

// InFlight retorna cuÃ¡ntos requests estÃ¡n actualmente en vuelo.
func (p *Pool) InFlight() int { return int(p.inFlight.Load()) }

// InFlightLimit retorna el lÃ­mite dinÃ¡mico de concurrencia actual
// (lo que el auto-throttle permite ahora mismo).
func (p *Pool) InFlightLimit() int { return int(p.limit.Load()) }

// Capacity retorna el lÃ­mite configurado de concurrencia global.
func (p *Pool) Capacity() int { return p.maxFlight }

// CircuitBreaker expone el breaker compartido del pool (nil si estÃ¡
// desactivado). Permite consultar IsOpen(host) desde fuera.
func (p *Pool) CircuitBreaker() *httpclient.HostCircuitBreaker { return p.cb }

// LatencyTracker expone el tracker de latencias p50/p95/p99 por host.
func (p *Pool) LatencyTracker() *httpclient.LatencyTracker { return p.latency }

// MetricsJSON devuelve las mÃ©tricas detalladas + percentiles de
// latencia por host + lÃ­mite dinÃ¡mico en JSON. Formato pensado para
// endpoints /metrics o volcado periÃ³dico a archivo.
func (p *Pool) MetricsJSON() ([]byte, error) {
	type payload struct {
		HTTPDetailedMetrics
		Latency map[string]httpclient.LatencyPercentiles `json:"latency"`
	}
	m := p.GetDetailedMetrics()
	lat := map[string]httpclient.LatencyPercentiles{}
	if p.latency != nil {
		lat = p.latency.Snapshot()
	}
	return json.Marshal(payload{HTTPDetailedMetrics: m, Latency: lat})
}

// Close cierra el pool y todas sus sesiones tras esperar las operaciones en vuelo.
func (p *Pool) Close() {
	p.closeMu.Lock()
	if !p.closed.CompareAndSwap(false, true) {
		p.closeMu.Unlock()
		return
	}
	p.closeMu.Unlock()

	close(p.stopThrottle)
	p.throttleWg.Wait()
	p.inFlightWg.Wait()
	if p.lifecycle != nil {
		p.lifecycle.Close()
	}
}

// Lifecycle expone el gestor de sesiones para casos avanzados
// (p.ej. adquirir una sesiÃ³n manual y encadenar requests con Run).
func (p *Pool) Lifecycle() *httpclient.LifecycleManager { return p.lifecycle }
