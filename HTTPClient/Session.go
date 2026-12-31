package httpclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
	retry "github.com/LeanCoder0718/Meteoryn/HTTPClient/Retry"
)

// ============================================================
// SESIÃ“N HTTP â€” NÃšCLEO DE CONEXIÃ“N
// ============================================================
//
// Una Session es una identidad de navegaciÃ³n completa y aislada:
//
//	- http.Client + http.Transport propios (pool de sockets propio)
//	- Jar de cookies con scope eTLD+1
//	- Proxy resuelto (directo, estÃ¡tico, pool o fuente dinÃ¡mica)
//	- stickyID propio para pinnear IP de salida del proveedor
//	- Builder con layout de navegador (Chrome/Firefox)
//
// Modos de conexiÃ³n (TransportConfig.ConnectionMode):
//
//	ConnReuse â†’ keep-alive: reutiliza sockets del transporte.
//	ConnFresh â†’ DisableKeepAlives: TCP+TLS nuevo por peticiÃ³n.
//
// El ciclo de vida de las sesiones lo administra LifecycleManager;
// la concurrencia global, workers.Pool.

// ProxyLease es un proxy prestado por un ProxySource. Release se
// invoca exactamente una vez al terminar de usar el lease
// (success=true) o al descartar la sesiÃ³n (err != nil).
type ProxyLease struct {
	Entry   Entry
	Release func(err error)
}

// ProxySource abstrae el origen de proxies: pool interno simple,
// Geo.ProxyManager, o cualquier proveedor externo. Puede devolver
// nil, nil para indicar "sin proxy" (conexiÃ³n directa).
type ProxySource func(ctx context.Context) (*ProxyLease, error)

// SessionOption configura una Session en NewSession.
type SessionOption func(*sessionParams)

type sessionParams struct {
	proxyEntry    *Entry
	proxyRaw      []string
	proxySrc      ProxySource
	jar           *Jar
	mode          parametros.ConnectionMode
	stickyID      string
	builder       *Builder
	identity      *Identity
	identityFn    func() (Identity, parametros.LayoutSet)
	layouts       *parametros.LayoutSet
	rateLimiter   *HostRateLimiter
	globalLimiter *HostRateLimiter
	cb            *HostCircuitBreaker
	latency       *LatencyTracker
	warmupURL     string
	debug         bool
	debugSet      bool
	debugJSON     bool
	debugJSONSet  bool
	geoEnabled    bool
	geoProvider   Geo.ProxyProviderConfig
	proxyErr      error
}

// WithProxyEntry fija un proxy estÃ¡tico.
func WithProxyEntry(e Entry) SessionOption {
	return func(p *sessionParams) {
		p.proxyEntry = &e
		p.proxyErr = nil
	}
}

// WithProxyRaw parsea y fija un proxy desde formato clÃ¡sico o URL.
func WithProxyRaw(raw string) SessionOption {
	return func(p *sessionParams) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if e, ok := parseEntry(trimmed); ok {
			p.proxyEntry = &e
			p.proxyErr = nil
			return
		}
		p.proxyErr = fmt.Errorf("%w: %q", ErrInvalidProxy, raw)
	}
}

// WithProxies configura un pool interno round-robin de proxies.
func WithProxies(raw []string) SessionOption {
	return func(p *sessionParams) { p.proxyRaw = append([]string{}, raw...) }
}

// WithProxySource inyecta una fuente dinÃ¡mica de proxies (p.ej. un
// adapter sobre geo.ProxyManager.AcquireWithToken).
func WithProxySource(src ProxySource) SessionOption {
	return func(p *sessionParams) { p.proxySrc = src }
}

// WithJar inyecta un Jar existente (para compartir cookies entre
// sesiones del mismo actor). nil = jar nueva por sesiÃ³n.
func WithJar(j *Jar) SessionOption {
	return func(p *sessionParams) { p.jar = j }
}

// WithConnectionMode fija ConnReuse (default) o ConnFresh.
func WithConnectionMode(m parametros.ConnectionMode) SessionOption {
	return func(p *sessionParams) { p.mode = m }
}

// WithStickyID fija explÃ­citamente el stickyID de la sesiÃ³n.
func WithStickyID(id string) SessionOption {
	return func(p *sessionParams) { p.stickyID = id }
}

// WithBuilder inyecta un Builder custom (identidad + layouts).
func WithBuilder(b *Builder) SessionOption {
	return func(p *sessionParams) { p.builder = b }
}

// WithIdentity cambia la identidad del builder por defecto.
func WithIdentity(id Identity) SessionOption {
	return func(p *sessionParams) { p.identity = &id }
}

// WithLayoutSet cambia el set de layouts (ChromeLayoutSet por defecto).
func WithLayoutSet(set parametros.LayoutSet) SessionOption {
	return func(p *sessionParams) { p.layouts = &set }
}

// WithRateLimiter inyecta un HostRateLimiter compartido. Si no se
// indica y cfg.Worker.RateLimitPerHost > 0, la sesiÃ³n crea uno propio
// (workers.Pool comparte una Ãºnica instancia entre todas sus sesiones).
func WithRateLimiter(l *HostRateLimiter) SessionOption {
	return func(p *sessionParams) { p.rateLimiter = l }
}

// WithGlobalRateLimiter inyecta un limiter compartido que acota la
// tasa TOTAL de peticiones de la sesiÃ³n sin importar el host (techo
// contra el proxy/proveedor). workers.Pool comparte una Ãºnica
// instancia entre todas sus sesiones. La espera se hace con la clave
// "*" antes del rate limit por host en cada intento.
func WithGlobalRateLimiter(l *HostRateLimiter) SessionOption {
	return func(p *sessionParams) { p.globalLimiter = l }
}

// WithIdentityPool rota la identidad (User-Agent + client hints +
// familia de layouts) por sesiÃ³n a partir del pool. Cada sesiÃ³n
// resultante queda con una huella coherente distinta. Tiene prioridad
// sobre WithIdentity/WithLayoutSet cuando se aplica.
func WithIdentityPool(pool *IdentityPool) SessionOption {
	return func(p *sessionParams) {
		if pool == nil {
			return
		}
		p.identityFn = pool.NextEntry
	}
}

// WithCircuitBreaker inyecta un breaker por host compartido. Las
// sesiones fallan rÃ¡pido (ErrCircuitOpen) cuando un host acumula
// fallos consecutivos de transporte/5xx. workers.Pool comparte una
// Ãºnica instancia.
func WithCircuitBreaker(b *HostCircuitBreaker) SessionOption {
	return func(p *sessionParams) { p.cb = b }
}

// WithLatencyTracker inyecta un tracker de latencias p50/p95/p99 por
// host compartido entre sesiones.
func WithLatencyTracker(t *LatencyTracker) SessionOption {
	return func(p *sessionParams) { p.latency = t }
}

// WithWarmupURL hace que la sesiÃ³n, tras construirse, lance en
// background un HEAD a esa URL para calentar DNS/TCP/TLS+CONNECT del
// proxy antes del primer request real. La sesiÃ³n se devuelve ya â€”
// el warm-up es best-effort y no bloquea.
func WithWarmupURL(raw string) SessionOption {
	return func(p *sessionParams) {
		if u := strings.TrimSpace(raw); u != "" {
			p.warmupURL = u
		}
	}
}

// WithGeoRouting controla el geo-routing por lÃ­nea. enabled=false (default)
// deja la sesiÃ³n intacta; enabled=true hace que antes de cada intento la
// sesiÃ³n lea el paÃ­s del context.Context (Geo.WithCountry, o
// progress.Line.Context() con Progress.WithCountryContext) y reescriba el
// tag de paÃ­s del username del proxy (-country-US â†’ -country-FR, __cr.us â†’
// __cr.fr, etc.) reconstruyendo el transporte solo cuando cambia.
//
// Interruptor maestro adicional: Geo.ActiveApplyGeo (default true). Si el
// usuario lo pone en false â€” igual que la "OpciÃ³n 4: proxies directos" de
// GeoRoute â€” TODO el geo-routing queda desactivado globalmente aunque la
// sesiÃ³n lo haya pedido.
//
// Sin providerCfg: solo reescribe tags regionales ya existentes en el
// username (Geo.SetCountryInUsername). Con un Geo.ProxyProviderConfig
// ademÃ¡s puede AGREGAR el tag cuando el username no tiene ninguno
// (p.ej. Geo.BrightDataProviderConfig()).
//
// LÃ­neas sin paÃ­s detectable (XX/vacÃ­o) o usernames sin tag dejan el
// proxy intacto. Cada sesiÃ³n mantiene su propio paÃ­s â€” dos workers con
// lÃ­neas de paÃ­ses distintos usan proxies distintos de forma independiente.
func WithGeoRouting(enabled bool, providerCfg ...Geo.ProxyProviderConfig) SessionOption {
	return func(p *sessionParams) {
		p.geoEnabled = enabled
		if len(providerCfg) > 0 {
			p.geoProvider = providerCfg[0]
		}
	}
}

// WithDebugJSON activa el log de peticiones en formato JSON-lines
// (una lÃ­nea JSON por intento) en vez del render visual. Ideal para
// recolectar mÃ©tricas con herramientas externas.
func WithDebugJSON(on bool) SessionOption {
	return func(p *sessionParams) { p.debugJSON, p.debugJSONSet = on, true }
}

// WithDebug activa el log detallado de peticiones/respuestas para esta
// sesiÃ³n, ignorando cfg.Debug. Equivale a llamar a SetDebug tras crearla.
func WithDebug(on bool) SessionOption {
	return func(p *sessionParams) { p.debug, p.debugSet = on, true }
}

// ============================================================
// SESSION
// ============================================================

type Session struct {
	cfg           *parametros.Config
	jar           *Jar
	builder       *Builder
	retryEng      *retry.Engine
	proxySrc      ProxySource
	proxyPool     *roundRobinProxies // pool interno si WithProxies
	rateLimiter   *HostRateLimiter
	globalLimiter *HostRateLimiter
	cb            *HostCircuitBreaker
	latency       *LatencyTracker
	warmupURL     string
	geoEnabled    bool
	geoProvider   Geo.ProxyProviderConfig

	// Identidad resoluble en rebuilds: identityFn genera un nuevo par
	// (identidad+layouts) en cada llamada; si es nil se reutilizan la
	// identidad y layouts estÃ¡ticos guardados.
	identityFn func() (Identity, parametros.LayoutSet)
	staticID   Identity
	layouts    parametros.LayoutSet

	mu         sync.Mutex // protege client/transport/proxy/lease/builder en rebuilds
	client     *http.Client
	transport  *http.Transport
	tlsCache   tls.ClientSessionCache
	proxy      *Entry
	baseProxy  *Entry // copia limpia original para restaurar User en paÃ­ses Unknown/XX
	proxyLease *ProxyLease
	stickyID   string
	mode       parametros.ConnectionMode
	closed     atomic.Bool
	debug      atomic.Bool
	debugJSON  atomic.Bool

	requests     atomic.Uint64
	errors       atomic.Uint64
	bytesIn      atomic.Uint64
	bytesOut     atomic.Uint64
	retries      atomic.Uint64
	successes    atomic.Uint64
	geoSwitches  atomic.Uint64
}

// SessionStats es una copia de las mÃ©tricas de la sesiÃ³n.
type SessionStats struct {
	Requests     uint64
	Errors       uint64
	Successes    uint64
	Retries      uint64
	BytesIn      uint64
	BytesOut     uint64
	GeoSwitches  uint64
}

// NewSession crea una sesiÃ³n lista para usar. Devuelve error si la
// config es invÃ¡lida o el proxy no se pudo resolver.
func NewSession(cfg *parametros.Config, opts ...SessionOption) (*Session, error) {
	if cfg == nil {
		cfg = parametros.Default()
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("session: config invÃ¡lida: %w", err)
	}
	cfg = cfg.Clone()

	params := sessionParams{mode: cfg.Transport.ConnectionMode}
	for _, opt := range opts {
		opt(&params)
	}
	if params.proxyErr != nil {
		return nil, params.proxyErr
	}

	s := &Session{
		cfg:           cfg,
		stickyID:      params.stickyID,
		mode:          params.mode,
		tlsCache:      tls.NewLRUClientSessionCache(32),
		rateLimiter:   params.rateLimiter,
		globalLimiter: params.globalLimiter,
		cb:            params.cb,
		latency:       params.latency,
		warmupURL:     params.warmupURL,
		geoEnabled:    params.geoEnabled,
		geoProvider:   params.geoProvider,
	}
	s.debug.Store(cfg.Debug)
	if params.debugSet {
		s.debug.Store(params.debug)
	}
	if params.debugJSONSet {
		s.debugJSON.Store(params.debugJSON)
	}
	if s.rateLimiter == nil && cfg.Worker.RateLimitPerHost > 0 {
		s.rateLimiter = NewHostRateLimiter(cfg.Worker.RateLimitPerHost, cfg.Worker.RateLimitBurst)
	}
	if s.globalLimiter == nil && cfg.Worker.RateLimitGlobalPerSec > 0 {
		s.globalLimiter = NewHostRateLimiter(cfg.Worker.RateLimitGlobalPerSec, cfg.Worker.RateLimitGlobalBurst)
	}

	// Jar
	if params.jar != nil {
		s.jar = params.jar
	} else {
		s.jar = NewJar(cfg.Cookie)
	}

	// Builder
	if params.builder != nil {
		s.builder = params.builder
		s.staticID = DefaultIdentity()
		s.layouts = parametros.ChromeLayoutSet
	} else {
		set := parametros.ChromeLayoutSet
		if params.layouts != nil {
			set = *params.layouts
		}
		id := DefaultIdentity()
		if params.identity != nil {
			id = *params.identity
		}
		if params.identityFn != nil {
			// La identidad se sortea AHORA y queda fija para la vida
			// de la sesiÃ³n; identityFn permite rotarla en rebuilds.
			id, set = params.identityFn()
		}
		s.staticID = id
		s.layouts = set
		s.identityFn = params.identityFn
		s.builder = NewBuilder(id, set)
	}

	// Retry engine
	s.retryEng = retry.New(cfg.Retry, nil)

	// Proxy
	switch {
	case params.proxySrc != nil:
		s.proxySrc = params.proxySrc
	case len(params.proxyRaw) > 0:
		pool, err := newRoundRobinProxies(params.proxyRaw)
		if err != nil {
			return nil, fmt.Errorf("session: proxies invÃ¡lidos: %w", err)
		}
		s.proxyPool = pool
		s.proxySrc = pool.acquire
	case params.proxyEntry != nil:
		e := *params.proxyEntry
		s.proxy = &e
		bp := e
		s.baseProxy = &bp
	}

	if s.stickyID == "" {
		s.stickyID = NewStickyID()
	}

	// Resolver proxy inicial si hay fuente dinÃ¡mica.
	if s.proxySrc != nil && s.proxy == nil {
		lease, err := s.acquireProxy(context.Background())
		if err != nil {
			return nil, fmt.Errorf("session: adquiriendo proxy inicial: %w", err)
		}
		s.proxyLease = lease
		if lease != nil {
			e := lease.Entry
			s.proxy = &e
			bp := e
			s.baseProxy = &bp
		}
	}

	if err := s.buildClient(); err != nil {
		s.releaseProxyLease(errors.New("init failed"))
		return nil, err
	}

	// Warm-up en background: calienta DNS/TCP/TLS del transporte para
	// que el primer request real no pague el handshake completo.
	if s.warmupURL != "" {
		go s.prewarm()
	}

	return s, nil
}

// prewarm lanza un HEAD best-effort a warmupURL usando el cliente de
// la sesiÃ³n (mismo proxy, jar y transporte). Errores ignorados: el
// request real reintentarÃ¡ si el warm-up fallÃ³.
func (s *Session) prewarm() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.warmupURL, nil)
	if err != nil {
		return
	}

	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil || s.closed.Load() {
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	// Drenar un poco para que el socket quede reusable.
	buf := make([]byte, 512)
	_, _ = resp.Body.Read(buf)
}

// acquireProxy obtiene un lease de la fuente configurada.
func (s *Session) acquireProxy(ctx context.Context) (*ProxyLease, error) {
	if s.proxySrc == nil {
		return nil, nil
	}
	return s.proxySrc(ctx)
}

// releaseProxyLease libera el lease actual exactamente una vez.
func (s *Session) releaseProxyLease(err error) {
	if s.proxyLease != nil && s.proxyLease.Release != nil {
		s.proxyLease.Release(err)
	}
	s.proxyLease = nil
}

// ============================================================
// STICKY SESSION
// ============================================================

// stickyEnabled indica si la config pide session-id en el proxy.
func (s *Session) stickyEnabled() bool {
	return s.cfg.Proxy.Mode == parametros.ModeSticky || s.cfg.Proxy.Sticky
}

// stickyToken devuelve el token compacto a inyectar ("" si off).
func (s *Session) stickyToken() string {
	if !s.stickyEnabled() || s.stickyID == "" {
		return ""
	}
	return Geo.ShortStickyToken(s.stickyID, s.cfg.Proxy.StickySessionLength)
}

// effectiveProxy devuelve una copia del proxy con el session-id
// sticky aplicado al username cuando corresponde.
func (s *Session) effectiveProxy() *Entry {
	if s.proxy == nil {
		return nil
	}
	e := *s.proxy
	if e.User != "" {
		if token := s.stickyToken(); token != "" {
			e.User = FormatProxyUserWithSession(e.User, token)
		}
	}
	return &e
}

// StickyID retorna el identificador de sesiÃ³n lÃ³gica.
func (s *Session) StickyID() string { return s.stickyID }

// ResetStickyID regenera el stickyID y reconstruye el cliente para
// que la prÃ³xima conexiÃ³n salga por una nueva sesiÃ³n del proveedor.
func (s *Session) ResetStickyID() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stickyID = NewStickyID()
	return s.buildClient()
}

// ============================================================
// BUILD / ROTACIÃ“N DE CLIENTE
// ============================================================

// buildClient reconstruye http.Client + Transport con el estado
// actual (proxy efectivo, jar, modo). DEBE llamarse con s.mu tomado.
func (s *Session) buildClient() error {
	eff := s.effectiveProxy()

	client, transport, err := newHTTPClient(s.cfg, eff, s.jar, s.mode, s.tlsCache)
	if err != nil {
		return err
	}

	old := s.transport
	s.client = client
	s.transport = transport
	if old != nil {
		old.CloseIdleConnections()
	}
	return nil
}

// Reconnect cierra las conexiones idle y reconstruye el cliente con
// el mismo proxy/jar (nuevos sockets TLS, misma sesiÃ³n lÃ³gica).
func (s *Session) Reconnect() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buildClient()
}

// RotateProxy libera el lease actual y adquiere uno nuevo de la
// fuente configurada, regenerando el stickyID. Si no hay fuente
// dinÃ¡mica, equivale a ResetStickyID + Reconnect.
func (s *Session) RotateProxy(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.releaseProxyLease(errors.New("proxy rotation"))

	if s.proxySrc != nil {
		lease, err := s.proxySrc(ctx)
		if err != nil {
			s.proxy = nil
			s.baseProxy = nil
			return fmt.Errorf("session: rotando proxy: %w", err)
		}
		s.proxyLease = lease
		if lease != nil {
			e := lease.Entry
			s.proxy = &e
			bp := e
			s.baseProxy = &bp
		} else {
			s.proxy = nil
			s.baseProxy = nil
		}
	}

	s.stickyID = NewStickyID()
	s.tlsCache = tls.NewLRUClientSessionCache(32)
	return s.buildClient()
}

// RebuildIdentity regenera la huella completa de la sesiÃ³n: nueva
// identidad de navegador (si hay identityFn, p.ej. IdentityPool),
// jar limpio, nuevo stickyID y nueva conexiÃ³n. Es la acciÃ³n mÃ¡s
// agresiva del retry engine (ClassTLSFingerprint, o escalaciÃ³n de
// Blocked/Challenge en intento >=2).
func (s *Session) RebuildIdentity() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.identityFn != nil {
		id, set := s.identityFn()
		s.staticID = id
		s.layouts = set
		s.builder = NewBuilder(id, set)
	}
	s.jar.Clear()
	s.stickyID = NewStickyID()
	s.tlsCache = tls.NewLRUClientSessionCache(32)
	return s.buildClient()
}

// CloseIdleConnections libera sockets idle sin destruir la sesiÃ³n.
func (s *Session) CloseIdleConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}

// Close libera recursos de la sesiÃ³n de forma permanente.
func (s *Session) Close() {
	if !s.closed.CompareAndSwap(false, true) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseProxyLease(errors.New("session closed"))
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}

// ============================================================
// EJECUCIÃ“N
// ============================================================

// errRequestBuild marca errores de construcciÃ³n de la peticiÃ³n:
// nunca son reintentables (URL invÃ¡lida, spec malformado).
type followRedirectsCtxKey struct{}

func contextWithFollowRedirects(ctx context.Context, follow bool) context.Context {
	return context.WithValue(ctx, followRedirectsCtxKey{}, follow)
}

func followRedirectsFromContext(ctx context.Context) (bool, bool) {
	if ctx == nil {
		return false, false
	}
	v, ok := ctx.Value(followRedirectsCtxKey{}).(bool)
	return v, ok
}

var errRequestBuild = errors.New("session: error construyendo request")

// Do ejecuta spec con reintentos segÃºn cfg.Retry y el clasificador
// estÃ¡ndar (WAF, rate-limit, errores de red, TLS). Las acciones del
// engine (rotar proxy, reconectar, rebuild identity) se aplican
// sobre el estado de la sesiÃ³n.
func (s *Session) Do(ctx context.Context, spec Spec) (*Result, error) {
	if s.closed.Load() {
		return nil, parametros.ErrSessionClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	maxAttempts := spec.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = s.cfg.Retry.MaxAttempts
		if maxAttempts <= 0 && s.cfg.Retry.MaxRetries > 0 {
			maxAttempts = s.cfg.Retry.MaxRetries + 1
		}
	}
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	var lastResult *Result
	var lastErr error
	// Bytes wire acumulados de TODOS los intentos (Ã©xitos y fallos con
	// respuesta). Los reintentos tambiÃ©n consumen proxy/bandwidth.
	var totSent, totRecv int64

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		res, sig, err := s.doOnce(ctx, &spec, attempt)
		if res != nil {
			totSent += res.BytesSent
			totRecv += res.BytesReceived
		}

		// Errores no transitorios de transporte: nunca se reintentan.
		if errors.Is(err, errRequestBuild) ||
			errors.Is(err, parametros.ErrSessionClosed) ||
			errors.Is(err, parametros.ErrPoolClosed) ||
			errors.Is(err, parametros.ErrRateLimitExceeded) ||
			errors.Is(err, parametros.ErrCircuitOpen) {
			return nil, err
		}

		if err != nil {
			s.errors.Add(1)
			lastErr = err
			lastResult = nil
		} else {
			// "Ã‰xito" = respuesta completa sin error de transporte;
			// un 4xx/5xx es una respuesta vÃ¡lida, no un fallo de
			// infraestructura (los reintentos los decide el engine).
			if res != nil && res.StatusCode < 500 {
				s.successes.Add(1)
			}
			lastResult = res
			lastErr = nil
		}

		// Construir seÃ±al para el clasificador incluso en Ã©xito
		// (un 403/429/503 tambiÃ©n es reintentable).
		sig.MaxAttempts = maxAttempts

		dec := s.retryEng.Decide(attempt, sig)
		if !dec.Retry {
			if err != nil {
				if res != nil {
					res.Release()
				}
				return nil, err
			}
			res.TotalBytesSent = totSent
			res.TotalBytesReceived = totRecv
			return res, nil
		}

		// Presupuesto de reintentos del job (si el caller lo fijÃ³ vÃ­a
		// WithRetryBudget): cuando se agota, se corta el loop y se
		// devuelve el Ãºltimo resultado/error â€” igual que al agotar
		// maxAttempts. lastResult sigue vivo (no se liberÃ³).
		if b := RetryBudgetFrom(ctx); b != nil && !b.TryConsume() {
			break
		}

		// Los intentos intermedios no se devuelven al caller: liberar su
		// buffer pooled antes de backoff/rotaciÃ³n para no acumular memoria.
		if res != nil {
			res.Release()
			res = nil
		}

		s.retries.Add(1)
		if wait := dec.Wait; wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}

		if err := s.applyAction(ctx, s.retryAction(dec, &spec, err, attempt)); err != nil {
			return nil, fmt.Errorf("session: aplicando acciÃ³n %v: %w", dec.Action, err)
		}
	}

	if lastErr != nil {
		if lastResult != nil {
			lastResult.Release()
		}
		return nil, &parametros.MaxRetriesError{Attempts: maxAttempts, LastErr: lastErr}
	}
	// Se agotaron intentos pero la Ãºltima respuesta fue un status
	// reintentable: devolverla tal cual para que el caller decida.
	if lastResult != nil {
		lastResult.TotalBytesSent = totSent
		lastResult.TotalBytesReceived = totRecv
	}
	return lastResult, nil
}

// doOnce ejecuta UNA peticiÃ³n HTTP sin reintentos.
func (s *Session) doOnce(ctx context.Context, spec *Spec, attempt int) (*Result, retry.Signal, error) {
	s.requests.Add(1)

	// Geo-routing: reescribir el paÃ­s del proxy segÃºn el paÃ­s de la
	// lÃ­nea en ctx antes de cada intento (self-healing tras rotaciones).
	if err := s.applyGeoCountry(ctx); err != nil {
		return nil, retry.Signal{
			Method:       spec.Method,
			BodyComplete: true,
			NetErr:       err,
		}, err
	}

	s.mu.Lock()
	builder := s.builder
	client := s.client
	s.mu.Unlock()
	if client == nil || builder == nil {
		return nil, retry.Signal{}, parametros.ErrSessionClosed
	}

	req, err := builder.Build(spec)
	if err != nil {
		return nil, retry.Signal{}, fmt.Errorf("%w: %v", errRequestBuild, err)
	}

	// Circuit breaker por host: fail-fast local sin tocar la red.
	if s.cb != nil && !s.cb.Allow(req.URL.Host) {
		return nil, retry.Signal{
			Method:       req.Method,
			BodyComplete: true,
			NetErr:       parametros.ErrCircuitOpen,
		}, fmt.Errorf("%w: %s", parametros.ErrCircuitOpen, req.URL.Host)
	}

	// Rate limit global: techo total del pool contra el proxy/
	// proveedor. Se consume ANTES del lÃ­mite por host (el recurso
	// escaso es el proxy, no el destino). La clave "*" es Ãºnica.
	if err := s.globalLimiter.Wait(ctx, "*"); err != nil {
		return nil, retry.Signal{
			NetErr:       err,
			Method:       req.Method,
			BodyComplete: true,
		}, err
	}

	// Rate limit por host: cada intento consume un token. La espera
	// respeta ctx y nunca se clasifica como error de red reintentable.
	if err := s.rateLimiter.Wait(ctx, req.URL.Host); err != nil {
		return nil, retry.Signal{
			NetErr:       err,
			Method:       req.Method,
			BodyComplete: true,
		}, err
	}

	sentBytes := estimateRequestBytes(req, len(spec.Body))

	reqCtx := ctx
	if spec.FollowRedirects != nil {
		reqCtx = contextWithFollowRedirects(reqCtx, *spec.FollowRedirects)
	}

	start := time.Now()
	resp, err := client.Do(req.WithContext(reqCtx))
	elapsed := time.Since(start)

	if err != nil {
		if s.debug.Load() {
			s.debugLog(spec, req, nil, err)
		}
		s.latency.Record(req.URL.Host, elapsed)
		if s.cb != nil {
			s.cb.Record(req.URL.Host, true)
		}
		return nil, retry.Signal{
			NetErr:       err,
			Method:       req.Method,
			Headers:      nil,
			BodySample:   nil,
			BodyComplete: true,
		}, err
	}
	defer resp.Body.Close()

	// Leer body con lÃ­mite.
	limit := s.cfg.Transport.MaxResponseBodyBytes
	if spec.MaxResponseBytes > 0 {
		limit = spec.MaxResponseBytes
	}
	if limit <= 0 {
		limit = 4 * 1024 * 1024
	}
	poolBuf, body, truncated, readErr := readResponseBody(resp, limit)
	if readErr != nil {
		if poolBuf != nil {
			parametros.PutBuffer(poolBuf)
		}
		s.latency.Record(req.URL.Host, elapsed)
		if s.cb != nil {
			s.cb.Record(req.URL.Host, true)
		}
		if s.debug.Load() {
			s.debugLog(spec, req, &Result{StatusCode: resp.StatusCode, Header: resp.Header.Clone()}, readErr)
		}
		return nil, retry.Signal{
			StatusCode:    resp.StatusCode,
			NetErr:        readErr,
			Method:        req.Method,
			Headers:       resp.Header,
			BodySample:    body,
			BodyTruncated: truncated,
		}, readErr
	}

	// MÃ©tricas de bytes wire: request estimado + respuesta con headers.
	// Nota: el body recibido puede estar descomprimido en memoria
	// (gzip), asÃ­ que BytesReceived es una cota superior del wire real.
	recvWire := estimateResponseWireBytes(resp, len(body))
	s.bytesIn.Add(uint64(recvWire))
	s.bytesOut.Add(uint64(sentBytes))

	sig := retry.Signal{
		StatusCode:    resp.StatusCode,
		Method:        req.Method,
		Headers:       resp.Header,
		BodySample:    body,
		BodyComplete:  !truncated,
		BodyTruncated: truncated,
		RetryAfter:    parseRetryAfter(resp.Header.Get("Retry-After")),
	}

	// Latencia y circuit breaker: cualquier respuesta cuenta; solo
	// los fallos de infraestructura (transporte o 5xx) alimentan el
	// breaker â€” los 4xx son respuestas vÃ¡lidas del servidor.
	s.latency.Record(req.URL.Host, elapsed)
	if s.cb != nil {
		s.cb.Record(req.URL.Host, resp.StatusCode >= 500)
	}

	response := newResponseFromHTTP(resp, req, body, truncated, elapsed, limit)
	response.poolBuf = poolBuf
	result := &Result{
		StatusCode:    resp.StatusCode,
		Header:        resp.Header.Clone(),
		Body:          body,
		BodyBytes:     len(body),
		BytesSent:     sentBytes,
		BytesReceived: recvWire,
		Elapsed:       elapsed,
		Attempt:       attempt,
		Response:      response,
	}
	if s.debug.Load() {
		s.debugLog(spec, req, result, nil)
	}
	return result, sig, nil
}

// retryAction ajusta la acciÃ³n del engine segÃºn el Spec: con
// PreferSameIP, un fallo de transporte en el primer reintento usa
// Reconnect (misma IP) en vez de RotateProxy. Solo aplica cuando
// hubo error de transporte (err != nil): las respuestas HTTP
// (450, geo-block, challenge, 5xx) siempre rotan proxy.
func (s *Session) retryAction(dec retry.Decision, spec *Spec, execErr error, attempt int) retry.Action {
	if spec != nil && spec.PreferSameIP &&
		dec.Action == retry.ActionRotateProxy &&
		execErr != nil && attempt == 1 {
		return retry.ActionReconnect
	}
	return dec.Action
}

// applyAction ejecuta la transiciÃ³n de estado sugerida por el
// retry engine. Se llama FUERA del mutex de buildClient donde sea
// posible; RotateProxy/ResetStickyID toman su propio lock.
func (s *Session) applyAction(ctx context.Context, action retry.Action) error {
	switch action {
	case retry.ActionRotateProxy:
		return s.RotateProxy(ctx)
	case retry.ActionReconnect:
		return s.Reconnect()
	case retry.ActionRebuildIdentity:
		return s.RebuildIdentity()
	case retry.ActionWaitSameConn, retry.ActionWaitSameProxy, retry.ActionNone:
		return nil
	default:
		return nil
	}
}

// applyGeoCountry reescribe el tag de paÃ­s del username del proxy segÃºn
// el paÃ­s presente en ctx (Geo.WithCountry / progress.Line.Context).
// Solo reconstruye el transporte cuando el username cambia realmente;
// se invoca antes de cada intento para sobrevivir a RotateProxy.
// RestoreBaseProxy restaura el username original del proxy base (sin el
// Ãºltimo tag regional reescrito por applyGeoCountry) para evitar que una
// sesiÃ³n reutilizada conserve el paÃ­s del combo anterior cuando la siguiente
// lÃ­nea tiene paÃ­s desconocido (XX).
func (s *Session) RestoreBaseProxy() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proxy == nil || s.baseProxy == nil || s.proxy.User == s.baseProxy.User {
		return nil
	}
	s.proxy.User = s.baseProxy.User
	return s.buildClient()
}

// applyGeoCountry reescribe el tag regional del proxy activo a partir
// del paÃ­s en ctx (ej: Geo.WithCountry / Progress.WithCountryContext).
// Si el contexto no trae paÃ­s vÃ¡lido o Geo.ActiveApplyGeo estÃ¡ en false,
// deja la sesiÃ³n intacta.
func (s *Session) applyGeoCountry(ctx context.Context) error {
	if !s.geoEnabled || !Geo.ActiveApplyGeo {
		return nil
	}
	cc := strings.ToUpper(strings.TrimSpace(Geo.CountryFromContext(ctx)))
	if cc == "" || cc == "ANY" || cc == "ALL" || !Geo.IsValidISOCountry(cc) {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.proxy == nil || s.proxy.User == "" {
		return nil
	}

	var newUser string
	var ok bool
	if s.geoProvider.RegionTemplate != "" {
		// Con provider config: reescribe tag existente o lo agrega si falta.
		newUser = Geo.ApplyCountryToUsernameWithConfig(s.proxy.User, cc, s.geoProvider)
		ok = newUser != "" && newUser != s.proxy.User
	} else {
		// Sin provider config: solo reescribe tags regionales conocidos.
		newUser, ok = Geo.SetCountryInUsername(s.proxy.User, cc)
	}
	if !ok || newUser == s.proxy.User {
		return nil
	}

	s.proxy.User = newUser
	s.geoSwitches.Add(1)
	return s.buildClient()
}

// Stats devuelve una copia de las mÃ©tricas acumuladas.
// BytesIn/BytesOut son estimaciones wire e incluyen TODOS los
// intentos de retry; Ãºtiles para deltas por job en workers.Pool.
func (s *Session) Stats() SessionStats {
	return SessionStats{
		Requests:    s.requests.Load(),
		Errors:      s.errors.Load(),
		Successes:   s.successes.Load(),
		Retries:     s.retries.Load(),
		BytesIn:     s.bytesIn.Load(),
		BytesOut:    s.bytesOut.Load(),
		GeoSwitches: s.geoSwitches.Load(),
	}
}

// Jar expone el cookie jar de la sesiÃ³n.
func (s *Session) Jar() *Jar { return s.jar }

// Client expone el http.Client subyacente para casos avanzados.
// El caller NO debe retener respuestas sin cerrar su Body.
func (s *Session) Client() *http.Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.client
}

// CurrentProxy devuelve el proxy base actual (sin sticky aplicado).
func (s *Session) CurrentProxy() *Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proxy == nil {
		return nil
	}
	e := *s.proxy
	return &e
}

// ============================================================
// POOL INTERNO ROUND-ROBIN
// ============================================================

// roundRobinProxies es un ProxySource simple sobre una lista estÃ¡tica.
type roundRobinProxies struct {
	entries []Entry
	rr      atomic.Uint64
}

func newRoundRobinProxies(raw []string) (*roundRobinProxies, error) {
	entries := make([]Entry, 0, len(raw))
	for _, r := range raw {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		e, ok := parseEntry(r)
		if !ok || e.Host == "" {
			return nil, fmt.Errorf("proxy invÃ¡lido: %q", r)
		}
		entries = append(entries, e)
	}
	if len(entries) == 0 {
		return nil, errors.New("lista de proxies vacÃ­a")
	}
	return &roundRobinProxies{entries: entries}, nil
}

func (p *roundRobinProxies) acquire(ctx context.Context) (*ProxyLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := len(p.entries)
	var e Entry
	if n == 1 {
		e = p.entries[0]
	} else {
		e = p.entries[int(p.rr.Add(1)-1)%n]
	}
	return &ProxyLease{Entry: e}, nil
}

// ============================================================
// HELPERS
// ============================================================

// estimateRequestBytes aproxima el tamaÃ±o wire del request:
// request-line + Host + headers + body. No incluye framing TCP/TLS.
func estimateRequestBytes(req *http.Request, bodyLen int) int64 {
	if req == nil {
		return 0
	}
	size := int64(len(req.Method) + 1 + len(req.URL.RequestURI()) + 1 + len(req.Proto) + 4)
	size += int64(len(req.Host) + 4) // Host: <host>\r\n aprox
	for name, values := range req.Header {
		for _, v := range values {
			size += int64(len(name) + len(v) + 4)
		}
	}
	if req.ContentLength > 0 {
		size += req.ContentLength
	} else {
		size += int64(bodyLen)
	}
	return size
}

// estimateResponseWireBytes aproxima el tamaÃ±o wire de la respuesta:
// status-line + headers + body. El body puede ser la versiÃ³n
// descomprimida (mayor que el wire si el servidor enviÃ³ gzip), por lo
// que el resultado es una cota superior conservadora.
func estimateResponseWireBytes(resp *http.Response, bodyLen int) int64 {
	if resp == nil {
		return 0
	}
	proto := resp.Proto
	if proto == "" {
		proto = "HTTP/1.1"
	}
	size := int64(len(proto) + 1 + len(resp.Status) + 2)
	for name, values := range resp.Header {
		for _, v := range values {
			size += int64(len(name) + len(v) + 4)
		}
	}
	return size + int64(bodyLen)
}

// parseRetryAfter convierte Retry-After en duraciÃ³n. Soporta el
// formato de segundos (delay-seconds de RFC 7231); HTTP-date se
// ignora (raro en APIs JSON).
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	return 0
}
