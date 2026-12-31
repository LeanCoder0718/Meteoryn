package parametros

import (
	retry "github.com/LeanCoder0718/Meteoryn/HTTPClient/Retry"
	"fmt"
	"time"
)

// ProxyMode define cÃ³mo el proveedor asigna IP de salida.
type ProxyMode int

const (
	// ModeRotating: cada nueva conexiÃ³n TCP puede traer IP distinta.
	// TÃ­pico de gateways "rotating residential" sin sticky.
	ModeRotating ProxyMode = iota
	// ModeSticky: se inyecta session-id en el username; el proveedor
	// pinnea la misma IP de salida mientras el id no cambie (TTL vendor).
	ModeSticky
)

type ProxyConfig struct {
	Enabled                 bool
	Sticky                  bool
	StickySessionLength     int
	ProxyType               string
	Mode                    ProxyMode
	AffinityMaxConnsPerHost int
}

// ConnectionMode define cÃ³mo la sesiÃ³n obtiene sus conexiones TCP/TLS.
type ConnectionMode int

const (
	// ConnReuse mantiene keep-alive: las peticiones de la sesiÃ³n
	// reutilizan conexiones del pool del transporte (default).
	ConnReuse ConnectionMode = iota
	// ConnFresh fuerza una conexiÃ³n TCP+TLS completamente nueva por
	// peticiÃ³n (DisableKeepAlives). Ãštil para proxies rotativos donde
	// cada request debe salir por una IP distinta.
	ConnFresh
)

// HTTPVersion identifica formalmente la versiÃ³n del protocolo resuelta.
type HTTPVersion string

const (
	HTTPVersion11 HTTPVersion = "HTTP/1.1"
	HTTPVersion2  HTTPVersion = "HTTP/2"
	HTTPVersion3  HTTPVersion = "HTTP/3"
)

type Protocol string

const (
	ProtocolHTTP1       Protocol = "http1"
	ProtocolHTTP2       Protocol = "http2"
	ProtocolHTTP3       Protocol = "http3"
	ProtocolHTTP3Racing Protocol = "http3_racing"
	ProtocolAuto        Protocol = "auto"
)

// HTTPConfig centraliza la configuraciÃ³n de versiones y capacidades HTTP (HTTP/1.1, HTTP/2, HTTP/3).
// Por diseÃ±o arquitectÃ³nico:
//   - EnableHTTP2=false, EnableHTTP3=false -> HTTP/1.1 (Comportamiento predeterminado)
//   - EnableHTTP2=true,  EnableHTTP3=false -> HTTP/2
//   - EnableHTTP3=true -> NO soportado: net/http stdlib no implementa QUIC;
//     Config.Validate() lo rechaza con ErrInvalidConfig (fail fast).
//     EnableHTTP3/Protocol Racing se conservan en la API por
//     compatibilidad pero no producen un transporte funcional.
type HTTPConfig struct {
	EnableHTTP1 bool `json:"enable_http1" yaml:"enable_http1"`
	EnableHTTP2 bool `json:"enable_http2" yaml:"enable_http2"`
	EnableHTTP3 bool `json:"enable_http3" yaml:"enable_http3"`
}

// ResolveHTTPVersion es la ÃšNICA fuente de verdad para resolver la versiÃ³n de protocolo HTTP
// a partir de la configuraciÃ³n provista. Evita condicionales dispersos por el cÃ³digo.
func ResolveHTTPVersion(cfg HTTPConfig) (HTTPVersion, Protocol, error) {
	if cfg.EnableHTTP3 && cfg.EnableHTTP2 {
		// Protocol Racing: intenta QUIC/UDP (HTTP/3) y conmuta a HTTP/2 sobre TLS ALPN si UDP no estÃ¡ disponible
		return HTTPVersion3, ProtocolHTTP3Racing, nil
	}
	if cfg.EnableHTTP3 {
		return HTTPVersion3, ProtocolHTTP3, nil
	}
	if cfg.EnableHTTP2 {
		return HTTPVersion2, ProtocolHTTP2, nil
	}
	// Comportamiento predeterminado: HTTP/1.1
	return HTTPVersion11, ProtocolHTTP1, nil
}

type Config struct {
	HTTP      HTTPConfig
	Cookie    CookieConfig
	Retry     retry.RetryConfig
	Proxy     ProxyConfig
	Transport TransportConfig
	Browser   BrowserConfig
	Worker    WorkerConfig
	Lifecycle LifecycleConfig
	Debug     bool
}

type CookieConfig struct {
	RejectPublicSuffixes bool
	MaxCookiesPerDomain  int
	// DisableHostOnly, si es true, comparte cookies sin 'Domain' con
	// todos los subdominios. ADVERTENCIA (hallazgo de auditorÃ­a): esto
	// REINTRODUCE la vulnerabilidad de fuga de cookies entre subdominios
	// que Jar.go corrigiÃ³ explÃ­citamente. Ãšsalo solo si conoces el
	// trade-off; por eso el default es false.
	DisableHostOnly bool
	// ShareCookiesAcrossSubdomains controla el scope host-only.
	// false (RFC segura): una cookie sin Domain solo se envÃ­a al host exacto.
	// true (legacy eTLD+1): permite compartirla entre subdominios del mismo eTLD+1.
	ShareCookiesAcrossSubdomains bool
}

type TransportConfig struct {
	TLSVersion             TLSVersion     // TLSAuto (default), TLS12 o TLS13
	ConnectionMode         ConnectionMode // ConnReuse (default) o ConnFresh
	InsecureSkipVerify     bool           // false por defecto: valida certificados TLS contra CAs raÃ­z
	MaxResponseBodyBytes   int64
	RequestTimeout         time.Duration
	DialTimeout            time.Duration
	KeepAlive              time.Duration
	IdleConnTimeout        time.Duration
	DisableKeepAlives      bool
	MaxIdleConns           int
	MaxIdleConnsPerHost    int
	MaxConnsPerHost        int
	DisableCompression     bool
	WriteBufferSize        int
	ReadBufferSize         int
	MaxResponseHeaderBytes int64
	// TLSHandshakeTimeout acota el handshake TLS por conexiÃ³n.
	// 0 = 10s (default en Default()); negativo = invÃ¡lido.
	TLSHandshakeTimeout time.Duration
}

type BrowserConfig struct {
	FollowRedirects     bool
	AllowedSessionHosts []string
	EnableSessionID     bool // false por defecto: no inyecta x-session-id a menos que se active
}

type WorkerConfig struct {
	RateLimitPerHost float64
	RateLimitBurst   int
	// RateLimitGlobalPerSec limita la tasa TOTAL de peticiones del
	// pool sin importar el host destino (techo contra el proxy/proveedor).
	// 0 = desactivado. Solo workers.Pool lo comparte entre sesiones;
	// una Session suelta con este valor crea su propio limiter.
	RateLimitGlobalPerSec float64
	RateLimitGlobalBurst  int
	PoolSize              int
	MaxRequestsPerSession int // 0 = infinito
	MaxInFlight           int // 0 = auto (PoolSize*4 en workers.Pool)

	// CircuitBreakerFailures: fallos consecutivos (transporte o 5xx)
	// por host antes de abrir el circuito y fallar rÃ¡pido durante
	// CircuitBreakerCooldown. 0 = desactivado. Solo workers.Pool lo
	// comparte entre sesiones; una Session suelta sin breaker no
	// registra nada.
	CircuitBreakerFailures int
	CircuitBreakerCooldown time.Duration

	// AutoThrottle: workers.Pool reduce dinÃ¡micamente MaxInFlight
	// cuando la tasa de errores recientes supera un umbral y la
	// recupera cuando mejora. Evita martillar un proxy moribundo.
	AutoThrottle bool
}

type LifecycleConfig struct {
	MaxRequestsPerSession uint64        // Peticiones mÃ¡ximas por sesiÃ³n (ej. 30)
	MaxSessionAge         time.Duration // Edad mÃ¡xima por sesiÃ³n (ej. 3m)
	MaxConsecutiveErrors  uint32        // Errores consecutivos tolerados antes de rotar (ej. 2)
	EnablePreWarm         bool          // Pre-calentar sesiÃ³n de reemplazo en background
	AutoResetOnRelease    bool          // Limpia cookies y estado entre combos al liberar la sesiÃ³n
	RotateIdentityOnReset bool          // Rota fingerprint/dispositivo en cada reset de combo
}

// TLSVersion define la versiÃ³n de TLS forzada o permitida en la conexiÃ³n.
type TLSVersion string

const (
	// TLSAuto negocia TLS 1.3 / 1.2 automÃ¡ticamente segÃºn el perfil del cliente y el servidor (Default de Universal).
	TLSAuto TLSVersion = "auto"

	// TLS12 fuerza el uso estricto y exclusivo de TLS 1.2 (0x0303), desactivando TLS 1.3.
	TLS12 TLSVersion = "1.2"

	// TLS13 fuerza el uso estricto y exclusivo de TLS 1.3 (0x0304).
	TLS13 TLSVersion = "1.3"
)

func Default() *Config {
	return &Config{
		HTTP: HTTPConfig{
			EnableHTTP1: true,
			EnableHTTP2: false, // HTTP/1.1 por defecto alineado con perfiles de navegador modernos
			EnableHTTP3: false,
		},
		Cookie: CookieConfig{
			RejectPublicSuffixes:         true,
			MaxCookiesPerDomain:          180,
			DisableHostOnly:              false,
			ShareCookiesAcrossSubdomains: false,
		},
		Retry: retry.RetryConfig{
			MaxRetries:   1,
			MaxAttempts:  2, // 1 intento inicial + 1 reintento: evita multiplicar trÃ¡fico por proxy
			WaitMin:      150 * time.Millisecond,
			WaitMax:      2 * time.Second,
			JitterFactor: 0.2,
		},
		Proxy: ProxyConfig{
			Enabled:                 false,
			ProxyType:               "http",
			Mode:                    ModeRotating,
			Sticky:                  false,
			AffinityMaxConnsPerHost: 0,
		},
		Transport: TransportConfig{
			RequestTimeout:         60 * time.Second,
			DialTimeout:            15 * time.Second,
			IdleConnTimeout:        90 * time.Second,
			KeepAlive:              60 * time.Second,
			ReadBufferSize:         4096,
			WriteBufferSize:        4096,
			MaxIdleConns:           256,
			MaxIdleConnsPerHost:    16,
			MaxConnsPerHost:        0,
			DisableKeepAlives:      false,
			DisableCompression:     false,
			MaxResponseHeaderBytes: 1 << 20, // 1MB
			MaxResponseBodyBytes:   256 * 1024,
			TLSHandshakeTimeout:    10 * time.Second,
		},
		Browser: BrowserConfig{
			FollowRedirects: false, // evita descargar redirecciones inesperadas sobre el proxy
		},
		Worker: WorkerConfig{
			RateLimitPerHost:       0, // sin techo artificial; AutoThrottle y CircuitBreaker regulan la carga
			RateLimitBurst:         20,
			RateLimitGlobalPerSec:  0,
			PoolSize:               10,
			MaxRequestsPerSession:  200,
			CircuitBreakerFailures: 5,
			CircuitBreakerCooldown: 30 * time.Second,
			AutoThrottle:           true,
		},
		Lifecycle: LifecycleConfig{
			MaxRequestsPerSession: 200,
			MaxSessionAge:         5 * time.Minute,
			MaxConsecutiveErrors:  3,
			EnablePreWarm:         true,
			AutoResetOnRelease:    true,
			RotateIdentityOnReset: false, // conserva Keep-Alive y TLS mientras limpia el Jar entre combos
		},
	}
}

// DefaultProtocolRacing retorna una configuraciÃ³n con HTTP/3 y fallback a HTTP/2.
// DEPRECATED: net/http stdlib no soporta QUIC â€” la config resultante
// falla Config.Validate(). Conservada solo por compatibilidad de API.
func DefaultProtocolRacing() *Config {
	cfg := Default()
	cfg.HTTP.EnableHTTP2 = true
	cfg.HTTP.EnableHTTP3 = true
	return cfg
}

// Validate hace Fail Fast sobre configuraciones inconsistentes que antes
// pasaban silenciosamente (el Validate original era un no-op total).
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("config: config es nil")
	}
	if c.HTTP.EnableHTTP3 {
		// net/http stdlib no implementa QUIC/HTTP3: la config serÃ­a
		// mentira silenciosa. Fail fast en vez de degradar.
		return fmt.Errorf("config: HTTP.EnableHTTP3 no soportado (stdlib sin QUIC); usa EnableHTTP2 o HTTP/1.1: %w", ErrInvalidConfig)
	}
	switch c.Transport.TLSVersion {
	case "", TLSAuto, TLS12, TLS13:
	default:
		return fmt.Errorf("config: Transport.TLSVersion invÃ¡lido %q", c.Transport.TLSVersion)
	}
	if c.Worker.PoolSize <= 0 {
		return fmt.Errorf("config: Worker.PoolSize debe ser > 0, got %d", c.Worker.PoolSize)
	}
	if c.Transport.RequestTimeout <= 0 {
		return fmt.Errorf("config: Transport.RequestTimeout debe ser > 0")
	}
	if c.Transport.DialTimeout <= 0 {
		return fmt.Errorf("config: Transport.DialTimeout debe ser > 0")
	}
	if c.Transport.KeepAlive < 0 {
		return fmt.Errorf("config: Transport.KeepAlive no puede ser negativo")
	}
	if c.Transport.IdleConnTimeout < 0 {
		return fmt.Errorf("config: Transport.IdleConnTimeout no puede ser negativo")
	}
	if c.Transport.MaxIdleConns < 0 {
		return fmt.Errorf("config: Transport.MaxIdleConns no puede ser negativo")
	}
	if c.Transport.MaxIdleConnsPerHost < 0 {
		return fmt.Errorf("config: Transport.MaxIdleConnsPerHost no puede ser negativo")
	}
	if c.Transport.MaxConnsPerHost < 0 {
		return fmt.Errorf("config: Transport.MaxConnsPerHost no puede ser negativo")
	}
	if c.Transport.MaxResponseBodyBytes < 0 {
		return fmt.Errorf("config: Transport.MaxResponseBodyBytes no puede ser negativo")
	}
	if c.Transport.MaxResponseHeaderBytes < 0 {
		return fmt.Errorf("config: Transport.MaxResponseHeaderBytes no puede ser negativo")
	}
	if c.Transport.TLSHandshakeTimeout < 0 {
		return fmt.Errorf("config: Transport.TLSHandshakeTimeout no puede ser negativo")
	}
	if c.Proxy.StickySessionLength < 0 {
		return fmt.Errorf("config: Proxy.StickySessionLength no puede ser negativo")
	}
	if c.Retry.MaxAttempts < 0 {
		return fmt.Errorf("config: Retry.MaxAttempts no puede ser negativo (%d): %w", c.Retry.MaxAttempts, ErrInvalidConfig)
	}
	if c.Retry.MaxRetries < 0 {
		return fmt.Errorf("config: Retry.MaxRetries no puede ser negativo (%d): %w", c.Retry.MaxRetries, ErrInvalidConfig)
	}
	if c.Retry.WaitMin < 0 || c.Retry.WaitMax < 0 {
		return fmt.Errorf("config: Retry.WaitMin y Retry.WaitMax no pueden ser negativos")
	}
	if c.Retry.JitterFactor < 0 || c.Retry.JitterFactor > 1 {
		return fmt.Errorf("config: Retry.JitterFactor debe estar en [0, 1]")
	}
	if c.Retry.WaitMin > c.Retry.WaitMax && c.Retry.WaitMax > 0 {
		return fmt.Errorf("config: Retry.WaitMin no puede ser mayor que WaitMax")
	}
	if c.Worker.RateLimitPerHost < 0 {
		return fmt.Errorf("config: Worker.RateLimitPerHost no puede ser negativo")
	}
	if c.Worker.RateLimitBurst < 0 {
		return fmt.Errorf("config: Worker.RateLimitBurst no puede ser negativo")
	}
	if c.Worker.RateLimitGlobalPerSec < 0 {
		return fmt.Errorf("config: Worker.RateLimitGlobalPerSec no puede ser negativo")
	}
	if c.Worker.RateLimitGlobalBurst < 0 {
		return fmt.Errorf("config: Worker.RateLimitGlobalBurst no puede ser negativo")
	}
	if c.Worker.MaxInFlight < 0 {
		return fmt.Errorf("config: Worker.MaxInFlight no puede ser negativo")
	}
	if c.Worker.CircuitBreakerFailures < 0 {
		return fmt.Errorf("config: Worker.CircuitBreakerFailures no puede ser negativo")
	}
	return nil
}

func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	clone := *c
	if len(c.Browser.AllowedSessionHosts) > 0 {
		clone.Browser.AllowedSessionHosts = append([]string{}, c.Browser.AllowedSessionHosts...)
	}

	return &clone
}
