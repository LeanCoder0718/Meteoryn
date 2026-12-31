package parametros

import (
	"time"
)

// ============================================================
// ADAPTIVE — TUNING AUTOMÁTICO POR CONCURRENCIA
// ============================================================
//
// TuneForWorkers deriva una Config razonable a partir del número
// de workers (jobs concurrentes) objetivo. Pensado para flujos
// contra APIs a través de proxies residenciales donde:
//
//   - Cada Session = transporte + jar + stickyID propios (IP única).
//   - El cuello real es la latencia del proxy (3-12s), NO el ancho
//     de banda. Más sesiones ≠ más RPS lineal: hay un techo práctico
//     de conexiones concurrentes que el proveedor tolera.
//   - El rate limit global evita saturar al proveedor/VIX.
//
// Contrato: TuneForWorkers CLONA la config y sobreescribe los campos
// derivados de Worker/Lifecycle. Aplicar overrides manuales DESPUÉS
// de llamar a TuneForWorkers.
//
// Escalado (valores conservadores para proxy residencial):
//
//	workers    PoolSize (sesiones)   MaxInFlight   RateLimitGlobal
//	<= 40       workers               workers        ~workers*0.5
//	100         25                    25             ~12-20 req/s
//	1000        256 (cap)             256            128 req/s
//	5000        384 (cap duro)        384            192 req/s
//
// PoolSize nunca supera workers (no crear sesiones ociosas) ni el
// techo MaxAdaptiveSessions: con miles de workers el excedente hace
// cola en el semáforo de workers.Pool, que es backpressure barato.

const (
	// MaxAdaptiveSessions es el techo de sesiones concurrentes por defecto.
	// Suficiente para saturar gateways rápidos sin agotar puertos efímeros locales;
	// el caller puede fijar Worker.MaxInFlight después si necesita otro valor.
	MaxAdaptiveSessions = 512

	// MinAdaptiveSessions evita pools microscópicos.
	MinAdaptiveSessions = 4

	// adaptiveSessionsDivisor: 1 sesión por cada N workers.
	adaptiveSessionsDivisor = 4

	adaptivePrewarmMinPool = 32 // EnablePreWarm automático desde aquí
)

// TuneForWorkers devuelve una copia de cfg ajustada para ejecutar
// `workers` jobs concurrentes aprovechando al máximo la velocidad del proxy.
// Si cfg es nil usa Default().
//
// No impone techos artificiales de RPS (RateLimitGlobalPerSec / RateLimitPerHost
// permanecen en 0 salvo que el caller los haya fijado explícitamente) para que
// AutoThrottle y la latencia real del proxy regulen el throughput máximo.
func TuneForWorkers(cfg *Config, workers int, debug bool) *Config {
	if cfg == nil {
		cfg = Default()
	}
	out := cfg.Clone()
	out.Debug = debug
	if workers <= 0 {
		workers = 1
	}

	// --- Sesiones ---
	sessions := workers / adaptiveSessionsDivisor
	if sessions < MinAdaptiveSessions {
		sessions = MinAdaptiveSessions
	}
	if sessions > MaxAdaptiveSessions {
		sessions = MaxAdaptiveSessions
	}
	if sessions > workers {
		sessions = workers
	}
	out.Worker.PoolSize = sessions

	// --- Concurrencia real ---
	if out.Worker.MaxInFlight <= 0 {
		out.Worker.MaxInFlight = sessions
	}

	// --- PreWarm: evita stampede de creación de sesiones en pools grandes ---
	if sessions >= adaptivePrewarmMinPool {
		out.Lifecycle.EnablePreWarm = true
	}

	// --- Timeouts sanos para proxy residencial ---
	TuneTimeouts(out)

	return out
}

// AdaptiveSummary describe lo que TuneForWorkers decidió, útil para
// logging al arrancar.
type AdaptiveSummary struct {
	Workers           int
	PoolSize          int
	MaxInFlight       int
	GlobalRatePerSec  float64
	PerHostRatePerSec float64
	PreWarm           bool
}

// Summarize devuelve un resumen legible de la config tunada.
func Summarize(cfg *Config, workers int) AdaptiveSummary {
	if cfg == nil {
		return AdaptiveSummary{Workers: workers}
	}
	return AdaptiveSummary{
		Workers:           workers,
		PoolSize:          cfg.Worker.PoolSize,
		MaxInFlight:       cfg.Worker.MaxInFlight,
		GlobalRatePerSec:  cfg.Worker.RateLimitGlobalPerSec,
		PerHostRatePerSec: cfg.Worker.RateLimitPerHost,
		PreWarm:           cfg.Lifecycle.EnablePreWarm,
	}
}

// TuneTimeouts ajusta los timeouts al perfil de proxy residencial:
// RequestTimeout por intento nunca debería superar ~45s; si tarda más
// es un proxy malo y conviene rotar, no esperar.
func TuneTimeouts(cfg *Config) {
	if cfg == nil {
		return
	}
	if cfg.Transport.RequestTimeout > 45*time.Second {
		cfg.Transport.RequestTimeout = 45 * time.Second
	}
	if cfg.Transport.DialTimeout > 20*time.Second {
		cfg.Transport.DialTimeout = 20 * time.Second
	}
}
