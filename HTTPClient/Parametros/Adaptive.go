package parametros

import "time"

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
	// MaxAdaptiveSessions es el techo de sesiones concurrentes. Con
	// proxies residenciales, más de ~400 túneles simultáneos al mismo
	// gateway suele provocar Bad Gateway / throttling del proveedor.
	MaxAdaptiveSessions = 384

	// MinAdaptiveSessions evita pools microscópicos.
	MinAdaptiveSessions = 4

	// adaptiveSessionsDivisor: 1 sesión por cada N workers. Una sesión
	// ejecuta jobs SECUENCIALES (sus requests son dependientes), así que
	// no hace falta 1:1; 1:4 mantiene ~75% de workers en cola eficiente.
	adaptiveSessionsDivisor = 4

	// adaptiveRatePerSession: req/s global ≈ 0.5 × sesiones. Con
	// latencia de proxy de ~4-10s, las sesiones rara vez llegan a este
	// techo; el limiter actúa como protección anti-QUOTA_EXCEEDED.
	adaptiveRatePerSession = 0.5

	adaptiveMinGlobalRate  = 10.0
	adaptiveMaxGlobalRate  = 200.0
	adaptivePrewarmMinPool = 32 // EnablePreWarm automático desde aquí
)

// TuneForWorkers devuelve una copia de cfg ajustada para ejecutar
// `workers` jobs concurrentes. Si cfg es nil usa Default().
//
// Solo toca: Worker.PoolSize, Worker.MaxInFlight,
// Worker.RateLimitGlobalPerSec/Burst, Worker.RateLimitPerHost/Burst
// y Lifecycle.EnablePreWarm. Todo lo demás (timeouts, retry, proxy,
// cookies) se respeta para que el caller los configure después.
func TuneForWorkers(cfg *Config, workers int) *Config {
	if cfg == nil {
		cfg = Default()
	}
	out := cfg.Clone()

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
	// Una sesión ejecuta UN job a la vez (requests secuenciales), así
	// que MaxInFlight ≈ PoolSize. El excedente de workers espera en el
	// semáforo sin consumir sockets ni memoria.
	if out.Worker.MaxInFlight <= 0 {
		out.Worker.MaxInFlight = sessions
	}

	// --- Rate limit global (techo contra el proxy) ---
	if out.Worker.RateLimitGlobalPerSec <= 0 {
		g := float64(sessions) * adaptiveRatePerSession
		if g < adaptiveMinGlobalRate {
			g = adaptiveMinGlobalRate
		}
		if g > adaptiveMaxGlobalRate {
			g = adaptiveMaxGlobalRate
		}
		out.Worker.RateLimitGlobalPerSec = g
		if out.Worker.RateLimitGlobalBurst <= 0 {
			// Burst ≈ mitad de las sesiones: permite arranque rápido
			// sin habilitar ráfagas sostenidas sobre el proveedor.
			burst := sessions / 2
			if burst < 10 {
				burst = 10
			}
			out.Worker.RateLimitGlobalBurst = burst
		}
	}

	// --- Rate limit por host ---
	// El flujo típico toca pocos hosts; el global ya manda, pero el
	// per-host evita que UN solo host acapare todo el cupo global.
	if out.Worker.RateLimitPerHost <= 0 || out.Worker.RateLimitPerHost == Default().Worker.RateLimitPerHost {
		perHost := out.Worker.RateLimitGlobalPerSec / 2
		if perHost < 5 {
			perHost = 5
		}
		if perHost > 100 {
			perHost = 100
		}
		out.Worker.RateLimitPerHost = perHost
		if out.Worker.RateLimitBurst <= 0 {
			out.Worker.RateLimitBurst = 10
		}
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
