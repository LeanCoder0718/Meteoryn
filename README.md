# Meteoryn

Stack HTTP concurrente para Go, construido sobre `net/http` puro. Diseñado para ejecutar **miles de requests concurrentes** a través de **proxies residenciales con sticky sessions**, con reintentos inteligentes, aislamiento total de sesiones (cookies, fingerprint, IP) y observabilidad completa.

```
main.go (ejemplo: flujo VIX)
   └── workers.Pool            ← concurrencia global + auto-throttle
        └── LifecycleManager   ← pool de sesiones con salud/rotación
             └── Session       ← transporte + jar + proxy + builder + retry
                  ├── Parametros/  ← Config, layouts, errores, adaptive tuning
                  ├── Retry/       ← motor de clasificación y backoff
                  ├── Geo/         ← geo-routing de proxies, ULP, scheduler
                  └── Types/       ← builder multipart/form-data
```

---

## Requisitos

- **Go 1.26+**
- Dependencias (en `go.mod`): `github.com/fatih/color`, `github.com/google/uuid`, `golang.org/x/net`

```bash
go mod download
```

---

## Nivel 1 — Request más simple posible

Una `Session` es una identidad HTTP completa y aislada: su propio `http.Client`, `http.Transport` (pool de sockets), cookie jar, proxy y fingerprint de navegador.

```go
package main

import (
	"context"
	"fmt"

	httpclient "RABBIT/HTTPClient"
	parametros "RABBIT/HTTPClient/Parametros"
)

func main() {
	s, err := httpclient.NewSession(parametros.Default())
	if err != nil {
		panic(err)
	}
	defer s.Close()

	res, err := s.Do(context.Background(), httpclient.Spec{
		Method: "GET",
		URL:    "https://httpbin.org/get",
	})
	if err != nil {
		panic(err)
	}
	defer res.Release() // OBLIGATORIO: devuelve el buffer al pool

	fmt.Println(res.StatusCode, string(res.Body))
}
```

**Reglas de oro:**

- `res.Release()` siempre que termines con un `*Result` — el body vive en un buffer pooled.
- `s.Close()` al destruir la sesión — libera transporte y conexiones.
- `Spec.Kind` elige el layout de headers de navegador (`KindDocument`, `KindXHR`, `KindNavigate`, `KindRaw`).

---

## Nivel 2 — Session con opciones

`NewSession` acepta `SessionOption`s. Las más usadas:

```go
s, err := httpclient.NewSession(cfg,
	// Proxy estático (formato clásico o URL)
	httpclient.WithProxyRaw("host:8080:user:pass"),
	// o pool round-robin de proxies
	// httpclient.WithProxies([]string{"h1:1:u:p", "h2:2:u:p"}),
	// o fuente dinámica (p.ej. adapter sobre geo.ProxyManager)
	// httpclient.WithProxySource(mySource),

	// Modo de conexión: ConnReuse (keep-alive, default) o ConnFresh
	// (TCP+TLS nuevo por request — útil con proxies rotativos).
	httpclient.WithConnectionMode(parametros.ConnReuse),

	// Identidad de navegador fija
	httpclient.WithIdentity(httpclient.DefaultIdentity()),
	// o pool de identidades (rota UA/sec-ch-ua/layouts por sesión)
	httpclient.WithIdentityPool(httpclient.NewIdentityPool()),
	// o layout set alternativo (ChromeLayoutSet / FirefoxLayoutSet)
	// httpclient.WithLayoutSet(parametros.FirefoxLayoutSet),

	// Sticky session: token inyectado en el username del proxy
	// (configurado vía cfg.Proxy.Mode = parametros.ModeSticky)
	httpclient.WithStickyID("mi-session-id"),

	// Warm-up: HEAD en background al crear la sesión para calentar
	// DNS/TCP/TLS antes del primer request real.
	httpclient.WithWarmupURL("https://example.com/"),

	// Debug: log detallado visual o JSON-lines por intento
	httpclient.WithDebug(true),
	httpclient.WithDebugJSON(true),
)
```

### Spec — la unidad de request

```go
type Spec struct {
	Method      string              // GET, POST...
	URL         string
	Body        []byte              // body crudo
	Headers     map[string][]string // headers extra (sobreescriben el layout)
	Kind        parametros.RequestKind
	Referer     string
	MaxAttempts int                 // override de reintentos para ESTE spec
	PreferSameIP bool               // 1er fallo de transporte → Reconnect
	                              // (misma IP) en vez de RotateProxy
}
```

### Métodos útiles de Session

```go
s.Do(ctx, spec)                 // request con reintentos automáticos
s.DoBatch(ctx, []Spec{...})     // N specs en la misma sesión (ver Pool)
s.Stats()                       // SessionStats{Requests, Errors, Retries, BytesIn/Out...}
s.Jar()                         // *Jar — cookies (SetCookies/Cookies/Clear/Len)
s.Client()                      // *http.Client subyacente (avanzado)
s.CurrentProxy()                // *Entry — proxy base actual
s.StickyID()                    // string — id de sesión lógica
s.Reconnect()                   // nuevos sockets, misma IP/sesión
s.RotateProxy(ctx)              // libera lease y toma otro proxy + nuevo sticky
s.ResetStickyID()               // regenera stickyID + reconexión
s.RebuildIdentity()             // nueva huella completa (identity+jar+sticky)
s.CloseIdleConnections()        // libera sockets idle sin cerrar la sesión
s.SetDebug(bool) / s.Debug()
s.SetDebugJSON(bool) / s.DebugJSON()
s.Close()                       // destrucción permanente
```

---

## Nivel 3 — LifecycleManager: pool de sesiones con salud

Para producción no crees sesiones a mano: `LifecycleManager` mantiene un pool de `SessionHandle` reutilizables con rotación por edad, número de requests y errores consecutivos.

```go
mgr, err := httpclient.NewLifecycleManager(cfg, poolSize, sessionOpts...)

h, err := mgr.Acquire(ctx)      // sesión sana (reuso o nueva)
res, err := h.Session.Do(ctx, spec)
mgr.Release(h, execErr)         // devuelve al pool o la retira si insana

mgr.FlushSessions()             // purga sesiones en espera → fuerza recreación
mgr.Stats()                     // created, reused, retired, prewarmed
mgr.PoolLen()                   // sesiones sanas en espera
mgr.Close()                     // cierra TODO (sesiones + drain worker)
```

**Política de salud** (`cfg.Lifecycle`):

| Campo | Efecto |
|---|---|
| `MaxRequestsPerSession` | requests máximas antes de rotar (0 = ∞) |
| `MaxSessionAge` | edad máxima antes de rotar |
| `MaxConsecutiveErrors` | errores seguidos antes de destruir |
| `EnablePreWarm` | crea sesión de reemplazo en background al retirar una |
| `AutoResetOnRelease` | limpia cookies al liberar (default true) |
| `RotateIdentityOnReset` | además rota la huella completa (UA+layouts+sticky) |

Las sesiones insanas van a una **drainQueue** que las cierra de forma asíncrona — nunca bloquea al worker que la descartó.

---

## Nivel 4 — workers.Pool: concurrencia real

`workers.Pool` es la pieza de producción: limita la concurrencia global (backpressure real con context), reparte sesiones sanas y agrega métricas.

```go
pool, err := workers.New(cfg, workers.PoolOptions{MaxInFlight: 0}, sessionOpts...)
defer pool.Close()

// 1 request por llamada
res, err := pool.Do(ctx, spec)

// Job arbitrario con UNA sesión (varios s.Do comparten cookies/IP)
res, err := pool.Run(ctx, func(ctx context.Context, s *httpclient.Session) (*httpclient.Result, error) {
	r1, err := s.Do(ctx, spec1)   // misma sesión que...
	r2, err := s.Do(ctx, spec2)   // ...este segundo request
	return r2, err
})

// N specs en una sola sesión (un solo acquire/release)
results, err := pool.DoBatch(ctx, []httpclient.Spec{spec1, spec2, spec3})
```

### Auto-throttle

Con `cfg.Worker.AutoThrottle=true` (default), el pool evalúa cada 2s la **tasa de errores de transporte** (no errores de app) y ajusta el límite dinámico de concurrencia:

- `>40%` errores → `-25%` concurrencia (suelo 4)
- `<5%` errores → `+10%` recuperación hacia `MaxInFlight`

### Métricas

```go
m := pool.GetDetailedMetrics() // struct HTTPDetailedMetrics completo
m.InFlightLimit                // límite dinámico actual
m.RPS, m.ThroughputSentMBps    // throughput

created, reused, retired, _ := pool.Lifecycle().Stats()

pool.InFlight()        // requests en vuelo ahora
pool.Capacity()        // MaxInFlight configurado
pool.InFlightLimit()   // límite dinámico actual
pool.CircuitBreaker()  // *HostCircuitBreaker (nil si off)
pool.LatencyTracker()  // *LatencyTracker → Percentiles(host)

jsonBytes, _ := pool.MetricsJSON() // JSON completo + latencias por host
```

### Retry budget por job

Limita los reintentos **totales** de un flujo multi-request (evita cascadas cuando el fallo es sistémico):

```go
jobCtx := httpclient.WithRetryBudget(ctx, httpclient.NewRetryBudget(6))
// todos los s.Do dentro de jobCtx comparten el contador
```

---

## Nivel 5 — Configuración completa (`parametros.Config`)

```go
cfg := parametros.Default()
```

### `cfg.HTTP`

| Campo | Default | Notas |
|---|---|---|
| `EnableHTTP1` | — | siempre disponible |
| `EnableHTTP2` | `false` | activa `ForceAttemptHTTP2` |
| `EnableHTTP3` | `false` | **rechazado por `Validate()`** — stdlib no hace QUIC |

### `cfg.Transport`

| Campo | Default | Notas |
|---|---|---|
| `RequestTimeout` | 60s | timeout TOTAL del cliente |
| `ResponseHeaderTimeout` | = RequestTimeout | |
| `DialTimeout` | 15s | TCP connect |
| `TLSHandshakeTimeout` | 10s | 0 = 10s, negativo = error |
| `KeepAlive` | 60s | TCP keep-alive del dialer |
| `IdleConnTimeout` | 45s | sockets idle antes de cerrarse |
| `ConnectionMode` | `ConnReuse` | `ConnFresh` = sin keep-alive |
| `TLSVersion` | `TLSAuto` | `TLS12`, `TLS13` para fijar |
| `InsecureSkipVerify` | `false` | ⚠️ solo si lo necesitas |
| `MaxResponseBodyBytes` | 4MB | límite de body leído |
| `MaxResponseHeaderBytes` | 1MB | rechazado por el transport si excede |
| `DisableKeepAlives` | `false` | idem ConnFresh |
| `DisableCompression` | `false` | desactiva gzip automático |
| `MaxIdleConns` / `MaxIdleConnsPerHost` | 256 / 8 | pool de sockets por transporte |
| `MaxConnsPerHost` | 0 | 0 = sin límite |

### `cfg.Cookie`

| Campo | Default | Notas |
|---|---|---|
| `RejectPublicSuffixes` | `true` | no acepta `Domain=com` |
| `MaxCookiesPerDomain` | 180 | evicción LRU al superar |
| `ShareCookiesAcrossSubdomains` | `false` | `true` = modo legacy eTLD+1 |
| `DisableHostOnly` | `false` | ⚠️ `true` reintroduce fuga entre subdominios |

### `cfg.Retry` (`retry.RetryConfig`)

```go
type RetryConfig struct {
	MaxAttempts         int           // total de intentos (default 4)
	MaxRetries          int           // alternativa: MaxRetries+1 intentos
	WaitMin             time.Duration // backoff base (1s)
	WaitMax             time.Duration // backoff techo (5s)
	JitterFactor        float64       // jitter ±20%
	RetryStatusCodes    []int         // códigos extra a reintentar (ej. 450)
	BodyMatch           []string      // substrings que fuerzan retry en 2xx
	BodyMatchIgnoreCase bool
}
```

### `cfg.Proxy`

```go
type ProxyConfig struct {
	Enabled                 bool
	ProxyType               string    // "http", "https", "socks5"
	Mode                    ProxyMode // ModeRotating | ModeSticky
	Sticky                  bool
	StickySessionLength     int       // chars del token -session-XXXXXX
	AffinityMaxConnsPerHost int
}
```

### `cfg.Worker`

| Campo | Default | Notas |
|---|---|---|
| `PoolSize` | 10 | sesiones del lifecycle |
| `MaxInFlight` | 0 | 0 = `PoolSize*4` (o tuned) |
| `RateLimitPerHost` | 100 | req/s por host destino |
| `RateLimitBurst` | 20 | ráfaga inicial del bucket |
| `RateLimitGlobalPerSec` | 0 | req/s TOTAL del pool (0 = off) |
| `RateLimitGlobalBurst` | 0 | |
| `MaxRequestsPerSession` | 10 | hint para adaptive |
| `CircuitBreakerFailures` | 5 | fallos consecutivos → circuito abierto |
| `CircuitBreakerCooldown` | 30s | tiempo fail-fast antes de half-open |
| `AutoThrottle` | `true` | límite dinámico por tasa de errores |

### `cfg.Lifecycle` — ver tabla del Nivel 3.

### `cfg.Debug` — activa el log detallado (equivale a `WithDebug(true)`).

### Tuning automático

```go
cfg := parametros.TuneForWorkers(parametros.Default(), 500)
// Deriva PoolSize/MaxInFlight/rate limits/timeouts del nº de workers.
// Luego puedes sobreescribir campos manualmente.
sum := parametros.Summarize(cfg, 500) // resumen para logging
```

`parametros.TuneTimeouts(cfg)` ajusta timeouts al perfil de proxy residencial por separado.

### Validación

`cfg.Validate()` hace fail-fast: `EnableHTTP3`, timeouts ≤ 0, valores negativos, `WaitMin > WaitMax`, etc. → `ErrInvalidConfig`.

---

## Nivel 6 — Motor de reintentos (`Retry/`)

El `retry.Engine` clasifica cada intento en una `ErrorClass` y decide acción + espera:

| Clase | Causa típica | Acción |
|---|---|---|
| `ClassSuccess` | 2xx/3xx con body completo | ninguna |
| `ClassTransientNetwork` | timeouts, EOF, reset, geo-block body | RotateProxy |
| `ClassTLSFingerprint` | errores TLS/handshake/x509 | **RebuildIdentity** |
| `ClassRateLimited` | 429 | WaitSameConn + backoff×1.5 |
| `ClassServerOverloaded` | 503 | WaitSameConn + backoff×1.5 |
| `ClassBlocked` | 403-HTML/WAF, 451, keywords CDN, errores de proxy | RotateProxy (≥intento 2 → RebuildIdentity) |
| `ClassChallenge` | Cloudflare/Turnstile/DataDome/Incapsula | RotateProxy (≥intento 2 → RebuildIdentity) |
| `ClassBusinessLogic` | 4xx con body JSON, INVALID_LOGIN, etc. | **no reintenta** |
| `ClassPermanent` | 400/401/404/405/422, otros | no reintenta |
| `ClassCanceled` | ctx cancelado | no reintenta |

Señales que usa el classifier: status code, headers WAF (`cf-mitigated`, `x-amzn-waf-action`, `x-datadome`), keywords en body (challenge/WAF), `Retry-After`, errores de transporte (distingue proxy vs TLS vs red).

`Retry-After` > 60s fuerza `RotateProxy` inmediato en vez de esperar.

**Uso directo** (si quieres un engine fuera de Session):

```go
eng := retry.New(cfg.Retry, nil) // nil = DefaultClassifier
eng.IsRetryableStatus(403)       // consulta al classifier real
dec := eng.Decide(attempt, signal) // Decision{Class, Action, Retry, Wait, Reason}
```

---

## Nivel 7 — Circuit breaker, latencias y observabilidad

### HostCircuitBreaker

```go
cb := httpclient.NewHostCircuitBreaker(5, 30*time.Second)
// cb.Allow(host) → false si el circuito está abierto (fail-fast local)
// cb.Record(host, failed) → alimenta el estado (Session lo hace sola)
// cb.IsOpen(host)
```

Solo cuentan fallos de **transporte o 5xx** — los 4xx son respuestas válidas. Abrir = `ErrCircuitOpen` sin tocar la red durante el cooldown. `workers.Pool` lo comparte entre todas las sesiones → aislamiento por host.

### LatencyTracker

```go
lt := httpclient.NewLatencyTracker(512) // ventana por host
lt.Record(host, duration)
p := lt.Percentiles("vix.com") // {Count, P50, P95, P99, Avg} en ms
lt.Hosts() / lt.Snapshot()      // todos los hosts
```

Ventana deslizante por host; memoria acotada (purga de hosts idle >10min al superar 2048).

### MetricsJSON

`pool.MetricsJSON()` devuelve en JSON: contadores del pool + `InFlightLimit` + percentiles de latencia por host — listo para un endpoint `/metrics` o archivo periódico (`METEORYN_METRICS_JSON=/path` en main.go).

---

## Nivel 8 — Geo: geo-routing de proxies (`Geo/`)

Paquete para clasificar cuentas/registros por país y asignarles el proxy regional correcto. **No lo usa `main.go`** — es una librería aparte.

### GeoRouter — orquestador principal

```go
router, err := geo.NewGeoRouter(geo.GeoRouterConfig{
	Provider:    geo.DefaultCRProviderConfig(), // plantilla del proveedor
	BaseProxies: []string{"user__cr.us:pass@host:port", ...},
	ProxyType:   "http",
	MaxCacheSize: 50000,
	ConflictPolicy: geo.PolicyPreferService,
	Sticky: geo.StickyConfig{Enabled: true, SessionLength: 10},
})

proxy, country, err := router.Route("user@dominio.es:pass")        // combo
proxy, rec, err   := router.ParseAndRoute(line, geo.FormatCombo, nil)
proxy, country, err := router.RouteForSession(combo, stickyID)     // con sticky
router.ClassifyOnly(combo)      // solo el país
router.ReorderCombos(combos, geo.OrderCountry, nil)  // reordenar por grupo
router.Stats() / router.RenderDashboard() / router.RenderDetailedReport()
```

`NewGeoRouterInteractive` auto-detecta el proveedor o lo pide por consola.

### CountryDetector

```go
d := geo.NewCountryDetector(50000) // maxCacheSize
d.Detect("user@site.com.mx:pass")          // → CountryCode
country, src, conf := d.DetectEmail(email) // fuente + confianza
rec, _ := d.DetectNormalized(line, geo.FormatULP, geo.PolicyPreferService)
geo.ResolveCountryForAccount(email, "US")  // helper
```

Fuentes de verdad: metadato explícito > ccTLD del servicio > ccTLD del email. `ConflictPolicy`: `PolicyPreferService` (default), `PolicyPreferEmail`, `PolicyPreferExplicit`, `PolicyMarkUnknown`, `PolicyManualReview`.

### ULPParser — parseo de listas user:pass:service

```go
p := geo.NewULPParser()
p.DetectFormat(samples)               // FormatAuto/FormatULP/FormatCombo
rec, err := p.ParseULPLine(line)       // → ULPRecord (password enmascarado en String)
p.ParseStream(r io.Reader, workers, func(rec geo.ULPRecord, err error){...})
n, err := p.ProcessFileParallelBlocks(path, workers, func(service, user, pass, raw []byte){...})
```

`ULPRecord{Raw, Service, Email, Password, Country, Source, Confidence, Conflict}` — el password nunca se imprime.

### Proxy providers

```go
geo.DefaultCRProviderConfig()      // country-XX en username
geo.SevenElevenProxyProviderConfig()
geo.OxylabsProviderConfig()
geo.BrightDataProviderConfig()
geo.SmartproxyProviderConfig()
geo.IPRoyalProviderConfig()
geo.WebshareProviderConfig()
geo.CustomProviderConfig(name, template, lowercase)
geo.DetectProviderFromProxy(p) / DetectProviderFromProxies(raws)
```

### ProxyManager — pools por país con salud

```go
pm, err := geo.NewProxyManager(rawProxies, providerCfg, countries, geo.ManagerConfig{
	AcquireTimeout: 30*time.Second,
	MaxConsecutiveErrors: 3,
	QuarantineDuration: 30*time.Second,
	MaxDeadErrors: 10,
	RecoveryInterval: 5*time.Second,
	AllowUnknownCountry: true,
})
defer pm.Close()

node, err := pm.Acquire(ctx, geo.CountryCode("MX"))
node, proxyStr, err := pm.AcquireForSession(ctx, geo.CountryCode("MX"), stickyID)
pm.Release(node, execErr)   // reporta éxito/fallo (cuarentena, muerte)
pm.Replace(ctx, failedNode) // sustituye un nodo muerto
pm.Stats() / pm.HasPool(cc) / pm.PoolCountries()
```

Estados del nodo: healthy → degraded → quarantined → dead. EWMA de latencia + bytes por nodo.

### GeoScheduler / GroupingEngine

```go
sched := geo.NewGeoScheduler(detector, geo.DefaultSchedulerConfig())
sched.LoadLines(lines)
sched.ReorderCombos(lines)      // orden según Mode (LargestFirst, FairShare...)
sched.GetProcessingOrder()      // []GroupSummary
sched.RenderOrderPreview() / sched.RenderDashboard()
sched.RecordProgress(cc, done, failed)
```

`GroupingEngine.ReorderBatch(combos, OrderCountry|OrderCustom|OrderOriginal, priority)` — reordena combos agrupados por país.

### Sticky helpers

```go
id := geo.NewStickyID()                    // UUID v4
geo.ShortStickyToken(id, 6)                // token compacto "18707c"
geo.FormatProxyUserWithSession(user, tok)  // inyecta -session-XXXX / ;sessid.XX
geo.GeoShortStickyToken(id, len)           // alias corto
```

`HTTPClient.Proxy.go` delega en estos helpers — una sola fuente de verdad.

---

## Nivel 9 — Multipart (`Types/`)

Builder de `multipart/form-data` con boundaries estilo WebKit (`----WebKitFormBoundaryXXXX`):

```go
import "RABBIT/HTTPClient/Types"

body, contentType, err := types.BuildMultipart(
	types.MF("email", "a@b.com"),
	types.MFile("file", "doc.pdf", "application/pdf", pdfBytes),
)

// o incremental:
mb := types.NewMultipart().AddField("k", "v").AddFile("f", "a.png", "image/png", png)
mb.SetBoundary("custom") // opcional
body, ct, _ := mb.Build()

// o desde mapa (claves ordenadas):
body, ct, _ := types.BuildMultipartFromMap(map[string]string{"a": "1"})
```

Úsalo con `Spec{Body: body, Headers: {"Content-Type": {ct}}}`.

---

## Nivel 10 — `main.go`: ejemplo VIX completo

Flujo anónimo → login sobre el stack, configurable 100% por variables de entorno:

| Variable | Default | Descripción |
|---|---|---|
| `METEORYN_WORKERS` | 1 | jobs concurrentes (deriva toda la config) |
| `METEORYN_PROXY` | — | `host:port:user:pass` o URL (vacío = directo) |
| `METEORYN_EMAIL` | — | email del login |
| `METEORYN_PASS` | — | password del login |
| `METEORYN_DEBUG` | `true` | log visual detallado |
| `METEORYN_DEBUG_JSON` | `false` | log JSON-lines por intento |
| `METEORYN_MEMLIMIT_MB` | 0 | `debug.SetMemoryLimit` en MB |
| `METEORYN_METRICS_JSON` | — | ruta para volcar `MetricsJSON()` al final |

```powershell
$env:METEORYN_WORKERS="50"
$env:METEORYN_PROXY="network.67proxies.com:67:user_xxx-country-US:pass"
$env:METEORYN_EMAIL="tu@email.com"
$env:METEORYN_PASS="tu_password"
$env:METEORYN_DEBUG="false"
go run main.go
```

Detalles del flujo:

- Cada `Job` ejecuta **dos** `s.Do()` en la MISMA sesión (create-anon-user → login): comparten cookies, keep-alive y la misma IP sticky.
- `PreferSameIP: true` en el login: un fallo de transporte reconecta con la misma IP (la sesión anónima ya está anclada a ella).
- `cfg.Retry.RetryStatusCodes = [450]` y `BodyMatch` para geo-block de VIX → reintentos con proxy rotado.
- `WithRetryBudget(ctx, NewRetryBudget(6))` por job: tope de reintentos compartido entre ambas requests.
- `WithIdentityPool(NewIdentityPool())`: cada sesión nace con Chrome 150–157 (SO e idioma aleatorios) o Firefox.
- `WithWarmupURL("https://vix.com/")`: calienta la conexión antes del primer request.

---

## Referencia rápida por archivo

| Archivo | Contenido |
|---|---|
| `HTTPClient/Session.go` | `Session`, `Spec`-execution, sticky, rotate/rebuild, stats |
| `HTTPClient/Lifecycle.go` | `LifecycleManager`, `SessionHandle`, pool con salud + drain async |
| `HTTPClient/Workers/Workers_Pool.go` | `Pool`: `Do`, `Run`, `DoBatch`, auto-throttle, métricas |
| `HTTPClient/Transport.go` | factory `http.Client`+`http.Transport` por sesión |
| `HTTPClient/Builder.go` | `Builder`, `Identity`, construcción de requests por layout |
| `HTTPClient/Jar.go` | cookie jar eTLD+1 con scope, expiración y evicción |
| `HTTPClient/Proxy.go` | parseo de proxies, sticky helpers, `Entry`, regional prefixes |
| `HTTPClient/RateLimiter.go` | token bucket por host (global/per-host vía Session) |
| `HTTPClient/CircuitBreaker.go` | `HostCircuitBreaker` por host |
| `HTTPClient/Latency.go` | `LatencyTracker` p50/p95/p99 por host |
| `HTTPClient/Budget.go` | `RetryBudget` por job vía context |
| `HTTPClient/IdentityPool.go` | pool generativo de identidades (Chrome 150–157 + Firefox) |
| `HTTPClient/Debug.go` | log visual + JSON-lines por intento |
| `HTTPClient/Response.go` | `Response`/`Result` con buffer pooled, decompress, helpers |
| `HTTPClient/Fingerprint.go` | constantes JA3/JA4/JA4H del ClientHello de Go |
| `HTTPClient/Cookies.go` | `RootDomain`/`RootDomainFromURL`, structs JA4 |
| `HTTPClient/Retry/Retry.go` | engine de clasificación, backoff, acciones |
| `HTTPClient/Parametros/` | `Config` completa, `LayoutSet` Chrome/Firefox, errores, `TuneForWorkers` |
| `HTTPClient/Geo/` | router, detector de país, parser ULP, providers, proxy manager, scheduler, métricas |
| `HTTPClient/Types/Multipart.go` | builder multipart/form-data WebKit |
| `main.go` | ejemplo de producción: flujo VIX anon→login |
| `push.bat` | commit random + push a GitHub |

---

## Errores identificables

Todos los errores del stack son sentinel + wrap (`errors.Is`):

```go
errors.Is(err, parametros.ErrPoolClosed)          // pool cerrado
errors.Is(err, parametros.ErrSessionClosed)       // sesión cerrada
errors.Is(err, parametros.ErrRateLimitExceeded)   // rate limiter ctx
errors.Is(err, parametros.ErrCircuitOpen)         // circuit breaker
errors.Is(err, parametros.ErrBackpressureTimeout) // workers: espera de slot
errors.Is(err, parametros.ErrMaxRetriesExceeded)  // agotó intentos
errors.Is(err, geo.ErrProxyTimeout)               // proxy manager timeout
```

`parametros.MaxRetriesError` envuelve el último error con `Unwrap`.

---

## Buenas prácticas

1. **`res.Release()` siempre** — los bodies viven en `sync.Pool`; sin Release pierdes reuse (no hay leak, pero sí rendimiento).
2. **Una sesión = una identidad** — no la compartas entre "usuarios" lógicos distintos si necesitas aislamiento de cookies/IP.
3. **`pool.Run` para flujos multi-request** — encadena `s.Do()` dentro del job para compartir sesión; `DoBatch` para specs independientes en la misma sesión.
4. **`PreferSameIP`** cuando el segundo request depende de la IP del primero (sesión anclada).
5. **No fuerces `ConnFresh` con proxies sticky** — cada request sería una IP distinta y rompería la sesión.
6. **`METEORYN_MEMLIMIT_MB`** en producción con miles de workers para suavizar picos de GC.
7. **Nunca commitees credenciales** — todo por env vars / `.env` (gitignored).

---

## Limitaciones conocidas (honestas)

- **Fingerprint TLS fijo**: con `net/http`+`crypto/tls` el ClientHello (JA3/JA4) es el de Go, idéntico en todas las sesiones. La diversidad de `IdentityPool` es solo de headers/UA. Para anti-bots serios (Cloudflare, DataDome) haría falta `uTLS` o un navegador real.
- **Orden de headers no garantizado** en el wire (limitación de stdlib); el `LayoutSet` garantiza el *conjunto* correcto, no el orden exacto.
- **Sin HTTP/2 por defecto** (`EnableHTTP2=false`) — activar cambia el fingerprint; con HTTP/1.1 el comportamiento es el de los perfiles de referencia.
- **Brotli no soportado** en `Response.DecompressIfNeeded` (solo stdlib); el transporte sí negocia gzip/deflate.
- **Geo/** y **Types/** son librerías independientes — `main.go` solo usa HTTPClient core.
