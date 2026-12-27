# Meteoryn

Stack HTTP concurrente para Go, construido sobre `net/http` puro. Diseñado para ejecutar **miles de requests concurrentes** a través de **proxies residenciales con sticky sessions**, con reintentos inteligentes, aislamiento total de sesiones (cookies, fingerprint, IP) y observabilidad completa.

```
examples/geo_combo (ejemplo: combo → proxy geo → HTTP)
   └── Progress              ← pipeline masivo: lectura + workers + reintentos
   │     └── workers.Pool    ← concurrencia global + auto-throttle
   │          └── LifecycleManager ← pool de sesiones con salud/rotación
   │               └── Session       ← transporte + jar + proxy + builder + retry
   │                    ├── Parametros/  ← Config, layouts, errores, tuning
   │                    ├── Retry/       ← motor de clasificación y backoff
   │                    ├── Geo/         ← geo-routing, ULP, detector de país
   │                    └── Types/       ← builder multipart/form-data
   └── Files               ← utilidades de archivos (zero-RAM, país, dedup)
```

---

## Requisitos

- **Go 1.26+**
- Dependencias (en `go.mod`): `github.com/fatih/color`, `github.com/google/uuid`, `github.com/RabbitCoder2023/RABCOUNT`, `golang.org/x/net`, `golang.org/x/time`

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

	// Geo-routing por línea: reescribe el -country-XX del proxy según
	// el país en el ctx (ver Nivel 8). true/false explícito del usuario.
	httpclient.WithGeoRouting(true),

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
s.Stats()                       // SessionStats{Requests, Errors, Retries, BytesIn/Out, GeoSwitches...}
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

`pool.MetricsJSON()` devuelve en JSON: contadores del pool + `InFlightLimit` + percentiles de latencia por host — listo para un endpoint `/metrics` o archivo periódico.

---

## Nivel 8 — Geo: geo-routing de proxies (`Geo/`)

Paquete para clasificar cuentas/registros por país y asignarles el proxy regional correcto. **Usado por `HTTPClient`** (geo-routing por línea con `Session.WithGeoRouting`) y por **`Progress`** (país por línea en el ctx). También es una librería standalone para geo-routing de combos.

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

### Context helpers + sampling (usados por HTTPClient y Progress)

```go
ctx := geo.WithCountry(ctx, "FR")        // inyecta país en el ctx
geo.CountryFromContext(ctx)              // → "FR" ("" si no hay)

d := geo.NewCountryDetector(50000)
counts, top := d.SampleCountries(reader, 20000) // streaming, sin cargar RAM
geo.SetCountryInUsername("user-country-US", "FR") // → ("user-country-FR", true)
```

`SetCountryInUsername` reescribe **solo tags conocidos** (`-country-`, `__cr.`, `-cc-`, `-zone-custom-region-`, …) preservando marcador, casing y `-session-`/sufijos. No tiene falsos positivos con `-session-` ni agrega tags nuevos.

### Geo-routing por línea en HTTPClient

`Session.WithGeoRouting(enabled, providerCfg...)` hace que la sesión lea el país del ctx antes de **cada intento** y reescriba el tag de país del proxy:

```go
s, _ := httpclient.NewSession(cfg,
	httpclient.WithProxyRaw("gw.67proxies.com:67:user_d690584460-country-US:dcad...:pass"),
	httpclient.WithGeoRouting(true), // el usuario decide true/false
)

// línea "user@hotmail.fr:pass" → el proxy sale como -country-FR
res, err := s.Do(geo.WithCountry(ctx, "FR"), spec)

// o automático con Progress:
//   progress.WithCountryContext() + session.Do(ctx, spec)
```

- `WithGeoRouting(false)` u omitido = desactivado para esa sesión.
- `geo.ActiveApplyGeo = false` = kill-switch global (equivale a "proxies directos" de GeoRoute/Universal).
- Solo reconstruye el transporte cuando el país cambia; sobrevive a `RotateProxy`.
- `SessionStats.GeoSwitches` cuenta los cambios de país aplicados.
- Con `providerCfg` (p.ej. `geo.BrightDataProviderConfig()`) también agrega el tag si el username no tiene ninguno.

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

## Nivel 10 — Progress: pipeline de procesamiento masivo (`Progress/`)

Paquete para procesar **millones de líneas de un archivo** (combos, ULP, proxies) con workers persistentes, backpressure por presupuesto de RAM, reintentos en caliente y geo-context automático. Es la capa que conecta Geo + HTTPClient: cada línea detecta su país y lo entrega en el `context.Context`.

### Uso mínimo

```go
import "RABBIT/Progress"

stats, err := progress.ProcessCtx(ctx, "combos.txt",
	func(ctx context.Context, line *progress.Line) ([]byte, error) {
		// line.Content = la línea cruda; ctx porta el país detectado
		cc := geo.CountryFromContext(ctx) // "FR", "ES", "XX"...
		return []byte("ok"), nil
	},
	progress.WithWorkers(500),
	progress.WithCountryContext(), // país de cada línea → ctx (para WithGeoRouting)
)
```

`Process` es la variante sin ctx (envuelve `ProcessFunc` → `ProcessFuncCtx`). `source` acepta `string` (path), `[]string`, `[]Line`, `io.Reader` o cualquier `LineSource`.

### Opciones (`ProcessOption`)

| Opción | Default | Qué hace |
|---|---|---|
| `WithWorkers(n)` | auto por workload | N workers exactos (sin recortes ocultos) |
| `WithWorkload(w)` | `WorkloadIO` | perfil CPU (`NumCPU`) o IO (`NumCPU*8`) si workers ≤ 0 |
| `WithChunkSize(n)` / `WithMaxChunkSize(n)` | 1000 | líneas por chunk despachado a workers |
| `WithMaxLineBytes(n)` | 1 MB | límite por línea → `ErrLineTooLong` en líneas gigantes |
| `WithMemoryLimitMB(mb)` | 512 | presupuesto de RAM en bytes para colas vivas (backpressure real) |
| `WithFineCheckpoint(b)` | false | checkpoint por línea (más preciso, más contención) |
| `WithMaxRetries(n)` | 1 | rondas de reintento multi-pass (red de seguridad) |
| `WithInlineRetries(n)` | 0 | **reintentos en caliente** por línea con backoff exponencial |
| `WithInlineRetryBackoff(base, max)` | 100ms / 5s | base del primer reintento (×2 por intento) y techo |
| `WithRetryClassifier(fn)` | todos retryables | decide qué errores ameritan reintento en caliente/rondas |
| `WithRateLimit(rps, burst)` | off | token bucket global del pipeline |
| `WithAutoTune(b)` | false | escala workers hacia arriba si hay holgura (nunca reduce) |
| `WithKeyboard(b)` | false | atajos P/C/G/S/+/- en consola (Windows) |
| `WithMetricsCounter(c)` | — | contador externo tipo RABCOUNT |
| `WithResultHandler(h)` | — | callback por cada `ChunkResult` emitido |
| `WithLineResultHandler(h)` | — | callback por cada `LineResult` individual |
| `WithOnRoundTransition(fn)` | — | aviso al cambiar de ronda de reintento |
| `WithProgressUpdate(fn)` | — | estadísticas en vivo (stats, LPS, workers) |
| `WithRampUpDelay(d)` | 5ms si >200 workers | arranque suave por lotes de 50 |
| `WithGeoSorting(b, mode)` | false | agrupa/ordena líneas en memoria por país (solo slices, no archivos) |
| `WithCountryContext()` | false | inyecta `geo.WithCountry` en el ctx de cada línea |

### Reintentos en caliente (la mejora clave)

Cuando una línea falla con error reintentable, **el mismo worker la reintenta ahí mismo** con backoff exponencial — no espera a que termine la ronda ni a que arranque la siguiente:

```go
progress.WithInlineRetries(3),                                    // 3 reintentos extra
progress.WithInlineRetryBackoff(150*time.Millisecond, 8*time.Second),
progress.WithRetryClassifier(func(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)
}),
```

- Backoff: `base × 2^intento`, techo `max`. Cada línea se reintenta de forma totalmente independiente.
- Si agota los intentos en caliente → cae a la siguiente ronda multi-pass (`WithMaxRetries`) como red de seguridad.
- `GoroutineMetrics.InlineRetries` cuenta los reintentos en caliente realizados.
- El rate limiter se re-aplica en cada reintento (no te saltas el RPS).

### Memoria: presupuesto real, no topes ciegos

`WithMemoryLimitMB` (default 512MB) dimensiona `lineQueue`/`chunkQueue` por **peso real en bytes** (muestreo del tamaño medio de línea), no por número de líneas. El reader hace backpressure bloqueante (`budget.Acquire`) cuando las colas están llenas — nunca se dispara el heap por un archivo grande.

### Sinks de resultado

```go
// Acumula resultados en memoria:
sink := progress.NewWriterSink(func(res *progress.ChunkResult) error { ... })
sink.SetMemoryBudget(budget) // libera presupuesto al consumir

// Escribe a archivo con flush cada N MB:
fsink := progress.NewFileSink("resultados.txt")
```

### WorkerPool manual (sin archivo)

```go
pool := progress.NewWorkerPoolCtx(progress.WorkerOptions{
	NumWorkers: 200,
	InlineRetryAttempts: 3,          // mismos reintentos en caliente
	InjectCountryContext: true,     // país de cada línea → ctx
}, func(ctx context.Context, line *progress.Line) ([]byte, error) {
	return session.Do(ctx, spec)    // geo-routing automático vía ctx
})
defer pool.Close()
```

### Line — la unidad de trabajo

```go
type Line struct {
	ID      uint64      // secuencial 1-indexed
	Content []byte      // payload crudo (sin \n)
	Country string      // país detectado, cacheado ("ES", "PE", "XX")
	State   interface{} // estado para reanudar etapas en reintentos
}

line.GetCountry()   // detecta una sola vez y cachea
line.Context(ctx)   // ctx + geo.WithCountry (detecta si Country vacío)
line.String()       // Content como string
```

---

## Nivel 11 — `examples/geo_combo`: stack completo en un archivo

`examples/geo_combo/main.go` combina **todo**: lee un combo, detecta el país por línea, cambia el `-country-XX` del proxy por línea y ejecuta el request con reintentos en caliente.

| Variable | Default | Descripción |
|---|---|---|
| `METEORYN_COMBO` | — | archivo de combos (**requerido**) |
| `METEORYN_PROXY` | — | `host:port:user:pass` o URL (vacío = directo) |
| `METEORYN_GEO` | `false` | interruptor maestro: `Geo.ActiveApplyGeo` + `WithGeoRouting` |
| `METEORYN_WORKERS` | 100 | workers concurrentes |
| `METEORYN_TARGET` | `https://api.ipify.org?format=json` | URL destino |
| `METEORYN_OUT` | — | TSV de salida: `combo ⇥ ip-salida ⇥ body` |

```powershell
$env:METEORYN_COMBO="combos.txt"
$env:METEORYN_PROXY="network.67proxies.com:67:user_d690584460-country-US:dcad...:pass"
$env:METEORYN_GEO="true"
$env:METEORYN_WORKERS="200"
go run ./examples/geo_combo
```

Flujo por línea: `FileReader → worker → line.Context(ctx) [país] → pool.Run → Session.Do → applyGeoCountry [rewrite proxy] → HTTP → inline retry si falla`.

---

## Nivel 12 — Files: utilidades de archivos (`Files/`)

Paquete mínimo y puro (sin UI ni dependencias externas) para analizar archivos de combos. Toda la lógica geográfica delega en `HTTPClient/Geo`.

```go
import "RABBIT/Files"

// Zero-RAM real: cuenta líneas en streaming (1MB buffer)
n, err := files.FastCountLines("combos.txt")

// Telemetría: total + distribución de países por muestreo (sin cargar RAM)
stats, err := files.AnalyzeComboFile("combos.txt", 20000)
// stats.TotalLines / stats.CountryCounts / stats.TopCountry / stats.Duration
files.RenderCountryBreakdown(stats.CountryCounts, int(stats.TotalLines))

// Carga completa: dedup paralelo (1024 shards FNV) + país por línea
stats, lines, err := files.LoadUniqueCombos("combos.txt")
// stats.UniqueLines / stats.DuplicateLines; lines = combos únicos
```

`FastCountLines` y `AnalyzeComboFile` son zero-RAM de verdad; `LoadUniqueCombos` sí retiene el archivo en RAM (~tamaño + overhead de mapas) — úsala solo cuando necesites las líneas materializadas.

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
| `HTTPClient/Geo/` | router, detector de país, parser ULP, providers, proxy manager, scheduler, `SetCountryInUsername`, `SampleCountries`, context helpers |
| `HTTPClient/Types/Multipart.go` | builder multipart/form-data WebKit |
| `Progress/` | pipeline masivo: `Process`/`ProcessCtx`, `WorkerPool`, memory budget, retry pool, tracker lock-free, sinks, adaptive scheduler |
| `Files/CBPR.go` | `FastCountLines`, `AnalyzeComboFile`, `LoadUniqueCombos` (dedup+país), `RenderCountryBreakdown` |
| `examples/geo_combo/main.go` | ejemplo stack completo: combo → país por línea → geo-proxy → HTTP |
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
- **Geo-routing por línea requiere tag en el username** — sin `-country-XX`/`__cr.`/etc. la sesión no puede reescribirlo (a menos que pases un `ProxyProviderConfig` a `WithGeoRouting` para agregarlo).
- **Files/** es deliberadamente mínimo (sin UI); **Geo/** y **Types/** son librerías independientes dentro del módulo `RABBIT`.
