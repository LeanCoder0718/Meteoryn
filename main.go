package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	httpclient "RABBIT/HTTPClient"
	parametros "RABBIT/HTTPClient/Parametros"
	workers "RABBIT/HTTPClient/Workers"
)

// Flujo VIX (usuario anónimo → login) sobre el stack HTTPClient:
//
//	workers.Pool → LifecycleManager → Session (transporte + jar eTLD+1
//	+ proxy sticky + rate limit por host + retry con clasificación).
//
// Cada Job ejecuta las DOS peticiones dentro de la MISMA sesión:
// create-anon-user y login comparten cookies, keep-alive y la misma
// IP de salida del proxy (stickyID estable durante el job).
//
// Configuración por variables de entorno:
//
//	METEORYN_PROXY   → proxy en formato clásico o URL
//	METEORYN_EMAIL   → email para el login
//	METEORYN_PASS    → password para el login
//	METEORYN_WORKERS → jobs concurrentes (default 100); la config del
//	                  pool se deriva automáticamente con TuneForWorkers
func main() {
	totalWorkers := envInt("METEORYN_WORKERS", 1)
	cfg := parametros.TuneForWorkers(parametros.Default(), totalWorkers)
	cfg.Debug = envBool("METEORYN_DEBUG", true)

	// Límite de heap opcional (MB) para picos de GC con muchos workers.
	if mb := envInt("METEORYN_MEMLIMIT_MB", 0); mb > 0 {
		debug.SetMemoryLimit(int64(mb) << 20)
	}

	// Reintentos específicos del flujo VIX:
	// - BodyMatch: VIX responde 200 + HTML "no está disponible en tu
	//   país" cuando la IP de salida está mal geolocalizada → se
	//   clasifica como transitorio y reintenta con proxy rotado.
	// - 450 QUOTA_EXCEEDED: rate limit por IP de salida → ClassBlocked
	//   → ActionRotateProxy (nueva IP); en intento >=2 escala a
	//   RebuildIdentity (nueva huella + jar limpio).
	cfg.Retry.BodyMatch = []string{
		"no está disponible en tu país",
		"not available in your country",
	}
	cfg.Retry.BodyMatchIgnoreCase = true
	cfg.Retry.RetryStatusCodes = []int{450}

	sum := parametros.Summarize(cfg, totalWorkers)
	fmt.Printf("Workers=%d → PoolSize=%d MaxInFlight=%d GlobalRate=%.0f/s PerHost=%.0f/s PreWarm=%v\n",
		sum.Workers, sum.PoolSize, sum.MaxInFlight, sum.GlobalRatePerSec, sum.PerHostRatePerSec, sum.PreWarm)

	// Proxy: solo por METEORYN_PROXY (host:port:user:pass o URL).
	// Sin variable = conexión directa. Nunca hardcodear credenciales:
	// este archivo puede publicarse.
	proxy := os.Getenv("METEORYN_PROXY")

	var sessionOpts []httpclient.SessionOption
	if proxy != "" {
		sessionOpts = append(sessionOpts, httpclient.WithProxyRaw(proxy))
		cfg.Proxy.Mode = parametros.ModeSticky
		cfg.Proxy.StickySessionLength = 6 // -session-<5 chars> en el username
	}

	// Pool de identidades: cada sesión nueva recibe una huella
	// coherente distinta (UA + client hints + familia de layouts).
	sessionOpts = append(sessionOpts, httpclient.WithIdentityPool(httpclient.NewIdentityPool()))

	// Warm-up: HEAD en background al crear cada sesión para calentar
	// DNS/TCP/TLS del transporte antes del primer request real.
	sessionOpts = append(sessionOpts, httpclient.WithWarmupURL("https://vix.com/"))

	// MaxInFlight=0 → workers.Pool usa cfg.Worker.MaxInFlight (tuned).
	pool, err := workers.New(cfg, workers.PoolOptions{}, sessionOpts...)
	if err != nil {
		fmt.Println("Error creando pool:", err)
		return
	}
	defer pool.Close()

	email := os.Getenv("METEORYN_EMAIL")
	pass := os.Getenv("METEORYN_PASS")
	if email == "" || pass == "" {
		fmt.Println("AVISO: METEORYN_EMAIL/METEORYN_PASS no definidos — el login fallará (anon-user sí funcionará).")
	}

	const jobTimeout = 120 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < totalWorkers; i++ {
		wg.Add(1)
		go func(job int) {
			defer wg.Done()
			runJob(ctx, pool, job, email, pass, jobTimeout)
		}(i + 1)
	}
	wg.Wait()

	m := pool.GetDetailedMetrics()
	fmt.Println("\n========== MÉTRICAS ==========")
	fmt.Printf("Requests: %d | Éxitos: %d | Fallos: %d\n", m.TotalRequests, m.SuccessRequests, m.FailureRequests)
	fmt.Printf("Sesiones: creadas=%d reusadas=%d retiradas=%d\n", m.CreatedSessions, m.ReusedSessions, m.RetiredSessions)
	fmt.Printf("Retries: %d | Timeouts: %d | ConnErrors: %d | RateLimited: %d\n", m.Retries, m.Timeouts, m.ConnErrors, m.RateLimited)
	fmt.Printf("RPS: %.1f | Enviados: %.3f MB | Recibidos: %.3f MB\n", m.RPS, m.TotalBytesSentMB, m.TotalBytesReceivedMB)
	fmt.Printf("Throughput: %.3f MB/s sent | %.3f MB/s recv\n", m.ThroughputSentMBps, m.ThroughputRecvMBps)
	fmt.Printf("InFlightLimit: %d / %d\n", m.InFlightLimit, pool.Capacity())

	// Percentiles de latencia por host (ventana deslizante del pool).
	if lt := pool.LatencyTracker(); lt != nil {
		for host, p := range lt.Snapshot() {
			fmt.Printf("Latencia %-40s n=%d p50=%.0fms p95=%.0fms p99=%.0fms avg=%.0fms\n",
				host, p.Count, p.P50, p.P95, p.P99, p.Avg)
		}
	}

	// Dump JSON de métricas si se pidió por env (endpoint/archivo).
	if path := os.Getenv("METEORYN_METRICS_JSON"); path != "" {
		if data, err := pool.MetricsJSON(); err == nil {
			_ = os.WriteFile(path, data, 0o644)
			fmt.Println("Métricas JSON escritas en", path)
		}
	}
}

// runJob ejecuta el flujo completo de UN usuario anónimo:
// 1) create-anon-user → obtiene accessToken/userToken.
// 2) login con email/password usando esos tokens.
// Ambas requests comparten la misma Session (cookies + conexión + IP).
func runJob(ctx context.Context, pool *workers.Pool, job int, email, pass string, timeout time.Duration) {
	jobCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Presupuesto de reintentos por JOB (ambas requests comparten el
	// contador): evita que un fallo sistémico dispare 8 intentos en
	// cascada por job. 6 = margen sobre los 4 intentos de un spec.
	jobCtx = httpclient.WithRetryBudget(jobCtx, httpclient.NewRetryBudget(6))

	res, err := pool.Run(jobCtx, func(ctx context.Context, s *httpclient.Session) (*httpclient.Result, error) {
		installationID := uuid.NewString()
		installationDate := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
		cookieR1 := fmt.Sprintf("vix_install_date=%s; vix_user_id=%s", installationDate, installationID)

		// ---- Request 1: create-anon-user ----
		res1, err := s.Do(ctx, httpclient.Spec{
			Method: "POST",
			URL:    "https://vix.com/api/proxy/user/create-anon-user",
			Body:   fmt.Appendf(nil, `{"installationId":"%s"}`, installationID),
			Kind:   parametros.KindXHR,
			Headers: map[string][]string{
				"Accept":             {"*/*"},
				"Accept-Language":    {"es-419,es;q=0.9"},
				"Content-Type":       {"application/json"},
				"Cookie":             {cookieR1},
				"Origin":             {"https://vix.com"},
				"Referer":            {"https://vix.com/es-es"},
				"sec-ch-ua-mobile":   {"?0"},
				"sec-ch-ua-platform": {`"Windows"`},
				"Sec-Fetch-Dest":     {"empty"},
				"Sec-Fetch-Mode":     {"cors"},
				"Sec-Fetch-Site":     {"same-origin"},
			},
		})
		if err != nil {
			return nil, fmt.Errorf("job %d create-anon-user: %w", job, err)
		}
		defer res1.Release()

		tokens, err := ParseTokens(res1.Body)
		if err != nil {
			return nil, fmt.Errorf("job %d parse tokens: %w", job, err)
		}

		// ---- Request 2: login ----
		// PreferSameIP: si falla por transporte, reintenta con la MISMA
		// IP (el anon-user ya está anclado a ella); solo rota proxy si
		// el fallo persiste o llega como respuesta (450/geo-block).
		return s.Do(ctx, httpclient.Spec{
			Method:       "POST",
			PreferSameIP: true,
			URL:          "https://identity-api.vix.com/v1/auth/token/reg-user/login",
			Body:         fmt.Appendf(nil, `{"email":%q,"password":%q}`, email, pass),
			Kind:         parametros.KindXHR,
			Headers: map[string][]string{
				"Accept":               {"application/json"},
				"Content-Type":         {"application/json"},
				"Authorization":        {"Bearer " + tokens.AccessToken},
				"x-vix-user-token":     {tokens.UserToken},
				"x-vix-app-version":    {"v2.37.0"},
				"x-vix-device-type":    {"smarttv"},
				"x-vix-install-date":   {installationDate},
				"x-vix-install-id":     {installationID},
				"x-vix-is-kid-profile": {"null"},
				"x-vix-platform":       {"letv_oled"},
				"Origin":               {"https://vix.com"},
				"Referer":              {"https://vix.com/"},
				"Sec-Fetch-Dest":       {"empty"},
				"Sec-Fetch-Mode":       {"cors"},
				"Sec-Fetch-Site":       {"same-origin"},
			},
		})
	})
	if err != nil {
		fmt.Printf("Job %d: error: %v\n", job, err)
		return
	}
	defer res.Release()

	fmt.Printf("Job %d | HTTP %d | %s\n", job, res.StatusCode, string(res.Body))
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}

type TokenResponse struct {
	AccessToken  string `json:"accessToken"`
	RefreshToken string `json:"refreshToken"`
	TokenType    string `json:"tokenType"`
	ExpiresIn    int    `json:"expiresIn"`
	UserToken    string `json:"userToken"`
}

func ParseTokens(body []byte) (*TokenResponse, error) {
	var tokens TokenResponse
	if err := json.Unmarshal(body, &tokens); err != nil {
		return nil, fmt.Errorf("error parsing token response: %w", err)
	}
	if tokens.AccessToken == "" {
		return nil, fmt.Errorf("accessToken no encontrado")
	}
	return &tokens, nil
}
