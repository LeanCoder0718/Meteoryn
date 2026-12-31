// Example: Progress + HTTPClient + GeoRouting en una sola corrida.
//
// Procesa un archivo de combos lÃ­nea a lÃ­nea con N workers. Por cada
// lÃ­nea:
//
//  1. Progress detecta el paÃ­s de la lÃ­nea (Geo.CountryDetector, cacheado
//     en Line.Country) y lo inyecta en el ctx (WithCountryContext).
//  2. workers.Pool cede una Session (transporte + jar + proxy sticky).
//  3. Session.Do lee el paÃ­s del ctx y reescribe el tag -country-XX del
//     username del proxy antes de cada intento (WithGeoRouting).
//  4. La lÃ­nea se reintenta en caliente con backoff si falla
//     (WithInlineRetries) sin esperar a la siguiente ronda.
//
// ConfiguraciÃ³n por variables de entorno:
//
//	METEORYN_COMBO   â†’ archivo de combos (requerido)
//	METEORYN_PROXY   â†’ proxy host:port:user:pass o URL (vacÃ­o = directo)
//	METEORYN_GEO     â†’ "true"/"false": interruptor maestro del geo-routing
//	METEORYN_WORKERS â†’ workers concurrentes (default 100)
//	METEORYN_TARGET  â†’ URL destino (default https://api.ipify.org?format=json)
//	METEORYN_OUT     â†’ archivo de salida con IP de salida por lÃ­nea (opcional)
//
// Uso:
//
//	set METEORYN_COMBO=combos.txt
//	set METEORYN_PROXY=network.67proxies.com:67:user_d690584460-country-US:dcad...:pass
//	set METEORYN_GEO=true
//	go run ./examples/geo_combo
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	httpclient "github.com/LeanCoder0718/Meteoryn/HTTPClient"
	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
	workers "github.com/LeanCoder0718/Meteoryn/HTTPClient/Workers"
	"github.com/LeanCoder0718/Meteoryn/Progress"
)

func main() {
	comboFile := os.Getenv("METEORYN_COMBO")
	if comboFile == "" {
		fmt.Println("ERROR: define METEORYN_COMBO=archivo.txt")
		return
	}

	totalWorkers := envInt("METEORYN_WORKERS", 100)
	target := envStr("METEORYN_TARGET", "https://api.ipify.org?format=json")
	proxy := os.Getenv("METEORYN_PROXY")

	// Interruptor maestro: el USUARIO decide si el geo-routing estÃ¡ activo.
	// false = proxies tal cual ("proxies directos", como la OpciÃ³n 4 de GeoRoute).
	geoEnabled := envBool("METEORYN_GEO", false)
	Geo.ActiveApplyGeo = geoEnabled

	// ---- Config del stack HTTP ----
	cfg := parametros.TuneForWorkers(parametros.Default(), totalWorkers,false)
	cfg.Retry.BodyMatch = []string{"not available in your country", "no estÃ¡ disponible en tu paÃ­s"}
	cfg.Retry.BodyMatchIgnoreCase = true

	// ---- Opciones de sesiÃ³n ----
	var sessionOpts []httpclient.SessionOption
	if proxy != "" {
		sessionOpts = append(sessionOpts,
			httpclient.WithProxyRaw(proxy),
			httpclient.WithGeoRouting(geoEnabled), // geo por lÃ­nea dentro de la sesiÃ³n
		)
		cfg.Proxy.Mode = parametros.ModeSticky
		cfg.Proxy.StickySessionLength = 6
	} else {
		fmt.Println("AVISO: sin METEORYN_PROXY â†’ conexiÃ³n directa (geo-routing no aplica)")
	}
	sessionOpts = append(sessionOpts, httpclient.WithIdentityPool(httpclient.NewIdentityPool()))

	// Pool de sesiones: LifecycleManager + checkout/checkin por job.
	pool, err := workers.New(cfg, workers.PoolOptions{}, sessionOpts...)
	if err != nil {
		fmt.Println("Error creando pool:", err)
		return
	}
	defer pool.Close()

	// ---- Salida opcional: una lÃ­nea por combo con su IP de salida ----
	var outFile *os.File
	if outPath := os.Getenv("METEORYN_OUT"); outPath != "" {
		outFile, err = os.Create(outPath)
		if err != nil {
			fmt.Println("Error creando salida:", err)
			return
		}
		defer outFile.Close()
	}
	var outMu sync.Mutex

	// ---- Pipeline Progress: lectura + N workers + reintentos ----
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	start := time.Now()
	stats, err := progress.ProcessCtx(ctx, comboFile,
		func(ctx context.Context, line *progress.Line) ([]byte, error) {
			// ctx YA trae el paÃ­s de la lÃ­nea (WithCountryContext).
			// pool.Run cede una sesiÃ³n y ejecuta el request con ESE ctx:
			// Session.Do reescribe el -country-XX del proxy si hace falta.
			res, err := pool.Run(ctx, func(ctx context.Context, s *httpclient.Session) (*httpclient.Result, error) {
				return s.Do(ctx, httpclient.Spec{
					Method:           "GET",
					URL:              target,
					Kind:             parametros.KindXHR,
					MaxResponseBytes: 64 * 1024, // aborta respuestas inesperadamente grandes para ahorrar proxy
					Headers: map[string][]string{
						"Accept":          {"application/json"},
						"Accept-Language": {"es-419,es;q=0.9"},
					},
				})
			})
			if err != nil {
				return nil, err
			}
			defer res.Release()

			if res.StatusCode != 200 {
				return nil, fmt.Errorf("HTTP %d", res.StatusCode)
			}

			// Copiar el body ANTES de Release (aliasa el buffer pooled).
			body := append([]byte(nil), res.Body...)

			if outFile != nil {
				outMu.Lock()
				_, wErr := fmt.Fprintf(outFile, "%s\t%s\t%s\n", line.Content, res.Header.Get("X-Exit-IP"), body)
				outMu.Unlock()
				if wErr != nil {
					return nil, fmt.Errorf("escribiendo salida: %w", wErr)
				}
			}
			return body, nil
		},
		progress.WithWorkers(totalWorkers),          // N workers exactos
		progress.WithCountryContext(),               // paÃ­s de cada lÃ­nea â†’ ctx
		progress.WithInlineRetries(2),               // reintento en caliente acotado para no gastar proxy de mÃ¡s
		progress.WithInlineRetryBackoff(150*time.Millisecond, 5*time.Second),
		progress.WithMaxRetries(0),                  // sin ronda extra redundante sobre el mismo archivo
		progress.WithRetryClassifier(func(err error) bool {
			return err != nil // TODO error reintentable en caliente
		}),
		progress.WithRateLimit(0),                   // 0 = sin lÃ­mite (sube RPS si quieres)
		progress.WithKeyboard(false),
	)

	elapsed := time.Since(start)
	if err != nil {
		fmt.Printf("\nError ejecutando pipeline: %v\n", err)
	}
	fmt.Printf("\n========== RESULTADO ==========\n")
	fmt.Printf("DuraciÃ³n:      %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("LÃ­neas:        %d\n", stats.TotalLines)
	fmt.Printf("Ã‰xitos:        %d\n", stats.SuccessLines)
	fmt.Printf("Fallos:        %d\n", stats.FailedLines)
	if stats.TotalLines > 0 {
		fmt.Printf("LPS:           %.0f lÃ­neas/s\n", float64(stats.TotalLines)/elapsed.Seconds())
	}
	if geoEnabled {
		fmt.Println("Geo-routing:   ACTIVO (country del combo â†’ proxy por lÃ­nea)")
	}

	m := pool.GetDetailedMetrics()
	fmt.Printf("Pool:          reqs=%d retries=%d sesiones=%d/%d/%d\n",
		m.TotalRequests, m.Retries, m.CreatedSessions, m.ReusedSessions, m.RetiredSessions)
}

func envStr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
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

