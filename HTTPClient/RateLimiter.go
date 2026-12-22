package httpclient

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	parametros "RABBIT/HTTPClient/Parametros"
)

// ============================================================
// RATE LIMITER — TOKEN BUCKET POR HOST
// ============================================================
//
// HostRateLimiter limita la tasa de peticiones por host destino usando
// un token bucket por clave (host[:port] en minúsculas). Es thread-safe
// y no requiere dependencias externas.
//
// ratePerSec <= 0 desactiva el limiter (Wait retorna nil siempre).
// burst <= 0 usa 1. El bucket arranca lleno: las primeras `burst`
// peticiones salen sin espera y luego se regula a ratePerSec.
//
// Los buckets ociosos se purgan de forma oportunista cuando el mapa
// crece demasiado, evitando fugas de memoria con miles de hosts.

const (
	rateLimiterCleanupThreshold = 4096
	rateLimiterIdleTTL          = 10 * time.Minute
)

type hostBucket struct {
	tokens float64
	last   time.Time
}

// HostRateLimiter distribuye tokens por host de forma concurrente.
type HostRateLimiter struct {
	mu      sync.Mutex
	rate    float64 // tokens por segundo
	burst   float64
	buckets map[string]*hostBucket
}

// NewHostRateLimiter crea un limiter por host. ratePerSec es la tasa
// sostenida en peticiones/segundo; burst es el máximo de ráfaga.
func NewHostRateLimiter(ratePerSec float64, burst int) *HostRateLimiter {
	if burst <= 0 {
		burst = 1
	}
	return &HostRateLimiter{
		rate:    ratePerSec,
		burst:   float64(burst),
		buckets: make(map[string]*hostBucket),
	}
}

// Wait bloquea hasta que haya un token disponible para host o hasta
// que ctx se cancele. Devuelve parametros.ErrRateLimitExceeded
// envuelto junto al error de contexto si la espera expira.
func (l *HostRateLimiter) Wait(ctx context.Context, host string) error {
	if l == nil || l.rate <= 0 || host == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := strings.ToLower(host)

	for {
		wait, ok := l.take(key)
		if ok {
			return nil
		}
		if wait <= 0 {
			wait = time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w: %w", parametros.ErrRateLimitExceeded, ctx.Err())
		case <-timer.C:
		}
	}
}

// take intenta consumir un token. Si no hay, devuelve cuánto hay que
// esperar SIN actualizar el timestamp del bucket (el refill se acumula
// durante la espera).
func (l *HostRateLimiter) take(host string) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	l.cleanupLocked(now)

	b := l.buckets[host]
	if b == nil {
		b = &hostBucket{tokens: l.burst, last: now}
		l.buckets[host] = b
	}

	// Refill proporcional al tiempo transcurrido.
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += elapsed.Seconds() * l.rate
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
	}

	if b.tokens >= 1 {
		b.tokens--
		b.last = now
		return 0, true
	}

	need := (1 - b.tokens) / l.rate
	return time.Duration(need * float64(time.Second)), false
}

// cleanupLocked purga buckets ociosos cuando el mapa crece demasiado.
// Caller debe tener l.mu adquirido.
func (l *HostRateLimiter) cleanupLocked(now time.Time) {
	if len(l.buckets) < rateLimiterCleanupThreshold {
		return
	}
	for host, b := range l.buckets {
		if now.Sub(b.last) > rateLimiterIdleTTL {
			delete(l.buckets, host)
		}
	}
}

// LenBuckets expone el tamaño actual del mapa (tests/diagnóstico).
func (l *HostRateLimiter) LenBuckets() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
