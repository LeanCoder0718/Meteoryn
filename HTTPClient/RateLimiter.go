package httpclient

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

// ============================================================
// RATE LIMITER â€” TOKEN BUCKET POR HOST
// ============================================================
//
// HostRateLimiter limita la tasa de peticiones por host destino usando
// un token bucket por clave (host[:port] en minÃºsculas). Es thread-safe
// y no requiere dependencias externas.
//
// ratePerSec <= 0 desactiva el limiter (Wait retorna nil siempre).
// burst <= 0 usa 1. El bucket arranca lleno: las primeras `burst`
// peticiones salen sin espera y luego se regula a ratePerSec.
//
// Los buckets ociosos se purgan de forma oportunista cuando el mapa
// crece demasiado, evitando fugas de memoria con miles de hosts.

const (
	rateLimiterShards           = 64
	rateLimiterCleanupThreshold = 64 // por shard (~4096 total)
	rateLimiterIdleTTL          = 10 * time.Minute
)

type hostBucket struct {
	tokens float64
	last   time.Time
}

type rateLimiterShard struct {
	mu          sync.Mutex
	buckets     map[string]*hostBucket
	lastCleanup time.Time
}

// HostRateLimiter distribuye tokens por host de forma concurrente y sharded (64 particiones).
type HostRateLimiter struct {
	rate   float64 // tokens por segundo
	burst  float64
	shards [rateLimiterShards]rateLimiterShard
}

// NewHostRateLimiter crea un limiter por host. ratePerSec es la tasa
// sostenida en peticiones/segundo; burst es el mÃ¡ximo de rÃ¡faga.
func NewHostRateLimiter(ratePerSec float64, burst int) *HostRateLimiter {
	if burst <= 0 {
		burst = 1
	}
	l := &HostRateLimiter{
		rate:  ratePerSec,
		burst: float64(burst),
	}
	for i := range l.shards {
		l.shards[i].buckets = make(map[string]*hostBucket)
	}
	return l
}

func hostShardIdx(host string) int {
	var h uint32 = 2166136261
	for i := 0; i < len(host); i++ {
		h ^= uint32(host[i])
		h *= 16777619
	}
	return int(h & (rateLimiterShards - 1))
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

	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		wait, ok := l.take(key)
		if ok {
			return nil
		}
		if wait <= 0 {
			wait = time.Millisecond
		}
		if timer == nil {
			timer = time.NewTimer(wait)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(wait)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", parametros.ErrRateLimitExceeded, ctx.Err())
		case <-timer.C:
		}
	}
}

// take intenta consumir un token. Si no hay, devuelve cuÃ¡nto hay que
// esperar y actualiza el timestamp del bucket para evitar doble conteo
// de elapsed bajo contenciÃ³n concurrente.
func (l *HostRateLimiter) take(host string) (time.Duration, bool) {
	sh := &l.shards[hostShardIdx(host)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	now := time.Now()
	l.cleanupShardLocked(sh, now)

	b := sh.buckets[host]
	if b == nil {
		b = &hostBucket{tokens: l.burst, last: now}
		sh.buckets[host] = b
	}

	// Refill proporcional al tiempo transcurrido.
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += elapsed.Seconds() * l.rate
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.last = now
	}

	if b.tokens >= 1 {
		b.tokens--
		return 0, true
	}

	need := (1 - b.tokens) / l.rate
	return time.Duration(need * float64(time.Second)), false
}

// cleanupShardLocked purga buckets ociosos cuando el shard crece demasiado.
// Caller debe tener sh.mu adquirido.
func (l *HostRateLimiter) cleanupShardLocked(sh *rateLimiterShard, now time.Time) {
	if len(sh.buckets) < rateLimiterCleanupThreshold {
		return
	}
	if !sh.lastCleanup.IsZero() && now.Sub(sh.lastCleanup) < 30*time.Second {
		return
	}
	for host, b := range sh.buckets {
		if now.Sub(b.last) > rateLimiterIdleTTL {
			delete(sh.buckets, host)
		}
	}
	if len(sh.buckets) >= rateLimiterCleanupThreshold {
		sh.lastCleanup = now
	} else {
		sh.lastCleanup = time.Time{}
	}
}

// LenBuckets expone el tamaÃ±o actual del mapa (tests/diagnÃ³stico).
func (l *HostRateLimiter) LenBuckets() int {
	if l == nil {
		return 0
	}
	total := 0
	for i := range l.shards {
		sh := &l.shards[i]
		sh.mu.Lock()
		total += len(sh.buckets)
		sh.mu.Unlock()
	}
	return total
}
