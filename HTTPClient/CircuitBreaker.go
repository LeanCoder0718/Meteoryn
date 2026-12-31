package httpclient

import (
	"sync"
	"time"
)

// ============================================================
// CIRCUIT BREAKER POR HOST
// ============================================================
//
// HostCircuitBreaker evita martillar un host que está fallando de
// forma sostenida (proxy caído, origen saturado, WAF activo). Tras
// `threshold` fallos consecutivos el circuito se abre durante
// `cooldown`; las peticiones se rechazan localmente con
// ErrCircuitOpen sin tocar la red. Al expirar el cooldown el
// circuito se cierra solo (half-open simple: la siguiente petición
// decide).
//
// Qué cuenta como fallo lo decide el caller (Session): típicamente
// errores de transporte y respuestas 5xx. Los 4xx NO cuentan — son
// respuestas válidas del servidor, no señal de infraestructura.
//
// Una instancia compartida (vía WithCircuitBreaker) da aislamiento
// por host para todo el pool: si identity-api.vix.com está caído,
// vix.com sigue funcionando.

const (
	circuitShards = 64
	// circuitHostLimit acota el mapa de estados por shard (~1024 total).
	circuitHostLimit = 16
	// circuitHostIdleTTL: un estado sin actividad reciente es
	// candidato a purga cuando el mapa está saturado.
	circuitHostIdleTTL = 10 * time.Minute
)

type hostCircuitState struct {
	failures int
	openedAt time.Time
	lastSeen time.Time
}

type circuitShard struct {
	mu        sync.Mutex
	states    map[string]*hostCircuitState
	lastPrune time.Time
}

// HostCircuitBreaker es thread-safe, sharded (64 particiones) y pensado para compartirse.
type HostCircuitBreaker struct {
	threshold int
	cooldown  time.Duration
	shards    [circuitShards]circuitShard
}

// NewHostCircuitBreaker crea un breaker por host.
// threshold <= 0 desactiva el breaker (Allow siempre true).
func NewHostCircuitBreaker(threshold int, cooldown time.Duration) *HostCircuitBreaker {
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	b := &HostCircuitBreaker{
		threshold: threshold,
		cooldown:  cooldown,
	}
	for i := range b.shards {
		b.shards[i].states = make(map[string]*hostCircuitState)
	}
	return b
}

// Allow indica si se puede intentar una petición a host ahora.
// Si el circuito está abierto devuelve false (fail-fast local).
func (b *HostCircuitBreaker) Allow(host string) bool {
	if b == nil || b.threshold <= 0 {
		return true
	}
	now := time.Now()
	sh := &b.shards[hostShardIdx(host)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	st, ok := sh.states[host]
	if !ok || st.openedAt.IsZero() {
		return true
	}
	if now.Sub(st.openedAt) >= b.cooldown {
		// Cooldown expirado: cerrar y dejar pasar (half-open).
		st.openedAt = time.Time{}
		st.failures = 0
		st.lastSeen = now
		return true
	}
	return false
}

// Record registra el resultado de un intento para host.
// failed=true cuenta como fallo; failed=false resetea la racha.
func (b *HostCircuitBreaker) Record(host string, failed bool) {
	if b == nil || b.threshold <= 0 {
		return
	}
	sh := &b.shards[hostShardIdx(host)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	now := time.Now()
	st := sh.states[host]
	if st == nil {
		st = &hostCircuitState{}
		sh.states[host] = st
	}
	st.lastSeen = now
	if len(sh.states) > circuitHostLimit {
		b.pruneShardLocked(sh, now)
	}
	if !failed {
		st.failures = 0
		return
	}
	st.failures++
	if st.failures >= b.threshold {
		st.failures = 0
		st.openedAt = now
	}
}

// pruneShardLocked elimina estados sin actividad reciente. Solo corre
// cuando el shard supera circuitHostLimit. Caller debe tener sh.mu.
func (b *HostCircuitBreaker) pruneShardLocked(sh *circuitShard, now time.Time) {
	if !sh.lastPrune.IsZero() && now.Sub(sh.lastPrune) < 30*time.Second {
		return
	}
	cutoff := now.Add(-circuitHostIdleTTL)
	for h, st := range sh.states {
		if st != nil && st.lastSeen.Before(cutoff) {
			delete(sh.states, h)
		}
	}
	if len(sh.states) > circuitHostLimit {
		sh.lastPrune = now
	} else {
		sh.lastPrune = time.Time{}
	}
}

// IsOpen informa si el circuito de host está abierto ahora mismo sin mutar estado.
func (b *HostCircuitBreaker) IsOpen(host string) bool {
	if b == nil || b.threshold <= 0 {
		return false
	}
	now := time.Now()
	sh := &b.shards[hostShardIdx(host)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	st, ok := sh.states[host]
	if !ok || st == nil || st.openedAt.IsZero() {
		return false
	}
	return now.Sub(st.openedAt) < b.cooldown
}
