package httpclient

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ============================================================
// LATENCY TRACKER POR HOST
// ============================================================
//
// LatencyTracker guarda una ventana deslizante de latencias por
// host (p50/p95/p99 on-demand). Una instancia compartida vía
// WithLatencyTracker consolida métricas de todas las sesiones del
// pool. La ventana es un ring buffer por host: memoria acotada y
// percentiles baratos de calcular bajo demanda.

const (
	defaultLatencyWindow = 512
	// latencyHostLimit acota el mapa de hosts: cada entrada retiene
	// una ventana de `window` int64 (~4KB). Sin límite, un target que
	// rote hosts (CDN, wildcard DNS) acumularía memoria para siempre.
	latencyHostLimit = 2048
	// latencyHostIdleTTL: una ventana sin muestras durante este tiempo
	// es candidata a purga cuando el mapa está saturado.
	latencyHostIdleTTL = 10 * time.Minute
)

// LatencyPercentiles resume la ventana de un host.
type LatencyPercentiles struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Avg   float64 `json:"avg_ms"`
}

type hostLatencyWindow struct {
	mu       sync.Mutex
	samples  []int64      // milisegundos, ring buffer
	head     int          // próxima posición de escritura
	count    int          // muestras válidas
	lastSeen atomic.Int64 // unixnano del último Record
}

func (w *hostLatencyWindow) add(ms int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.samples == nil {
		return
	}
	w.samples[w.head] = ms
	w.head = (w.head + 1) % len(w.samples)
	if w.count < len(w.samples) {
		w.count++
	}
	w.lastSeen.Store(time.Now().UnixNano())
}

func (w *hostLatencyWindow) snapshot() []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]int64, w.count)
	copy(out, w.samples[:w.count])
	return out
}

const (
	latencyShards     = 64
	latencyShardLimit = latencyHostLimit / latencyShards // por shard (~2048 total)
)

type latencyShard struct {
	mu        sync.Mutex
	perHost   map[string]*hostLatencyWindow
	lastPrune time.Time
}

// LatencyTracker es thread-safe y sharded (64 particiones).
type LatencyTracker struct {
	window int
	shards [latencyShards]latencyShard
}

// NewLatencyTracker crea un tracker con ventana de `window` muestras
// por host. window <= 0 usa defaultLatencyWindow.
func NewLatencyTracker(window int) *LatencyTracker {
	if window <= 0 {
		window = defaultLatencyWindow
	}
	t := &LatencyTracker{
		window: window,
	}
	for i := range t.shards {
		t.shards[i].perHost = make(map[string]*hostLatencyWindow)
	}
	return t
}

// Record añade una latencia (cualquier intento, éxito o error de
// transporte) para host.
func (t *LatencyTracker) Record(host string, d time.Duration) {
	if t == nil || host == "" {
		return
	}
	sh := &t.shards[hostShardIdx(host)]
	sh.mu.Lock()
	w := sh.perHost[host]
	if w == nil {
		w = &hostLatencyWindow{samples: make([]int64, t.window)}
		w.lastSeen.Store(time.Now().UnixNano())
		sh.perHost[host] = w
	}
	if len(sh.perHost) > latencyShardLimit {
		t.pruneShardLocked(sh)
	}
	sh.mu.Unlock()
	ms := d.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	w.add(ms)
}

// pruneShardLocked elimina ventanas sin actividad reciente.
// Caller debe tener sh.mu adquirido.
func (t *LatencyTracker) pruneShardLocked(sh *latencyShard) {
	now := time.Now()
	if !sh.lastPrune.IsZero() && now.Sub(sh.lastPrune) < 30*time.Second {
		return
	}
	cutoff := now.Add(-latencyHostIdleTTL).UnixNano()
	for h, w := range sh.perHost {
		if w != nil && w.lastSeen.Load() < cutoff {
			delete(sh.perHost, h)
		}
	}
	if len(sh.perHost) > latencyShardLimit {
		sh.lastPrune = now
	} else {
		sh.lastPrune = time.Time{}
	}
}

// Percentiles calcula p50/p95/p99/avg sobre la ventana actual de host.
func (t *LatencyTracker) Percentiles(host string) LatencyPercentiles {
	if t == nil {
		return LatencyPercentiles{}
	}
	sh := &t.shards[hostShardIdx(host)]
	sh.mu.Lock()
	w := sh.perHost[host]
	sh.mu.Unlock()
	if w == nil {
		return LatencyPercentiles{}
	}
	samples := w.snapshot()
	if len(samples) == 0 {
		return LatencyPercentiles{}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

	var sum int64
	for _, v := range samples {
		sum += v
	}
	return LatencyPercentiles{
		Count: len(samples),
		P50:   percentileOf(samples, 50),
		P95:   percentileOf(samples, 95),
		P99:   percentileOf(samples, 99),
		Avg:   float64(sum) / float64(len(samples)),
	}
}

// Hosts devuelve los hosts con muestras registradas.
func (t *LatencyTracker) Hosts() []string {
	if t == nil {
		return nil
	}
	var out []string
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		for h := range sh.perHost {
			out = append(out, h)
		}
		sh.mu.Unlock()
	}
	return out
}

// Snapshot devuelve percentiles de todos los hosts registrados.
func (t *LatencyTracker) Snapshot() map[string]LatencyPercentiles {
	out := make(map[string]LatencyPercentiles)
	for _, h := range t.Hosts() {
		out[h] = t.Percentiles(h)
	}
	return out
}

// percentileOf usa nearest-rank sobre samples ya ordenados.
func percentileOf(sorted []int64, p int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p*len(sorted) + 99) / 100 // ceil(p/100 * n)
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return float64(sorted[idx-1])
}
