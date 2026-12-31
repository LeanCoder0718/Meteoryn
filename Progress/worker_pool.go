package progress

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ErrPoolAlreadyStarted indica que Start fue llamado más de una vez sobre la misma instancia de WorkerPool.
var ErrPoolAlreadyStarted = errors.New("progress: WorkerPool ya fue iniciado (Start solo puede llamarse una vez)")

// WorkloadType define el perfil de carga de trabajo del procesamiento cuando NumWorkers <= 0.
type WorkloadType string

const (
	WorkloadCPU WorkloadType = "cpu" // Default automático: NumCPU
	WorkloadIO  WorkloadType = "io"  // Default automático: NumCPU * 8
)

const spawnBatchSize = 50

// WorkerOptions contiene los parámetros de configuración requeridos para el WorkerPool.
type WorkerOptions struct {
	NumWorkers     int                // Número de workers pedidos por el usuario (>0 se respeta exactamente; <=0 usa default por Workload)
	Workload       WorkloadType       // Perfil de carga para default automático cuando NumWorkers <= 0
	ForceWorkers   bool               // Conservado por compatibilidad (NumWorkers > 0 siempre se respeta sin recortes)
	MemoryLimitMB  int                // Tope de RAM en MB para colas y chunks vivos (default 512 MB)
	AvgLineBytes   int                // Estimación del tamaño medio de línea para dimensionar lineQueue
	FineCheckpoint bool               // Si es true, actualiza el checkpoint por cada línea (default false para evitar contención)
	ControlPlane   *Plane             // Plano de control P/C/G para pausar/reanudar
	Checkpoint     *Tracker           // Tracker para registrar el progreso por worker
	RetryPool      *RetryPool         // Subsistema desacoplado para encolamiento de reintentos
	Collector      *Collector         // Recolector atómico de throughput (RABCOUNT)
	ChunkPool      *ChunkPool         // Pool sync.Pool para reciclado de chunks
	Scheduler      *AdaptiveScheduler // Programador adaptativo opcional
	RateLimiter    RateLimiter        // Limitador de tasa (RPS) opcional
	RampUpDelay    time.Duration      // Espera de arranque suave por lote cuando NumWorkers > 200 (default 5ms si no se fija)
	RampUpDelaySet bool               // Indica si RampUpDelay fue configurado explícitamente por el caller (incluso 0)
	MemoryBudget   *memoryBudget      // Presupuesto compartido interno opcional

	// Reintentos en caliente: el mismo worker reintenta la línea ahí mismo con
	// backoff exponencial en vez de dejarla esperando a la siguiente ronda.
	// 0 = desactivado (las fallas van directo al spool de la siguiente ronda).
	InlineRetryAttempts   int              // Reintentos extra por línea (default 0)
	InlineRetryBackoff    time.Duration    // Backoff base del primer reintento (default 100ms, ×2 por intento)
	InlineRetryMaxBackoff time.Duration    // Techo del backoff (default 5s)
	InlineRetryClassifier IsRetryableError // Qué errores ameritan reintento en caliente (nil = todos)

	// InjectCountryContext envuelve el ctx de cada línea con line.Context(ctx)
	// para que GeoRoute.CountryFromContext(ctx) devuelva el país detectado.
	// Solo aplica a processCtxFn (NewWorkerPoolCtx / ProcessCtx).
	InjectCountryContext bool
}

// GoroutineMetrics encapsula los contadores de estado de workers y chunks.
type GoroutineMetrics struct {
	Configured        int
	Active            int
	TotalSpawned      int
	Busy              int
	Free              int
	Paused            int
	Blocked           int
	Finished          int
	RuntimeGoroutines int
	WorkerUtilization float64
	AllocMB           float64
	GCCPUFraction     float64

	TotalChunks     uint64
	PendingChunks   int
	ProcessedChunks uint64
	ActiveChunks    int
	InlineRetries   uint64
}

// WorkerPool administra la colección de W goroutines persistentes del Worker Pool.
type WorkerPool struct {
	numWorkers      atomic.Int64
	initialWorkers  int
	opts            WorkerOptions
	processFn       ProcessFunc
	processCtxFn    ProcessFuncCtx
	busyWorkers     atomic.Int64
	blockedWorkers  atomic.Int64
	spawnedWorkers  atomic.Int64 // Actualmente vivas dentro de workerLoop
	totalSpawned    atomic.Int64 // Total acumulado lanzadas en la ejecución
	finishedWorkers atomic.Int64
	activeChunks    atomic.Int64
	processedChunks atomic.Uint64
	inlineRetries   atomic.Uint64

	// Escalado de concurrencia en caliente
	scaleDown    atomic.Int64
	nextWorkerID atomic.Int64

	started    atomic.Bool
	dispActive atomic.Bool
	closed     atomic.Bool
	stopOnce   sync.Once
	cancelFunc context.CancelFunc

	ctx         context.Context
	chunkQueue  <-chan *Chunk
	resultQueue chan<- *ChunkResult
	wg          *sync.WaitGroup
	budget      *memoryBudget
	mu          sync.Mutex

	// Único camino de ejecución: despacho fino por ítem en lineQueue acotada por peso
	lineQueue chan lineTask
	dispDone  chan struct{}
}

type lineTask struct {
	ct      *chunkTracker
	line    Line
	lineIdx int
}

type chunkTracker struct {
	seqID        uint64
	results      []LineResult
	remaining    atomic.Int32
	trackedBytes int64
}

// --- Cached runtime.ReadMemStats (máximo 1 vez por segundo, nunca por línea) ---
var (
	cachedMem   runtime.MemStats
	lastMemRead time.Time
	memCacheMu  sync.Mutex
	memCacheTTL = 1 * time.Second

	cachedNumGoroutines int
	lastGoroutineRead   time.Time
	goroutineCacheMu    sync.Mutex
	goroutineCacheTTL   = 1 * time.Second
)

func getCachedMemStats() runtime.MemStats {
	memCacheMu.Lock()
	defer memCacheMu.Unlock()
	if time.Since(lastMemRead) >= memCacheTTL || lastMemRead.IsZero() {
		runtime.ReadMemStats(&cachedMem)
		lastMemRead = time.Now()
	}
	return cachedMem
}

func getCachedNumGoroutines() int {
	goroutineCacheMu.Lock()
	defer goroutineCacheMu.Unlock()
	if time.Since(lastGoroutineRead) >= goroutineCacheTTL || lastGoroutineRead.IsZero() {
		cachedNumGoroutines = runtime.NumGoroutine()
		lastGoroutineRead = time.Now()
	}
	return cachedNumGoroutines
}

func defaultWorkersForWorkload(w WorkloadType) int {
	numCPU := runtime.NumCPU()
	if numCPU <= 0 {
		numCPU = 1
	}
	if w == WorkloadCPU {
		return numCPU
	}
	return numCPU * 8
}

// NewWorkerPool crea un WorkerPool con ProcessFunc clásica.
// Si opts.NumWorkers > 0, se respeta exactamente sin recortes ni techos ocultos.
func NewWorkerPool(opts WorkerOptions, fn ProcessFunc) *WorkerPool {
	var ctxFn ProcessFuncCtx
	if fn != nil {
		ctxFn = func(_ context.Context, line *Line) ([]byte, error) {
			return fn(line)
		}
	}
	wp := newWorkerPoolInternal(opts, fn, ctxFn)
	return wp
}

// NewWorkerPoolCtx crea un WorkerPool con soporte nativo de context.Context en la función de proceso.
func NewWorkerPoolCtx(opts WorkerOptions, fn ProcessFuncCtx) *WorkerPool {
	var plainFn ProcessFunc
	if fn != nil {
		plainFn = func(line *Line) ([]byte, error) {
			return fn(context.Background(), line)
		}
	}
	return newWorkerPoolInternal(opts, plainFn, fn)
}

func newWorkerPoolInternal(opts WorkerOptions, fn ProcessFunc, ctxFn ProcessFuncCtx) *WorkerPool {
	finalWorkers := opts.NumWorkers
	if finalWorkers <= 0 {
		finalWorkers = defaultWorkersForWorkload(opts.Workload)
	}
	opts.NumWorkers = finalWorkers

	if opts.MemoryLimitMB <= 0 {
		opts.MemoryLimitMB = DefaultMemoryLimitMB
	}
	if !opts.RampUpDelaySet && opts.RampUpDelay <= 0 && finalWorkers > 200 {
		opts.RampUpDelay = 5 * time.Millisecond
	}

	budget := opts.MemoryBudget
	if budget == nil {
		budget = newMemoryBudget(opts.MemoryLimitMB)
	}

	wp := &WorkerPool{
		initialWorkers: finalWorkers,
		opts:           opts,
		processFn:      fn,
		processCtxFn:   ctxFn,
		budget:         budget,
	}
	wp.numWorkers.Store(int64(finalWorkers))
	return wp
}

// Options retorna una copia de las opciones del pool.
func (p *WorkerPool) Options() WorkerOptions {
	opts := p.opts
	opts.NumWorkers = int(p.numWorkers.Load())
	return opts
}

// NumWorkers retorna el número W de goroutines configuradas.
func (p *WorkerPool) NumWorkers() int {
	return int(p.numWorkers.Load())
}

// CurrentWorkers retorna el número objetivo de workers activos en el pool.
func (p *WorkerPool) CurrentWorkers() int {
	return int(p.numWorkers.Load())
}

// TotalSpawned retorna el total acumulado de goroutines worker lanzadas durante la ejecución.
func (p *WorkerPool) TotalSpawned() int {
	return int(p.totalSpawned.Load())
}

// LineQueueCap retorna la capacidad asignada a lineQueue tras Start().
func (p *WorkerPool) LineQueueCap() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cap(p.lineQueue)
}

// LineQueueLen retorna el número actual de tareas encoladas en lineQueue.
func (p *WorkerPool) LineQueueLen() int {
	p.mu.Lock()
	q := p.lineQueue
	p.mu.Unlock()
	if q == nil {
		return 0
	}
	return len(q)
}

// tryClaimScaleDown reclama atómicamente una unidad de reducción sin permitir jamás valores negativos.
func (p *WorkerPool) tryClaimScaleDown() bool {
	for {
		cur := p.scaleDown.Load()
		if cur <= 0 {
			return false
		}
		if p.scaleDown.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

// AddWorkers suma delta goroutines reales al pool (sin topes artificiales).
// Respeta el ciclo de vida del WaitGroup y lanza las nuevas goroutines en lotes de 50 con Gosched.
func (p *WorkerPool) AddWorkers(delta int) int {
	if delta <= 0 {
		return int(p.numWorkers.Load())
	}

	p.mu.Lock()
	if !p.started.Load() || p.ctx == nil || p.wg == nil {
		p.numWorkers.Add(int64(delta))
		res := int(p.numWorkers.Load())
		p.mu.Unlock()
		return res
	}
	if p.closed.Load() || !p.dispActive.Load() {
		res := int(p.numWorkers.Load())
		p.mu.Unlock()
		return res
	}

	// Primero absorber tokens pendientes de scaleDown si existieran
	toSpawn := delta
	for toSpawn > 0 {
		curDown := p.scaleDown.Load()
		if curDown <= 0 {
			break
		}
		if p.scaleDown.CompareAndSwap(curDown, curDown-1) {
			toSpawn--
		}
	}

	p.numWorkers.Add(int64(delta))
	if toSpawn > 0 {
		// Contabilizar en WaitGroup antes de soltar el lock mientras el dispatcher sigue activo
		p.wg.Add(toSpawn)
	}
	ctx := p.ctx
	wg := p.wg
	resultQueue := p.resultQueue
	baseID := int(p.nextWorkerID.Add(int64(toSpawn))) - toSpawn
	newTotal := int(p.numWorkers.Load())
	p.mu.Unlock()

	if toSpawn > 0 {
		for i := 0; i < toSpawn; i++ {
			id := baseID + i
			go func(workerID int) {
				defer wg.Done()
				p.workerLoop(ctx, workerID, resultQueue)
			}(id)

			if (i+1)%spawnBatchSize == 0 && i < toSpawn-1 {
				runtime.Gosched()
			}
		}
	}
	return newTotal
}

// RemoveWorkers reduce delta goroutines en caliente de forma suave (mínimo 1 worker).
// Nunca deja scaleDown negativo.
func (p *WorkerPool) RemoveWorkers(delta int) int {
	if delta <= 0 {
		return int(p.numWorkers.Load())
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	current := p.numWorkers.Load()
	if current <= 1 {
		return int(current)
	}
	actualDelta := int64(delta)
	if current-actualDelta < 1 {
		actualDelta = current - 1
	}
	if actualDelta <= 0 {
		return int(current)
	}

	p.numWorkers.Add(-actualDelta)
	if p.started.Load() {
		p.scaleDown.Add(actualDelta)
	}
	return int(p.numWorkers.Load())
}

// Start lanza exactamente W workers con despacho fino por línea.
// Start es de un solo uso: una segunda llamada retorna ErrPoolAlreadyStarted.
func (p *WorkerPool) Start(ctx context.Context, chunkQueue <-chan *Chunk, resultQueue chan<- *ChunkResult, wg *sync.WaitGroup) error {
	if !p.started.CompareAndSwap(false, true) {
		return ErrPoolAlreadyStarted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if wg == nil {
		return errors.New("progress: wg no puede ser nil en WorkerPool.Start")
	}

	poolCtx, poolCancel := context.WithCancel(ctx)

	p.mu.Lock()
	p.ctx = poolCtx
	p.cancelFunc = poolCancel
	p.chunkQueue = chunkQueue
	p.resultQueue = resultQueue
	p.wg = wg
	total := int(p.numWorkers.Load())
	if total <= 0 {
		total = 1
		p.numWorkers.Store(1)
	}

	memBytes := int64(p.opts.MemoryLimitMB) * 1024 * 1024
	if p.budget != nil && p.budget.LimitBytes() > 0 {
		memBytes = p.budget.LimitBytes()
	}
	lineCap, _ := computeQueueCaps(total, memBytes, p.opts.AvgLineBytes, DefaultMaxChunkSize)
	p.lineQueue = make(chan lineTask, lineCap)
	p.dispDone = make(chan struct{})
	p.dispActive.Store(true)
	p.mu.Unlock()

	delay := p.opts.RampUpDelay
	p.nextWorkerID.Store(int64(total))

	// Contabilizar 1 (dispatcher) + 1 (spawner) + total (workers) ANTES de retornar de Start()
	// para que wg.Wait() jamás corra una data race contra wg.Add().
	wg.Add(2 + total)

	// 1. Dispatcher único: lee chunks, copia líneas a lineTask, y recicla chk inmediatamente al ChunkPool.
	go func() {
		defer wg.Done()
		defer func() {
			p.mu.Lock()
			p.dispActive.Store(false)
			p.mu.Unlock()
		}()
		defer close(p.lineQueue)
		defer close(p.dispDone)

		for {
			if p.opts.ControlPlane != nil {
				if err := p.opts.ControlPlane.WaitIfPaused(poolCtx); err != nil {
					return
				}
			}

			select {
			case <-poolCtx.Done():
				return
			case chk, ok := <-chunkQueue:
				if !ok {
					return
				}
				if chk == nil {
					continue
				}
				nLines := len(chk.Lines)
				if nLines == 0 {
					if p.opts.ChunkPool != nil {
						p.opts.ChunkPool.Put(chk)
					}
					continue
				}

				chunkWeight := chk.trackedBytes
				if chunkWeight == 0 && p.budget != nil {
					// Si el reader personalizado (ej. SliceReader) no adquirió presupuesto, adquirir aquí.
					chunkWeight = computeChunkWeight(chk)
					if err := p.budget.Acquire(poolCtx, chunkWeight); err != nil {
						if p.opts.ChunkPool != nil {
							p.opts.ChunkPool.Put(chk)
						}
						return
					}
				}

				// Copiar líneas para los lineTask y reciclar chk inmediatamente
				seqID := chk.SequenceID
				linesCopy := make([]Line, nLines)
				copy(linesCopy, chk.Lines)

				if p.opts.ChunkPool != nil {
					p.opts.ChunkPool.Put(chk)
				}

				p.activeChunks.Add(1)
				ct := &chunkTracker{
					seqID:        seqID,
					results:      make([]LineResult, nLines),
					trackedBytes: chunkWeight,
				}
				ct.remaining.Store(int32(nLines))

				for i := 0; i < nLines; i++ {
					if p.opts.ControlPlane != nil {
						if err := p.opts.ControlPlane.WaitIfPaused(poolCtx); err != nil {
							undispatched := int32(nLines - i)
							if ct.remaining.Add(-undispatched) == 0 {
								p.activeChunks.Add(-1)
								if p.budget != nil && ct.trackedBytes > 0 {
									p.budget.Release(ct.trackedBytes)
								}
							}
							return
						}
					}

					task := lineTask{
						ct:      ct,
						line:    linesCopy[i],
						lineIdx: i,
					}
					select {
					case <-poolCtx.Done():
						undispatched := int32(nLines - i)
						if ct.remaining.Add(-undispatched) == 0 {
							p.activeChunks.Add(-1)
							if p.budget != nil && ct.trackedBytes > 0 {
								p.budget.Release(ct.trackedBytes)
							}
						}
						return
					case p.lineQueue <- task:
					}
				}
			}
		}
	}()

	// 2. Spawner en lotes de 50 con Gosched y RampUpDelay por lote (nunca recorta N).
	go func() {
		defer wg.Done()

		var rampTimer *time.Timer
		if delay > 0 {
			rampTimer = time.NewTimer(delay)
			rampTimer.Stop()
			defer rampTimer.Stop()
		}

		launched := 0
		for launched < total {
			select {
			case <-poolCtx.Done():
				// Liberar slots contabilizados no lanzados para no colgar wg.Wait()
				for ; launched < total; launched++ {
					wg.Done()
				}
				return
			default:
			}

			batchEnd := launched + spawnBatchSize
			if batchEnd > total {
				batchEnd = total
			}
			for i := launched; i < batchEnd; i++ {
				go func(workerID int) {
					defer wg.Done()
					p.workerLoop(poolCtx, workerID, resultQueue)
				}(i)
			}
			launched = batchEnd

			if launched < total {
				runtime.Gosched()
				if rampTimer != nil {
					rampTimer.Reset(delay)
					select {
					case <-poolCtx.Done():
						for ; launched < total; launched++ {
							wg.Done()
						}
						return
					case <-rampTimer.C:
					}
				}
			}
		}
	}()

	return nil
}

// Stop / Close detiene el pool de forma idempotente (seguro llamarlo múltiples veces).
func (p *WorkerPool) Stop() {
	if p == nil {
		return
	}
	p.stopOnce.Do(func() {
		p.closed.Store(true)
		p.mu.Lock()
		cancel := p.cancelFunc
		p.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	})
}

// Close es un alias idempotente de Stop.
func (p *WorkerPool) Close() error {
	p.Stop()
	return nil
}

// DrainPendingLines extrae y escribe en w cualquier línea encolada que aún no haya sido procesada.
func (p *WorkerPool) DrainPendingLines(w *bufio.Writer) error {
	p.mu.Lock()
	q := p.lineQueue
	p.mu.Unlock()

	if q == nil {
		return nil
	}

	for {
		select {
		case task, ok := <-q:
			if !ok {
				return nil
			}
			if _, err := w.Write(task.line.Content); err != nil {
				return err
			}
			if _, err := w.WriteString("\n"); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func (p *WorkerPool) workerLoop(ctx context.Context, workerID int, resultQueue chan<- *ChunkResult) {
	p.totalSpawned.Add(1)
	p.spawnedWorkers.Add(1)
	defer func() {
		p.spawnedWorkers.Add(-1)
		p.finishedWorkers.Add(1)
	}()

	for {
		if p.tryClaimScaleDown() {
			return
		}

		if p.opts.ControlPlane != nil {
			p.blockedWorkers.Add(1)
			err := p.opts.ControlPlane.WaitIfPaused(ctx)
			p.blockedWorkers.Add(-1)
			if err != nil {
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case task, ok := <-p.lineQueue:
			if !ok {
				return
			}

			if p.opts.ControlPlane != nil {
				p.blockedWorkers.Add(1)
				err := p.opts.ControlPlane.WaitIfPaused(ctx)
				p.blockedWorkers.Add(-1)
				if err != nil {
					p.recordAbortedTask(ctx, task, err, resultQueue)
					return
				}
			}

			if p.opts.RateLimiter != nil {
				p.blockedWorkers.Add(1)
				err := p.opts.RateLimiter.Wait(ctx)
				p.blockedWorkers.Add(-1)
				if err != nil {
					p.recordAbortedTask(ctx, task, err, resultQueue)
					return
				}
			}

			if p.opts.FineCheckpoint && p.opts.Checkpoint != nil {
				p.opts.Checkpoint.UpdateWorkerLine(workerID, task.line)
			}

			p.busyWorkers.Add(1)
			startLine := time.Now()

			var out []byte
			var err error
			maxTries := 1 + p.opts.InlineRetryAttempts
			for try := 1; ; try++ {
				out, err = p.invokeLine(ctx, &task.line)
				if err == nil || try >= maxTries || !p.isInlineRetryable(err) {
					break
				}
				p.inlineRetries.Add(1)
				if !p.waitInlineBackoff(ctx, try) {
					p.busyWorkers.Add(-1)
					p.recordAbortedTask(ctx, task, ctx.Err(), resultQueue)
					return
				}
				if p.opts.RateLimiter != nil {
					p.blockedWorkers.Add(1)
					werr := p.opts.RateLimiter.Wait(ctx)
					p.blockedWorkers.Add(-1)
					if werr != nil {
						p.busyWorkers.Add(-1)
						p.recordAbortedTask(ctx, task, werr, resultQueue)
						return
					}
				}
			}

			p.busyWorkers.Add(-1)
			elapsed := time.Since(startLine)

			if p.opts.Scheduler != nil {
				p.opts.Scheduler.RecordLatency(elapsed)
			}
			if p.opts.Collector != nil {
				p.opts.Collector.RecordLatency(elapsed)
				p.opts.Collector.IncrProcessedLines(1)
			}

			if err != nil {
				if p.opts.RetryPool != nil {
					p.opts.RetryPool.EnqueueContext(ctx, &RetryTask{
						Line:        task.line,
						Attempt:     1,
						MaxAttempts: p.opts.RetryPool.opts.MaxAttempts,
						LastError:   err,
					})
				}
				task.ct.results[task.lineIdx] = LineResult{
					LineID:  task.line.ID,
					Line:    task.line,
					Success: false,
					Output:  nil,
					Err:     err,
				}
			} else {
				task.ct.results[task.lineIdx] = LineResult{
					LineID:  task.line.ID,
					Line:    task.line,
					Success: true,
					Output:  out,
					Err:     nil,
				}
			}

			if p.opts.FineCheckpoint && p.opts.Checkpoint != nil {
				p.opts.Checkpoint.ClearWorkerProgress(workerID)
			}

			p.completeTask(ctx, task.ct, resultQueue)
		}
	}
}

// invokeLine ejecuta processFn/processCtxFn con recuperación de panic.
func (p *WorkerPool) invokeLine(ctx context.Context, line *Line) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			out, err = nil, fmt.Errorf("panic in processFn: %v", r)
		}
	}()
	if p.processCtxFn != nil {
		if p.opts.InjectCountryContext {
			ctx = line.Context(ctx)
		}
		return p.processCtxFn(ctx, line)
	}
	return p.processFn(line)
}

// isInlineRetryable decide si un error amerita reintento en caliente.
func (p *WorkerPool) isInlineRetryable(err error) bool {
	if p.opts.InlineRetryClassifier != nil {
		return p.opts.InlineRetryClassifier(err)
	}
	return DefaultRetryableClassifier(err)
}

// waitInlineBackoff espera el backoff exponencial del intento try (1-based).
// Retorna false si el contexto se cancela durante la espera.
func (p *WorkerPool) waitInlineBackoff(ctx context.Context, try int) bool {
	base := p.opts.InlineRetryBackoff
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	max := p.opts.InlineRetryMaxBackoff
	if max <= 0 {
		max = 5 * time.Second
	}
	shift := try - 1
	if shift > 6 { // base<<6 ya supera cualquier max razonable; evita overflow
		shift = 6
	}
	d := base << shift
	if d <= 0 || d > max {
		d = max
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (p *WorkerPool) recordAbortedTask(ctx context.Context, task lineTask, err error, resultQueue chan<- *ChunkResult) {
	if p.opts.RetryPool != nil {
		p.opts.RetryPool.EnqueueContext(ctx, &RetryTask{
			Line:        task.line,
			Attempt:     1,
			MaxAttempts: p.opts.RetryPool.opts.MaxAttempts,
			LastError:   err,
		})
	}
	task.ct.results[task.lineIdx] = LineResult{
		LineID:  task.line.ID,
		Line:    task.line,
		Success: false,
		Output:  nil,
		Err:     err,
	}
	p.completeTask(ctx, task.ct, resultQueue)
}

func (p *WorkerPool) completeTask(ctx context.Context, ct *chunkTracker, resultQueue chan<- *ChunkResult) {
	if ct.remaining.Add(-1) != 0 {
		return
	}

	p.activeChunks.Add(-1)
	p.processedChunks.Add(1)

	chunkRes := &ChunkResult{
		SequenceID:   ct.seqID,
		Results:      ct.results,
		trackedBytes: ct.trackedBytes,
	}

	select {
	case <-ctx.Done():
		if p.budget != nil && chunkRes.trackedBytes > 0 {
			p.budget.Release(chunkRes.trackedBytes)
			chunkRes.trackedBytes = 0
		}
	case resultQueue <- chunkRes:
	}
}

// GetGoroutineMetrics retorna la métrica en tiempo real de goroutines y chunks.
func (p *WorkerPool) GetGoroutineMetrics(chunkQueueLen int) GoroutineMetrics {
	busy := int(p.busyWorkers.Load())
	if busy < 0 {
		busy = 0
	}
	blocked := int(p.blockedWorkers.Load())
	if blocked < 0 {
		blocked = 0
	}
	fin := int(p.finishedWorkers.Load())
	configured := int(p.numWorkers.Load())
	active := int(p.spawnedWorkers.Load())
	if active < 0 {
		active = 0
	}
	free := active - busy - blocked
	if free < 0 {
		free = 0
	}

	paused := 0
	if p.opts.ControlPlane != nil && p.opts.ControlPlane.IsPaused() {
		paused = active
		busy = 0
		free = 0
	}

	m := getCachedMemStats()
	allocMB := float64(m.Alloc) / (1024 * 1024)
	gcCPU := m.GCCPUFraction * 100.0
	numGoroutines := getCachedNumGoroutines()

	utilization := 0.0
	if configured > 0 {
		utilization = (float64(busy) / float64(configured)) * 100.0
		if utilization > 100.0 {
			utilization = 100.0
		}
	}

	activeC := int(p.activeChunks.Load())
	if activeC < 0 {
		activeC = 0
	}
	processedC := p.processedChunks.Load()
	totalC := processedC + uint64(chunkQueueLen) + uint64(activeC)

	return GoroutineMetrics{
		Configured:        configured,
		Active:            active,
		TotalSpawned:      int(p.totalSpawned.Load()),
		Busy:              busy,
		Free:              free,
		Paused:            paused,
		Blocked:           blocked,
		Finished:          fin,
		RuntimeGoroutines: numGoroutines,
		WorkerUtilization: utilization,
		AllocMB:           allocMB,
		GCCPUFraction:     gcCPU,
		TotalChunks:       totalC,
		PendingChunks:     chunkQueueLen,
		ProcessedChunks:   processedC,
		ActiveChunks:      activeC,
		InlineRetries:     p.inlineRetries.Load(),
	}
}
