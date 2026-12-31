package progress

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// RetryOptions define la configuración para el RetryPool.
type RetryOptions struct {
	NumWorkers       int              // Número R de workers dedicados a reintentos
	QueueSize        int              // Capacidad máxima de la cola (acotada también por MemoryLimitMB)
	MemoryLimitMB    int              // Límite de RAM en MB para tareas pendientes de reintento (default 512)
	AvgLineBytes     int              // Peso estimado por línea para acotar QueueSize
	BlockOnFull      bool             // Si es true, EnqueueContext espera con ctx cuando la cola/RAM está llena
	DropOnFull       bool             // Si es true, descarta (y cuenta en Overflow/DLX) si la cola está llena
	MaxAttempts      int              // Intentos máximos por línea (default 3)
	InitialBackoff   time.Duration    // Espera inicial para el primer reintento (default 10ms)
	MaxBackoff       time.Duration    // Techo del backoff exponencial (default 500ms)
	ControlPlane     *Plane           // Plano de control P/C/G (opcional)
	DeadLetterSink   *DeadLetterSink  // Sink para fallos definitivos o desbordamiento
	IsRetryableClass IsRetryableError // Función clasificadora de errores
	MemoryBudget     *memoryBudget    // Presupuesto compartido opcional
}

// RetryPool gestiona los workers dedicados a reintentar líneas fallidas fuera del hot path principal,
// con cola acotada en ítems y bytes (MemoryLimitMB) y cierre idempotente libre de deadlocks.
type RetryPool struct {
	opts       RetryOptions
	queue      chan *RetryTask
	budget     *memoryBudget
	processFn  ProcessFunc
	dlx        *DeadLetterSink
	plane      *Plane
	classifier IsRetryableError

	closed    atomic.Bool
	stopCh    chan struct{}
	closeOnce sync.Once
	sendWg    sync.WaitGroup
	drainMu   sync.Mutex

	retryEnqueued  atomic.Uint64
	retrySuccess   atomic.Uint64
	retryFailedDLX atomic.Uint64
	retryOverflow  atomic.Uint64
}

// NewRetryPool crea una nueva instancia de RetryPool acotada por ítems y MemoryLimitMB.
func NewRetryPool(opts RetryOptions, fn ProcessFunc) *RetryPool {
	if opts.NumWorkers <= 0 {
		opts.NumWorkers = 1
	}
	if opts.MemoryLimitMB <= 0 {
		opts.MemoryLimitMB = DefaultMemoryLimitMB
	}
	memBytes := int64(opts.MemoryLimitMB) * 1024 * 1024
	if opts.BudgetOrDefault() != nil {
		// reutiliza presupuesto si fue provisto
	}
	budget := opts.MemoryBudget
	if budget == nil {
		budget = newMemoryBudget(opts.MemoryLimitMB)
	} else if budget.LimitBytes() > 0 {
		memBytes = budget.LimitBytes()
	}

	avg := opts.AvgLineBytes
	if avg <= 0 {
		avg = 256
	}
	maxItemsByMem := int((memBytes / 2) / estimateLineWeight(avg))
	if maxItemsByMem < 1 {
		maxItemsByMem = 1
	}

	if opts.QueueSize <= 0 {
		opts.QueueSize = 5000
	}
	if opts.QueueSize > maxItemsByMem {
		opts.QueueSize = maxItemsByMem
	}

	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 3
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = 10 * time.Millisecond
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 500 * time.Millisecond
	}
	if opts.IsRetryableClass == nil {
		opts.IsRetryableClass = DefaultRetryableClassifier
	}
	if opts.DeadLetterSink == nil {
		opts.DeadLetterSink = NewDeadLetterSink(nil)
	}

	return &RetryPool{
		opts:       opts,
		queue:      make(chan *RetryTask, opts.QueueSize),
		budget:     budget,
		processFn:  fn,
		dlx:        opts.DeadLetterSink,
		plane:      opts.ControlPlane,
		classifier: opts.IsRetryableClass,
		stopCh:     make(chan struct{}),
	}
}

func (o RetryOptions) BudgetOrDefault() *memoryBudget {
	return o.MemoryBudget
}

// Queue retorna el canal subyacente de reintentos.
func (p *RetryPool) Queue() chan *RetryTask {
	return p.queue
}

// DrainQueue drena las líneas pendientes en la cola de reintentos y las escribe en el bufio.Writer.
func (p *RetryPool) DrainQueue(w *bufio.Writer) error {
	p.drainMu.Lock()
	defer p.drainMu.Unlock()

drainLoop:
	for {
		select {
		case task, ok := <-p.queue:
			if !ok {
				break drainLoop
			}
			if task != nil {
				if p.budget != nil {
					p.budget.Release(estimateLineWeight(len(task.Line.Content)))
				}
				if _, err := w.Write(task.Line.Content); err != nil {
					return err
				}
				if _, err := w.WriteString("\n"); err != nil {
					return err
				}
			}
		default:
			break drainLoop
		}
	}
	return nil
}

// Enqueue intenta encolar una tarea para reintento de forma no bloqueante y Thread-Safe.
func (p *RetryPool) Enqueue(task *RetryTask) bool {
	return p.EnqueueContext(context.Background(), task)
}

// EnqueueContext encola una tarea de reintento respetando MemoryLimitMB, BlockOnFull/DropOnFull y ctx.Done().
func (p *RetryPool) EnqueueContext(ctx context.Context, task *RetryTask) bool {
	if p == nil || task == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}

	recordReject := func(reason string) {
		p.retryOverflow.Add(1)
		p.dlx.Record(RecordItem{
			Line:        task.Line,
			Attempt:     task.Attempt,
			MaxAttempts: task.MaxAttempts,
			LastError:   task.LastError,
			Reason:      reason,
		})
	}

	if p.closed.Load() {
		recordReject("retry_pool_closed")
		return false
	}

	p.sendWg.Add(1)
	defer p.sendWg.Done()

	if p.closed.Load() {
		recordReject("retry_pool_closed")
		return false
	}

	if task.MaxAttempts <= 0 {
		task.MaxAttempts = p.opts.MaxAttempts
	}

	weight := estimateLineWeight(len(task.Line.Content))
	block := p.opts.BlockOnFull && !p.opts.DropOnFull

	if p.budget != nil {
		if block {
			if err := p.budget.AcquireWithStop(ctx, weight, p.stopCh); err != nil {
				if p.closed.Load() {
					recordReject("retry_pool_closed")
				} else {
					recordReject("retry_queue_canceled")
				}
				return false
			}
		} else {
			if !p.budget.TryAcquire(weight) {
				recordReject("retry_memory_overflow")
				return false
			}
		}
	}

	if block {
		select {
		case <-p.stopCh:
			if p.budget != nil {
				p.budget.Release(weight)
			}
			recordReject("retry_pool_closed")
			return false
		case <-ctx.Done():
			if p.budget != nil {
				p.budget.Release(weight)
			}
			recordReject("retry_queue_canceled")
			return false
		case p.queue <- task:
			p.retryEnqueued.Add(1)
			return true
		}
	}

	select {
	case <-p.stopCh:
		if p.budget != nil {
			p.budget.Release(weight)
		}
		recordReject("retry_pool_closed")
		return false
	case p.queue <- task:
		p.retryEnqueued.Add(1)
		return true
	default:
		if p.budget != nil {
			p.budget.Release(weight)
		}
		recordReject("retry_queue_overflow")
		return false
	}
}

// Start inicia los R workers de reintento.
func (p *RetryPool) Start(ctx context.Context, resultQueue chan<- *ChunkResult, wg *sync.WaitGroup) {
	if ctx == nil {
		ctx = context.Background()
	}
	wg.Add(p.opts.NumWorkers)
	for i := 0; i < p.opts.NumWorkers; i++ {
		go func() {
			defer wg.Done()
			p.workerLoop(ctx, resultQueue)
		}()
	}
}

func (p *RetryPool) workerLoop(ctx context.Context, resultQueue chan<- *ChunkResult) {
	for {
		select {
		case <-ctx.Done():
			return
		case task, ok := <-p.queue:
			if !ok {
				return
			}
			if task != nil {
				p.processRetryTask(ctx, task, resultQueue)
			}
		}
	}
}

func (p *RetryPool) processRetryTask(ctx context.Context, task *RetryTask, resultQueue chan<- *ChunkResult) {
	weight := estimateLineWeight(len(task.Line.Content))
	released := false
	releaseOnce := func() {
		if !released && p.budget != nil {
			released = true
			p.budget.Release(weight)
		}
	}
	defer releaseOnce()

	for {
		if p.plane != nil {
			if err := p.plane.WaitIfPaused(ctx); err != nil {
				return
			}
		}

		task.Attempt++

		if task.Attempt > 1 {
			backoff := time.Duration(float64(p.opts.InitialBackoff) * math.Pow(2, float64(task.Attempt-2)))
			if backoff > p.opts.MaxBackoff {
				backoff = p.opts.MaxBackoff
			}

			backoffTimer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				backoffTimer.Stop()
				return
			case <-backoffTimer.C:
			}
		}

		var out []byte
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic in retry processFn: %v", r)
				}
			}()
			out, err = p.processFn(&task.Line)
		}()

		if err == nil {
			p.retrySuccess.Add(1)
			res := &ChunkResult{
				SequenceID: 0,
				Results: []LineResult{
					{
						LineID:  task.Line.ID,
						Success: true,
						Output:  out,
						Err:     nil,
					},
				},
			}

			select {
			case <-ctx.Done():
				return
			case resultQueue <- res:
			}
			return
		}

		task.LastError = err
		if task.Attempt < task.MaxAttempts && p.classifier(err) {
			// Intentar re-encolar de forma NO bloqueante bajo sendWg para sincronizar con Close()
			// y evitar self-deadlock cuando p.queue está llena.
			p.sendWg.Add(1)
			sent := false
			if !p.closed.Load() {
				select {
				case p.queue <- task:
					p.retryEnqueued.Add(1)
					released = true // propiedad transferida al siguiente worker en cola
					sent = true
				default:
				}
			}
			p.sendWg.Done()
			if sent {
				return
			}
			// Cola llena o cerrando: continuar reintento inline manteniendo el peso en p.budget.
			continue
		}

		p.retryFailedDLX.Add(1)
		p.dlx.Record(RecordItem{
			Line:        task.Line,
			Attempt:     task.Attempt,
			MaxAttempts: task.MaxAttempts,
			LastError:   task.LastError,
			Reason:      "max_attempts_exceeded",
		})
		return
	}
}

// MetricsSnapshot retorna un desglose de las métricas acumuladas del subsistema de reintentos.
type MetricsSnapshot struct {
	Enqueued  uint64
	Success   uint64
	FailedDLX uint64
	Overflow  uint64
}

// Metrics retorna la captura actual de contadores de reintento.
func (p *RetryPool) Metrics() MetricsSnapshot {
	return MetricsSnapshot{
		Enqueued:  p.retryEnqueued.Load(),
		Success:   p.retrySuccess.Load(),
		FailedDLX: p.retryFailedDLX.Load(),
		Overflow:  p.retryOverflow.Load(),
	}
}

// Close cierra el canal de reintentos de forma idempotente sin deadlocks con productores bloqueados.
func (p *RetryPool) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		close(p.stopCh)
		p.sendWg.Wait()
		close(p.queue)
	})
}
