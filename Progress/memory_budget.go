package progress

import (
	"context"
	"sync"
	"sync/atomic"
)

const (
	// DefaultMemoryLimitMB es el presupuesto por defecto de datos vivos en colas y chunks (512 MB).
	DefaultMemoryLimitMB = 512

	// lineStructOverheadBytes estima el costo en memoria de un Line + LineResult en cola.
	lineStructOverheadBytes = 128
)

// memoryBudget controla el presupuesto de RAM en bytes de los datos vivos en colas y chunks.
// Cuando se alcanza el límite, los productores (reader) bloquean en Acquire(ctx, n) hasta que
// los consumidores (workers/sink) liberen memoria con Release(n). Los workers nunca se bloquean aquí.
type memoryBudget struct {
	limitBytes int64
	usedAtomic atomic.Int64
	mu         sync.Mutex
	usedBytes  int64
	notifyCh   chan struct{}
}

func newMemoryBudget(limitMB int) *memoryBudget {
	if limitMB <= 0 {
		limitMB = DefaultMemoryLimitMB
	}
	return &memoryBudget{
		limitBytes: int64(limitMB) * 1024 * 1024,
		notifyCh:   make(chan struct{}),
	}
}

func (mb *memoryBudget) LimitBytes() int64 {
	if mb == nil {
		return 0
	}
	return mb.limitBytes
}

func (mb *memoryBudget) UsedBytes() int64 {
	if mb == nil {
		return 0
	}
	return mb.usedAtomic.Load()
}

func (mb *memoryBudget) PressureRatio() float64 {
	if mb == nil || mb.limitBytes <= 0 {
		return 0
	}
	return float64(mb.usedAtomic.Load()) / float64(mb.limitBytes)
}

// Acquire reserva n bytes del presupuesto, bloqueándose respetando ctx.Done() si se supera el límite.
// Si usedBytes == 0, permite al menos 1 ítem aunque supere el límite para evitar deadlock con líneas gigantes.
func (mb *memoryBudget) Acquire(ctx context.Context, n int64) error {
	return mb.AcquireWithStop(ctx, n, nil)
}

// AcquireWithStop es como Acquire pero también desbloquea si stopCh se cierra.
func (mb *memoryBudget) AcquireWithStop(ctx context.Context, n int64, stopCh <-chan struct{}) error {
	if mb == nil || n <= 0 || mb.limitBytes <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-stopCh:
			return context.Canceled
		default:
		}

		mb.mu.Lock()
		if mb.usedBytes+n <= mb.limitBytes || mb.usedBytes == 0 {
			mb.usedBytes += n
			mb.usedAtomic.Store(mb.usedBytes)
			mb.mu.Unlock()
			return nil
		}
		ch := mb.notifyCh
		mb.mu.Unlock()

		select {
		case <-stopCh:
			return context.Canceled
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// TryAcquire intenta reservar n bytes sin bloquear.
func (mb *memoryBudget) TryAcquire(n int64) bool {
	if mb == nil || n <= 0 || mb.limitBytes <= 0 {
		return true
	}
	mb.mu.Lock()
	defer mb.mu.Unlock()
	if mb.usedBytes+n <= mb.limitBytes || mb.usedBytes == 0 {
		mb.usedBytes += n
		mb.usedAtomic.Store(mb.usedBytes)
		return true
	}
	return false
}

// Release libera n bytes previamente adquiridos y despierta a lectores esperando.
func (mb *memoryBudget) Release(n int64) {
	if mb == nil || n <= 0 {
		return
	}
	mb.mu.Lock()
	mb.usedBytes -= n
	if mb.usedBytes < 0 {
		mb.usedBytes = 0
	}
	mb.usedAtomic.Store(mb.usedBytes)
	close(mb.notifyCh)
	mb.notifyCh = make(chan struct{})
	mb.mu.Unlock()
}

// Reset reinicia el contador de bytes usados y despierta lectores pendientes.
func (mb *memoryBudget) Reset() {
	if mb == nil {
		return
	}
	mb.mu.Lock()
	mb.usedBytes = 0
	mb.usedAtomic.Store(0)
	close(mb.notifyCh)
	mb.notifyCh = make(chan struct{})
	mb.mu.Unlock()
}

func estimateLineWeight(contentLen int) int64 {
	if contentLen < 0 {
		contentLen = 0
	}
	return int64(contentLen) + lineStructOverheadBytes
}

func computeChunkWeight(chk *Chunk) int64 {
	if chk == nil {
		return 0
	}
	if chk.trackedBytes > 0 {
		return chk.trackedBytes
	}
	var total int64
	for i := range chk.Lines {
		total += estimateLineWeight(len(chk.Lines[i].Content))
	}
	return total
}

// computeQueueCaps deriva la capacidad de lineQueue y chunkQueue a partir del número de workers,
// el límite de RAM y el tamaño medio real de cada línea (nunca un tope ciego que ignore el peso).
func computeQueueCaps(numWorkers int, memoryLimitBytes int64, avgLineBytes int, maxChunkSize int) (lineCap int, chunkCap int) {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	if memoryLimitBytes <= 0 {
		memoryLimitBytes = int64(DefaultMemoryLimitMB) * 1024 * 1024
	}
	if avgLineBytes <= 0 {
		avgLineBytes = 128
	}
	if maxChunkSize <= 0 {
		maxChunkSize = 1000
	}

	perLine := int64(avgLineBytes) + lineStructOverheadBytes
	// Reservar como máximo la mitad del MemoryLimit para ítems encolados en lineQueue.
	memLineCap := int((memoryLimitBytes / 2) / perLine)
	if memLineCap < 1 {
		memLineCap = 1
	}

	desiredLineCap := numWorkers * 4
	if desiredLineCap < 16 {
		desiredLineCap = 16
	}

	lineCap = desiredLineCap
	if memLineCap < lineCap {
		lineCap = memLineCap
	}
	if lineCap < 1 {
		lineCap = 1
	}

	// chunkQueue acotada también por presupuesto de RAM (hasta 25% del MemoryLimit)
	approxChunkBytes := perLine * int64(maxChunkSize)
	if approxChunkBytes < perLine {
		approxChunkBytes = perLine
	}
	memChunkCap := int((memoryLimitBytes / 4) / approxChunkBytes)
	if memChunkCap < 2 {
		memChunkCap = 2
	}

	desiredChunkCap := numWorkers * 2
	if desiredChunkCap < 4 {
		desiredChunkCap = 4
	}
	if desiredChunkCap > 1024 {
		desiredChunkCap = 1024
	}

	chunkCap = desiredChunkCap
	if memChunkCap < chunkCap {
		chunkCap = memChunkCap
	}
	if chunkCap < 2 {
		chunkCap = 2
	}

	return lineCap, chunkCap
}
