package progress

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"sync"
)

// LineResult representa el resultado del procesamiento de una línea individual.
type LineResult struct {
	LineID  uint64
	Line    Line // Línea original preservada para trazabilidad y reintentos por rondas
	Success bool
	Output  []byte
	Err     error
}

// ChunkResult representa el resultado consolidado del procesamiento de un bloque contiguo de líneas.
type ChunkResult struct {
	SequenceID   uint64
	Results      []LineResult
	trackedBytes int64
}

// ProcessFunc es la función inyectable de procesamiento por línea.
type ProcessFunc func(line *Line) ([]byte, error)

// ProcessFuncCtx es la variante de ProcessFunc que recibe explícitamente el context.Context
// para permitir cancelación cooperativa inmediata durante I/O o red.
type ProcessFuncCtx func(ctx context.Context, line *Line) ([]byte, error)

// SinkInterface define la abstracción consumidora del resultQueue.
type SinkInterface interface {
	Run(ctx context.Context, resultQueue <-chan *ChunkResult) (Stats, error)
}

// ResultHandler define la función manejadora de salida por chunk procesado.
type ResultHandler func(res *ChunkResult) error

// LineCollectorFunc define la firma para recolectar líneas fallidas para la siguiente ronda.
type LineCollectorFunc func(line Line, err error)

// WriterSink consume los ChunkResult del canal de salida de forma desacoplada.
type WriterSink struct {
	handler   ResultHandler
	collector LineCollectorFunc
	budget    *memoryBudget
}

// NewWriterSink crea un nuevo WriterSink.
func NewWriterSink(h ResultHandler) *WriterSink {
	return &WriterSink{handler: h}
}

// SetCollector asigna una función opcional para recolectar líneas fallidas por ronda.
func (s *WriterSink) SetCollector(c LineCollectorFunc) {
	s.collector = c
}

// SetMemoryBudget vincula el memoryBudget para liberar RAM al consumir cada ChunkResult.
func (s *WriterSink) SetMemoryBudget(mb *memoryBudget) {
	s.budget = mb
}

// Run procesa en bucle todos los resultados emitidos hacia resultQueue.
func (s *WriterSink) Run(ctx context.Context, resultQueue <-chan *ChunkResult) (Stats, error) {
	var stats Stats
	for {
		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		case res, ok := <-resultQueue:
			if !ok {
				return stats, nil
			}
			if res != nil {
				stats.TotalChunks++
				isRetry := (res.SequenceID == 0)

				if !isRetry {
					stats.TotalLines += uint64(len(res.Results))
				}

				for _, lr := range res.Results {
					if lr.Success {
						stats.SuccessLines++
						if isRetry && stats.FailedLines > 0 {
							stats.FailedLines--
						}
					} else {
						if !isRetry {
							stats.FailedLines++
						}
						if s.collector != nil {
							s.collector(lr.Line, lr.Err)
						}
					}
				}
				if s.handler != nil {
					if err := s.handler(res); err != nil {
						s.releaseResultBytes(res)
						return stats, err
					}
				}

				s.releaseResultBytes(res)
			}
		}
	}
}

func (s *WriterSink) releaseResultBytes(res *ChunkResult) {
	if res == nil {
		return
	}
	for i := range res.Results {
		res.Results[i].Line.Content = nil
		res.Results[i].Output = nil
	}
	res.Results = nil
	if s.budget != nil && res.trackedBytes > 0 {
		s.budget.Release(res.trackedBytes)
		res.trackedBytes = 0
	}
}

// DefaultSinkFlushBytes define el umbral por defecto de auto-flush en disco (4 MB).
// En caso de fallo abrupto (SIGKILL o corte eléctrico) antes de llamar a Close(),
// como máximo pueden perderse los bytes pendientes en buffer aún no volcados (<= FlushEveryBytes).
const DefaultSinkFlushBytes = 4 * 1024 * 1024

// FileSink provee escritura thread-safe línea por línea sobre un archivo o io.Writer,
// garantizando mediante mutex que dos writers concurrentes nunca partan una línea en dos.
// Realiza Flush automático cada FlushEveryBytes (default 4 MB) y Flush+Close idempotente en Close().
type FileSink struct {
	mu              sync.Mutex
	writer          io.Writer
	closer          io.Closer
	buf             *bufio.Writer
	flushEveryBytes int64
	unflushedBytes  int64
	totalWritten    int64
	closed          bool
	closeOnce       sync.Once
	closeErr        error
}

// NewFileSink abre o crea el archivo de salida y retorna un FileSink seguro para múltiples writers.
// Si flushEveryMB <= 0 usa DefaultSinkFlushBytes (4 MB).
func NewFileSink(filePath string, flushEveryMB int) (*FileSink, error) {
	f, err := os.Create(filePath)
	if err != nil {
		return nil, fmt.Errorf("progress: error creando sink archivo %s: %w", filePath, err)
	}
	flushBytes := int64(flushEveryMB) * 1024 * 1024
	if flushBytes <= 0 {
		flushBytes = DefaultSinkFlushBytes
	}
	return &FileSink{
		writer:          f,
		closer:          f,
		buf:             bufio.NewWriterSize(f, 256*1024),
		flushEveryBytes: flushBytes,
	}, nil
}

// NewWriterFileSink crea un FileSink sobre cualquier io.Writer existente (útil para tests o pipes).
func NewWriterFileSink(w io.Writer, flushEveryBytes int64) *FileSink {
	if flushEveryBytes <= 0 {
		flushEveryBytes = DefaultSinkFlushBytes
	}
	var c io.Closer
	if cl, ok := w.(io.Closer); ok {
		c = cl
	}
	return &FileSink{
		writer:          w,
		closer:          c,
		buf:             bufio.NewWriterSize(w, 64*1024),
		flushEveryBytes: flushEveryBytes,
	}
}

// WriteLine escribe una línea completa (con '\n' al final) de forma atómica bajo mutex,
// evitando que goroutines concurrentes mezclen fragmentos de líneas.
func (fs *FileSink) WriteLine(line []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	if fs.closed {
		return os.ErrClosed
	}

	n1, err := fs.buf.Write(line)
	if n1 > 0 {
		fs.unflushedBytes += int64(n1)
		fs.totalWritten += int64(n1)
	}
	if err != nil {
		return err
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		if err := fs.buf.WriteByte('\n'); err != nil {
			return err
		}
		fs.unflushedBytes++
		fs.totalWritten++
	}

	if fs.flushEveryBytes > 0 && fs.unflushedBytes >= fs.flushEveryBytes {
		if err := fs.buf.Flush(); err != nil {
			return err
		}
		fs.unflushedBytes = 0
	}
	return nil
}

// Flush fuerza el volcado del buffer a disco/writer de forma thread-safe.
func (fs *FileSink) Flush() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.closed || fs.buf == nil {
		return nil
	}
	err := fs.buf.Flush()
	if err == nil {
		fs.unflushedBytes = 0
	}
	return err
}

// TotalWritten retorna los bytes totales escritos hasta el momento.
func (fs *FileSink) TotalWritten() int64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.totalWritten
}

// Close vacía el buffer y cierra el archivo subyacente de forma idempotente.
func (fs *FileSink) Close() error {
	if fs == nil {
		return nil
	}
	fs.closeOnce.Do(func() {
		fs.mu.Lock()
		fs.closed = true
		if fs.buf != nil {
			if fErr := fs.buf.Flush(); fErr != nil {
				fs.closeErr = fErr
			}
			fs.unflushedBytes = 0
		}
		if fs.closer != nil {
			if cErr := fs.closer.Close(); cErr != nil && fs.closeErr == nil {
				fs.closeErr = cErr
			}
		}
		fs.mu.Unlock()
	})
	return fs.closeErr
}

// Stats contiene el resumen cuantitativo acumulado del pipeline al finalizar la ejecución.
type Stats struct {
	TotalChunks  uint64
	TotalLines   uint64
	SuccessLines uint64
	FailedLines  uint64
}
