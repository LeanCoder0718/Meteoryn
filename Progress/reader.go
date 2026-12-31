package progress

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const (
	// DefaultReaderBufferSize es el tamaño por defecto de bufio.Reader (256 KB).
	DefaultReaderBufferSize = 256 * 1024

	// DefaultMaxLineBytes es el límite máximo permitido por línea (1 MB).
	DefaultMaxLineBytes = 1024 * 1024

	// DefaultMaxChunkSize es el tope por defecto de líneas por chunk (1000).
	DefaultMaxChunkSize = 1000
)

// ErrLineTooLong se retorna cuando una línea en el archivo de entrada supera MaxLineBytes.
var ErrLineTooLong = errors.New("progress: la línea excede MaxLineBytes")

// ReaderOptions contiene la configuración requerida para inicializar FileReader.
type ReaderOptions struct {
	BufferSize   int                // Tamaño en bytes del buffer de lectura bufio (default 256KB)
	ChunkSize    int                // Tamaño inicial de líneas por chunk (default 1000)
	MaxLineBytes int                // Tamaño máximo permitido por línea (default 1MB)
	ChunkPool    *ChunkPool         // Pool sync.Pool para reciclar asignaciones de chunks
	Scheduler    *AdaptiveScheduler // Programador adaptativo opcional
	MemoryBudget *memoryBudget      // Presupuesto de memoria opcional para backpressure
	Context      context.Context    // Contexto por defecto para NextChunk()
}

// FileReader administra la lectura de archivos .txt mediante bufio.Reader en una única goroutine de streaming.
type FileReader struct {
	file         *os.File
	bufReader    *bufio.Reader
	pool         *ChunkPool
	sched        *AdaptiveScheduler
	budget       *memoryBudget
	ctx          context.Context
	chunkSize    int
	maxLineBytes int
	currLineID   uint64
	currSeqID    uint64
	seekOffset   int64
	bytesReadAcc int64
	fileSize     int64  // Tamaño total del archivo para estimar items restantes
	totalLines   uint64 // Líneas leídas hasta ahora
	lineBuf      []byte // Buffer reutilizable para readLineBytes (evita allocs por línea)

	closeOnce sync.Once
	closeErr  error
}

// NewFileReader abre el archivo especificado y retorna un FileReader listo para streaming.
func NewFileReader(filePath string, opts ReaderOptions) (*FileReader, error) {
	if opts.BufferSize <= 0 {
		opts.BufferSize = DefaultReaderBufferSize
	}
	if opts.ChunkSize <= 0 {
		opts.ChunkSize = DefaultMaxChunkSize
	}
	if opts.MaxLineBytes <= 0 {
		opts.MaxLineBytes = DefaultMaxLineBytes
	}
	if opts.ChunkPool == nil {
		opts.ChunkPool = NewChunkPool(opts.ChunkSize)
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}

	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("error al abrir archivo fuente: %w", err)
	}

	var fileSize int64
	if info, statErr := f.Stat(); statErr == nil {
		fileSize = info.Size()
	}

	return &FileReader{
		file:         f,
		bufReader:    bufio.NewReaderSize(f, opts.BufferSize),
		pool:         opts.ChunkPool,
		sched:        opts.Scheduler,
		budget:       opts.MemoryBudget,
		ctx:          ctx,
		chunkSize:    opts.ChunkSize,
		maxLineBytes: opts.MaxLineBytes,
		fileSize:     fileSize,
		lineBuf:      make([]byte, 0, 512),
	}, nil
}

// SetContext asigna el context usado por NextChunk() cuando se invoca sin parámetro context.
func (r *FileReader) SetContext(ctx context.Context) {
	if ctx != nil {
		r.ctx = ctx
	}
}

// SetMemoryBudget asigna el controlador de presupuesto de RAM para aplicar backpressure en NextChunk.
func (r *FileReader) SetMemoryBudget(mb *memoryBudget) {
	r.budget = mb
}

// SampleAvgLineBytes inspecciona sin avanzar el cursor (Peek hasta 128 KB) para estimar
// el tamaño medio de línea y dimensionar las colas acorde al peso real.
func (r *FileReader) SampleAvgLineBytes() int {
	if r == nil || r.bufReader == nil {
		return 128
	}
	peekSize := 128 * 1024
	if r.bufReader.Size() < peekSize {
		peekSize = r.bufReader.Size()
	}
	peekBytes, err := r.bufReader.Peek(peekSize)
	if err != nil && err != io.EOF && err != bufio.ErrBufferFull && len(peekBytes) == 0 {
		return 128
	}
	if len(peekBytes) == 0 {
		return 128
	}
	lines := bytes.Count(peekBytes, []byte{'\n'})
	if lines <= 0 {
		// Línea larga sin salto en los primeros bytes inspeccionados
		return len(peekBytes)
	}
	avg := len(peekBytes) / lines
	if avg < 16 {
		avg = 16
	}
	return avg
}

// SeekToOffset reposiciona el cursor del archivo y del buffer al offset especificado en bytes.
// ADVERTENCIA: SeekToOffset NO es concurrente con NextChunk y debe llamarse únicamente antes
// de iniciar la lectura o tras detenerla por completo.
func (r *FileReader) SeekToOffset(offset int64) error {
	if offset < 0 {
		return fmt.Errorf("offset invalido: %d", offset)
	}
	_, err := r.file.Seek(offset, io.SeekStart)
	if err != nil {
		return fmt.Errorf("error haciendo Seek en archivo fuente: %w", err)
	}
	r.bufReader.Reset(r.file)
	r.seekOffset = offset
	r.bytesReadAcc = offset
	r.totalLines = 0
	return nil
}

// NextChunk lee el siguiente bloque contiguo de líneas respetando el contexto configurado.
// Si la cola o el presupuesto de RAM están llenos, espera respetando ctx.Done().
func (r *FileReader) NextChunk() (*Chunk, error) {
	return r.NextChunkContext(r.ctx)
}

// NextChunkContext lee el siguiente bloque contiguo de líneas en streaming respetando ctx y el presupuesto de RAM.
func (r *FileReader) NextChunkContext(ctx context.Context) (*Chunk, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	targetChunkSize := r.chunkSize
	if r.sched != nil {
		remaining := 0
		if r.totalLines > 0 && r.fileSize > 0 {
			bytesSinceSeek := r.bytesReadAcc - r.seekOffset
			if bytesSinceSeek > 0 {
				avgBytesPerLine := float64(bytesSinceSeek) / float64(r.totalLines)
				remainingBytes := r.fileSize - r.bytesReadAcc
				if remainingBytes > 0 && avgBytesPerLine > 0 {
					remaining = int(float64(remainingBytes) / avgBytesPerLine)
				}
			}
		}
		targetChunkSize = r.sched.CurrentChunkSize(remaining)
	}
	if targetChunkSize <= 0 {
		targetChunkSize = 1
	}

	var maxChunkBytes int64
	if r.budget != nil && r.budget.LimitBytes() > 0 {
		maxChunkBytes = r.budget.LimitBytes() / 4
		if maxChunkBytes < int64(r.maxLineBytes) {
			maxChunkBytes = int64(r.maxLineBytes)
		}
	}

	chk := r.pool.Get()
	r.currSeqID++
	chk.SequenceID = r.currSeqID
	chk.StartOffset = r.bytesReadAcc

	linesRead := 0
	var chunkTrackedBytes int64

	releaseChunkOnErr := func() {
		if r.budget != nil && chunkTrackedBytes > 0 {
			r.budget.Release(chunkTrackedBytes)
			chunkTrackedBytes = 0
		}
		r.pool.Put(chk)
	}

	for linesRead < targetChunkSize {
		if err := ctx.Err(); err != nil {
			if linesRead > 0 {
				break
			}
			releaseChunkOnErr()
			return nil, err
		}

		lineBytes, isEOF, err := r.readLineBytes()
		if err != nil && err != io.EOF {
			if linesRead > 0 && !errors.Is(err, ErrLineTooLong) {
				break
			}
			releaseChunkOnErr()
			return nil, err
		}

		trimmed := bytes.TrimSpace(lineBytes)
		if len(trimmed) > 0 {
			weight := estimateLineWeight(len(trimmed))
			if r.budget != nil {
				if err := r.budget.Acquire(ctx, weight); err != nil {
					if linesRead > 0 {
						break
					}
					releaseChunkOnErr()
					return nil, err
				}
				chunkTrackedBytes += weight
			}

			r.currLineID++
			r.totalLines++
			// Única alloc por línea: copia exacta al payload de Line
			copiedContent := make([]byte, len(trimmed))
			copy(copiedContent, trimmed)

			chk.Lines = append(chk.Lines, Line{
				ID:      r.currLineID,
				Content: copiedContent,
			})
			linesRead++
		}

		if isEOF {
			break
		}
		if maxChunkBytes > 0 && chunkTrackedBytes >= maxChunkBytes && linesRead > 0 {
			break
		}
	}

	chk.EndOffset = r.bytesReadAcc
	chk.trackedBytes = chunkTrackedBytes

	if len(chk.Lines) == 0 {
		releaseChunkOnErr()
		return nil, io.EOF
	}

	return chk, nil
}

// readLineBytes lee una línea completa reutilizando r.lineBuf y validando MaxLineBytes sin crecer sin límite.
func (r *FileReader) readLineBytes() ([]byte, bool, error) {
	r.lineBuf = r.lineBuf[:0]
	isEOF := false
	maxAllowedRaw := r.maxLineBytes + 2 // margen para \r\n antes del trim

	for {
		slice, err := r.bufReader.ReadSlice('\n')
		n := len(slice)
		r.bytesReadAcc += int64(n)
		if len(r.lineBuf)+n > maxAllowedRaw {
			return nil, false, fmt.Errorf("%w (%d bytes)", ErrLineTooLong, r.maxLineBytes)
		}

		r.lineBuf = append(r.lineBuf, slice...)

		if err == nil {
			break
		}

		if err == bufio.ErrBufferFull {
			continue
		}

		if err == io.EOF {
			isEOF = true
			break
		}

		return nil, false, err
	}

	n := len(r.lineBuf)
	if n > 0 && r.lineBuf[n-1] == '\n' {
		r.lineBuf = r.lineBuf[:n-1]
		n--
	}
	if n > 0 && r.lineBuf[n-1] == '\r' {
		r.lineBuf = r.lineBuf[:n-1]
	}

	if len(r.lineBuf) > r.maxLineBytes {
		return nil, false, fmt.Errorf("%w (%d bytes)", ErrLineTooLong, r.maxLineBytes)
	}

	return r.lineBuf, isEOF, nil
}

// CurrentOffset retorna el offset acumulado en bytes alcanzado en la lectura del archivo.
func (r *FileReader) CurrentOffset() int64 {
	return r.bytesReadAcc
}

// Close cierra el archivo subyacente de forma idempotente (seguro llamarlo múltiples veces).
func (r *FileReader) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		if r.file != nil {
			r.closeErr = r.file.Close()
		}
	})
	return r.closeErr
}
