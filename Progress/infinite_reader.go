package progress

import (
	"errors"
	"io"
	"sync/atomic"
)

// InfiniteReader es un ChunkReader que genera líneas bajo demanda sin EOF:
// nunca se agota mientras el pipeline esté corriendo. Pensado para fuentes
// infinitas — generadores de combos, streams en vivo, productores que nunca
// terminan.
//
// La generación es perezosa: solo se materializan `chunkSize` líneas por
// chunk. La línea se construye con fn(id) donde id es secuencial desde 1.
//
// Detención: el pipeline se detiene de forma limpia cuando:
//   - se llama a Close() (NextChunk devuelve io.EOF), o
//   - el context.Context de Process/ProcessCtx se cancela.
//
// NOTA: al no venir de un archivo, el presupuesto de RAM (memoryBudget) no
// aplica a este reader — los chunks se liberan por el pipeline igual que
// siempre; mantén chunkSize razonable si fn produce líneas muy grandes.
type InfiniteReader struct {
	fn        func(id uint64) string
	chunkSize int
	nextID    atomic.Uint64
	closed    atomic.Bool
}

// NewInfiniteReader crea un reader infinito. fn recibe el ID secuencial de
// la línea (1, 2, 3...) y devuelve su contenido. Si chunkSize <= 0 usa
// DefaultMaxChunkSize.
func NewInfiniteReader(fn func(id uint64) string, chunkSize int) *InfiniteReader {
	if chunkSize <= 0 {
		chunkSize = DefaultMaxChunkSize
	}
	return &InfiniteReader{fn: fn, chunkSize: chunkSize}
}

// NextChunk devuelve el siguiente chunk de líneas generadas. Nunca devuelve
// io.EOF mientras el reader esté abierto; tras Close() devuelve io.EOF para
// que el pipeline termine limpio.
func (r *InfiniteReader) NextChunk() (*Chunk, error) {
	if r.closed.Load() {
		return nil, io.EOF
	}
	if r.fn == nil {
		return nil, errors.New("progress: InfiniteReader sin función generadora")
	}

	chunk := &Chunk{
		SequenceID: r.nextID.Add(uint64(r.chunkSize)) / uint64(r.chunkSize),
		Lines:      make([]Line, 0, r.chunkSize),
	}

	base := chunk.SequenceID*uint64(r.chunkSize) - uint64(r.chunkSize)
	for i := 0; i < r.chunkSize; i++ {
		id := base + uint64(i) + 1
		chunk.Lines = append(chunk.Lines, Line{
			ID:      id,
			Content: []byte(r.fn(id)),
		})
	}
	return chunk, nil
}

// Close marca el reader como terminado: el próximo NextChunk devuelve io.EOF.
func (r *InfiniteReader) Close() error {
	r.closed.Store(true)
	return nil
}

// TotalLines no aplica a fuentes infinitas; devuelve 0.
func (r *InfiniteReader) TotalLines() int { return 0 }
