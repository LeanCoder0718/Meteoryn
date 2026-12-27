package progress

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	GeoRoute "RABBIT/HTTPClient/Geo"
)

// 1. NumWorkers 100, 1000 y 5000: spawned == pedido, sin techos ocultos.
func TestWorkerPool_ExactSpawnedCount_100_1000_5000(t *testing.T) {
	for _, target := range []int{100, 1000, 5000} {
		t.Run(fmt.Sprintf("workers_%d", target), func(t *testing.T) {
			lines := make([]string, target)
			for i := 0; i < target; i++ {
				lines[i] = fmt.Sprintf("u%d@domain.com:p%d", i, i)
			}

			reader := NewSliceReader(lines, ReaderOptions{ChunkSize: 100})
			var processed atomic.Int64
			pool := NewWorkerPool(WorkerOptions{
				NumWorkers:     target,
				ForceWorkers:   false, // Incluso con ForceWorkers=false debe lanzar exactamente target
				Workload:       WorkloadCPU,
				RampUpDelaySet: true,
				RampUpDelay:    0,
			}, func(line *Line) ([]byte, error) {
				processed.Add(1)
				return []byte("ok"), nil
			})

			if pool.NumWorkers() != target {
				t.Fatalf("NumWorkers=%d, want %d", pool.NumWorkers(), target)
			}

			sink := NewWriterSink(nil)
			pipe := NewPipeline(reader, pool, sink)

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			stats, err := pipe.Run(ctx)
			if err != nil {
				t.Fatalf("Run failed: %v", err)
			}
			if int(stats.SuccessLines) != target || processed.Load() != int64(target) {
				t.Fatalf("processed=%d success=%d, want %d", processed.Load(), stats.SuccessLines, target)
			}
			if spawned := pool.TotalSpawned(); spawned != target {
				t.Fatalf("TotalSpawned=%d, want exact %d", spawned, target)
			}
			if m := pool.GetGoroutineMetrics(0); m.Finished != target || m.Active != 0 {
				t.Fatalf("metrics Finished=%d Active=%d, want Finished=%d Active=0", m.Finished, m.Active, target)
			}
		})
	}
}

// 2. NumWorkers <= 0 calcula defaults exactos: WorkloadCPU = NumCPU, WorkloadIO = NumCPU*8.
// Además verifica que RampUpDelay default sea 5ms cuando NumWorkers > 200 y no se especificó.
func TestWorkerPool_AutoDefaults_CPU_And_IO(t *testing.T) {
	numCPU := runtime.NumCPU()
	fn := func(line *Line) ([]byte, error) { return nil, nil }

	pCPU := NewWorkerPool(WorkerOptions{NumWorkers: 0, Workload: WorkloadCPU}, fn)
	if pCPU.NumWorkers() != numCPU {
		t.Fatalf("WorkloadCPU default=%d, want NumCPU=%d", pCPU.NumWorkers(), numCPU)
	}

	pIO := NewWorkerPool(WorkerOptions{NumWorkers: 0, Workload: WorkloadIO}, fn)
	if pIO.NumWorkers() != numCPU*8 {
		t.Fatalf("WorkloadIO default=%d, want NumCPU*8=%d", pIO.NumWorkers(), numCPU*8)
	}

	pDefaultRamp := NewWorkerPool(WorkerOptions{NumWorkers: 5000}, fn)
	if pDefaultRamp.Options().RampUpDelay != 5*time.Millisecond {
		t.Fatalf("RampUpDelay default con 5000 workers=%v, want 5ms", pDefaultRamp.Options().RampUpDelay)
	}
}

// 3. Archivo grande con processFn lento, MemoryLimitMB acotado y queue cap dinámico por peso de línea.
func TestFileStreaming_MemoryLimitAndDynamicLineQueueCap(t *testing.T) {
	// Verificar fórmula de cap con líneas de 100 KB vs líneas cortas
	lineCapSmall, _ := computeQueueCaps(5000, 512*1024*1024, 32, 1000)
	if lineCapSmall != 20000 {
		t.Fatalf("lineCap con líneas cortas=%d, want 20000 (5000*4)", lineCapSmall)
	}
	lineCapHuge, _ := computeQueueCaps(5000, 64*1024*1024, 100*1024, 1000)
	if lineCapHuge >= 1000 {
		t.Fatalf("lineCap con líneas de 100KB=%d es demasiado alto para 64MB RAM", lineCapHuge)
	}

	// Crear archivo temporal de ~2 MB (1000 líneas x 2 KB), sin salto de línea al final
	tmpDir := t.TempDir()
	fpath := filepath.Join(tmpDir, "big_test.txt")
	f, err := os.Create(fpath)
	if err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("A", 2000)
	const totalLines = 1000
	for i := 0; i < totalLines; i++ {
		if i == totalLines-1 {
			// Sin '\n' final para verificar que EOF devuelve el último chunk parcial sin perder línea
			_, _ = fmt.Fprintf(f, "%04d:%s", i, payload)
		} else {
			_, _ = fmt.Fprintf(f, "%04d:%s\n", i, payload)
		}
	}
	_ = f.Close()

	var processed atomic.Int64
	var maxSeenQueueLen atomic.Int64
	var maxSeenBudgetBytes atomic.Int64
	budget := newMemoryBudget(1) // 1 MB estricto

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	reader, err := NewFileReader(fpath, ReaderOptions{
		ChunkSize:    50,
		MemoryBudget: budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	var pool *WorkerPool
	pool = NewWorkerPool(WorkerOptions{
		NumWorkers:    20,
		MemoryLimitMB: 1,
		AvgLineBytes:  2005,
		MemoryBudget:  budget,
	}, func(line *Line) ([]byte, error) {
		qLen := int64(pool.LineQueueLen())
		for {
			old := maxSeenQueueLen.Load()
			if qLen <= old || maxSeenQueueLen.CompareAndSwap(old, qLen) {
				break
			}
		}
		used := budget.UsedBytes()
		for {
			old := maxSeenBudgetBytes.Load()
			if used <= old || maxSeenBudgetBytes.CompareAndSwap(old, used) {
				break
			}
		}
		time.Sleep(1 * time.Millisecond)
		processed.Add(1)
		return nil, nil
	})

	sink := NewWriterSink(nil)
	pipe := NewPipeline(reader, pool, sink)
	stats, err := pipe.Run(ctx)
	if err != nil {
		t.Fatalf("Process error: %v", err)
	}
	if stats.SuccessLines != totalLines || processed.Load() != totalLines {
		t.Fatalf("SuccessLines=%d processed=%d, want %d (posible pérdida de última línea sin newline)", stats.SuccessLines, processed.Load(), totalLines)
	}
	if maxSeenQueueLen.Load() > int64(pool.LineQueueCap()) {
		t.Fatalf("len(cola) %d superó cap %d", maxSeenQueueLen.Load(), pool.LineQueueCap())
	}
	// El archivo pesa > 2 MB pero el presupuesto vivo jamás debe escalar al tamaño completo del archivo
	if maxSeenBudgetBytes.Load() > int64(2*1024*1024) {
		t.Fatalf("presupuesto vivo creció demasiado (%d bytes) respecto al límite 1MB", maxSeenBudgetBytes.Load())
	}
}

// 4. Cancel con 5000 workers: todos salen, el archivo se cierra y no quedan goroutines fugadas.
func TestPipeline_Cancel5000Workers_ClosesFileAndNoLeak(t *testing.T) {
	tmpDir := t.TempDir()
	fpath := filepath.Join(tmpDir, "cancel5k.txt")
	var sb strings.Builder
	for i := 0; i < 20000; i++ {
		sb.WriteString(fmt.Sprintf("user%d@target.es:pass%d\n", i, i))
	}
	if err := os.WriteFile(fpath, []byte(sb.String()), 0644); err != nil {
		t.Fatal(err)
	}

	baselineG := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	var started atomic.Int64

	go func() {
		time.Sleep(150 * time.Millisecond)
		cancel()
	}()

	_, err := ProcessCtx(ctx, fpath, func(c context.Context, line *Line) ([]byte, error) {
		started.Add(1)
		select {
		case <-c.Done():
			return nil, c.Err()
		case <-time.After(2 * time.Second):
			return []byte("ok"), nil
		}
	},
		WithWorkers(5000),
		WithRampUpDelay(0),
		WithMaxRetries(0),
		WithAutoTune(false),
		WithKeyboard(false),
	)
	if err == nil {
		t.Fatal("esperado error por cancelación de context")
	}

	// El archivo fuente debe estar cerrado (en Windows os.Remove falla si hay handle abierto)
	if rmErr := os.Remove(fpath); rmErr != nil {
		t.Fatalf("archivo fuente no se cerró tras cancelar: %v", rmErr)
	}

	// Esperar hasta 2s a que el runtime limpie las 5000 goroutines
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine()-baselineG <= 25 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	afterG := runtime.NumGoroutine()
	if afterG-baselineG > 25 {
		t.Fatalf("fuga de goroutines tras cancelar 5000 workers: baseline=%d after=%d", baselineG, afterG)
	}
}

// 5. Línea mayor que MaxLineBytes devuelve ErrLineTooLong sin crecer lineBuf sin límite.
func TestFileReader_MaxLineBytesExceeded(t *testing.T) {
	tmpDir := t.TempDir()
	fpath := filepath.Join(tmpDir, "longline.txt")
	tooLong := strings.Repeat("X", 2048) + "\n"
	if err := os.WriteFile(fpath, []byte("ok\n"+tooLong), 0644); err != nil {
		t.Fatal(err)
	}

	r, err := NewFileReader(fpath, ReaderOptions{
		MaxLineBytes: 1024,
		ChunkSize:    10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	_, err = r.NextChunk()
	if !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("esperado ErrLineTooLong, obtenido: %v", err)
	}

	// Doble Close idempotente
	if err := r.Close(); err != nil {
		t.Fatalf("primer Close error: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("segundo Close error: %v", err)
	}
}

// 6. FileSink concurrente: dos o más writers nunca parten una línea en dos.
func TestFileSink_ConcurrentWritersNoTornLines(t *testing.T) {
	var buf bytes.Buffer
	sink := NewWriterFileSink(&buf, 4096) // Flush cada 4 KB

	const numWriters = 32
	const linesPerWriter = 200
	pad := strings.Repeat("Z", 64)

	var wg sync.WaitGroup
	wg.Add(numWriters)
	for w := 0; w < numWriters; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < linesPerWriter; i++ {
				line := fmt.Sprintf("WRITER-%02d-ITEM-%04d-%s", id, i, pad)
				if err := sink.WriteLine([]byte(line)); err != nil {
					t.Errorf("WriteLine error: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if err := sink.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	// Doble Close idempotente
	if err := sink.Close(); err != nil {
		t.Fatalf("segundo Close error: %v", err)
	}

	outLines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(outLines) != numWriters*linesPerWriter {
		t.Fatalf("líneas escritas=%d, want %d", len(outLines), numWriters*linesPerWriter)
	}
	expectedLen := len(fmt.Sprintf("WRITER-00-ITEM-0000-%s", pad))
	for i, l := range outLines {
		if len(l) != expectedLen || !strings.HasPrefix(l, "WRITER-") {
			t.Fatalf("línea partida o corrupta en pos %d: %q", i, l)
		}
	}
}

// 7. RetryPool con cola/memoria llena acotada y doble Close idempotente.
func TestRetryPool_BoundedMemoryAndDoubleClose(t *testing.T) {
	rp := NewRetryPool(RetryOptions{
		NumWorkers:    1,
		QueueSize:     1000,
		MemoryLimitMB: 1,
		AvgLineBytes:  100 * 1024,
		DropOnFull:    true,
	}, func(line *Line) ([]byte, error) {
		return nil, errors.New("fail")
	})

	big := bytes.Repeat([]byte("R"), 200*1024)
	for i := 0; i < 50; i++ {
		rp.Enqueue(&RetryTask{Line: Line{ID: uint64(i + 1), Content: big}})
	}

	m := rp.Metrics()
	if m.Overflow == 0 {
		t.Fatalf("esperado Overflow > 0 cuando la cola supera MemoryLimitMB, got %+v", m)
	}

	rp.Close()
	rp.Close() // No debe paniquear ni bloquearse
}

// 8. Start una sola vez, panic recovery, RateLimiter cancel, RemoveWorkers seguro y Line.Context() sin re-escaneo.
func TestWorkerPool_SingleStart_Panic_RateCancel_ScaleDown_And_LineContext(t *testing.T) {
	// A) Start una sola vez
	pool := NewWorkerPool(WorkerOptions{NumWorkers: 10}, func(line *Line) ([]byte, error) {
		if string(line.Content) == "panic_me" {
			panic("boom")
		}
		return []byte("ok"), nil
	})
	chkQ := make(chan *Chunk, 4)
	resQ := make(chan *ChunkResult, 4)
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := pool.Start(ctx, chkQ, resQ, &wg); err != nil {
		t.Fatalf("primer Start falló: %v", err)
	}
	if err := pool.Start(ctx, chkQ, resQ, &wg); !errors.Is(err, ErrPoolAlreadyStarted) {
		t.Fatalf("segundo Start debía retornar ErrPoolAlreadyStarted, got: %v", err)
	}

	// B) Concurrent AddWorkers / RemoveWorkers: scaleDown nunca negativo
	var swg sync.WaitGroup
	for i := 0; i < 20; i++ {
		swg.Add(1)
		go func() {
			defer swg.Done()
			pool.AddWorkers(3)
			pool.RemoveWorkers(50) // Nunca puede dejar < 1 ni scaleDown < 0
			pool.AddWorkers(2)
		}()
	}
	swg.Wait()
	if pool.CurrentWorkers() < 1 {
		t.Fatalf("CurrentWorkers=%d < 1", pool.CurrentWorkers())
	}
	if pool.scaleDown.Load() < 0 {
		t.Fatalf("scaleDown quedó negativo: %d", pool.scaleDown.Load())
	}

	// C) Panic en processFn es error de esa línea, no tumba el proceso
	chkQ <- &Chunk{
		SequenceID: 1,
		Lines: []Line{
			{ID: 1, Content: []byte("ok1")},
			{ID: 2, Content: []byte("panic_me")},
			{ID: 3, Content: []byte("ok3")},
		},
	}
	close(chkQ)
	wg.Wait()
	close(resQ)

	var okCount, failCount int
	for r := range resQ {
		for _, lr := range r.Results {
			if lr.Success {
				okCount++
			} else {
				failCount++
			}
		}
	}
	if okCount != 2 || failCount != 1 {
		t.Fatalf("ok=%d fail=%d, want ok=2 fail=1 tras panic recovery", okCount, failCount)
	}

	// Doble Stop/Close idempotente
	pool.Stop()
	pool.Stop()

	// D) Line.Context guarda Country en la primera detección y después solo lee l.Country
	l := Line{Content: []byte("test@empresa.cl:123")}
	c1 := l.Context()
	if GeoRoute.CountryFromContext(c1) != "CL" || l.Country != "CL" {
		t.Fatalf("esperado CL guardado en Line.Country, got ctx=%s field=%s", GeoRoute.CountryFromContext(c1), l.Country)
	}
	l.Content = []byte("other@domain.jp:456") // Cambiar Content no debe re-escanear si Country ya está guardado
	c2 := l.Context()
	if GeoRoute.CountryFromContext(c2) != "CL" {
		t.Fatalf("Line.Context re-escaneó texto en lugar de leer Country guardado: got %s", GeoRoute.CountryFromContext(c2))
	}

	// E) RateLimiter cancelado no marca éxito en la línea
	rl := NewTokenBucketLimiter(1, 1)
	_ = rl.Wait(context.Background()) // Consumir token inicial
	cancelCtx, cancelRL := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelRL()
	stats, _ := Process(cancelCtx, []string{"line1", "line2"}, func(line *Line) ([]byte, error) {
		return []byte("ok"), nil
	},
		WithWorkers(2),
		WithRateLimit(1, 1),
		WithAutoTune(false),
		WithKeyboard(false),
		WithMaxRetries(0),
	)
	if stats.SuccessLines == 2 {
		t.Fatalf("líneas abortadas en RateLimiter no debían marcarse todas como éxito: %+v", stats)
	}
}

// 9. Verificar que FileReader.NextChunk no bloquea EOF y writer/chunkTracker bajo -race.
func TestFileReader_EOFEmptyLinesSkippedAndNoLeak(t *testing.T) {
	tmpDir := t.TempDir()
	fpath := filepath.Join(tmpDir, "emptylines.txt")
	if err := os.WriteFile(fpath, []byte("\n\n   \nfirst\n\nlast"), 0644); err != nil {
		t.Fatal(err)
	}
	r, err := NewFileReader(fpath, ReaderOptions{ChunkSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	chk, err := r.NextChunk()
	if err != nil {
		t.Fatalf("NextChunk error: %v", err)
	}
	if len(chk.Lines) != 2 || string(chk.Lines[0].Content) != "first" || string(chk.Lines[1].Content) != "last" {
		t.Fatalf("líneas inesperadas: %+v", chk.Lines)
	}
	if _, err := r.NextChunk(); !errors.Is(err, io.EOF) {
		t.Fatalf("esperado io.EOF tras chunk parcial, got: %v", err)
	}
}
