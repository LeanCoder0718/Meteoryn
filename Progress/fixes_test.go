package progress

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAdaptiveScheduler_ConcurrentBudgetAndScaleUp(t *testing.T) {
	sched := NewAdaptiveScheduler(AdaptiveSchedulerOptions{
		TotalItems:    100,
		NumWorkers:    4,
		MinChunkSize:  1,
		MaxChunkSize:  10,
		TargetLatency: 150 * time.Millisecond,
	})

	// Force chunk size down to 1
	sched.currentChunkSz.Store(1)
	sched.RecordLatency(100 * time.Millisecond) // ratio = 1.5 -> must scale up above 1
	if got := sched.CurrentChunkSize(100); got < 2 {
		t.Fatalf("expected chunk size to scale up from 1, got %d", got)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		b := newMemoryBudget(16)
		for i := 0; i < 100; i++ {
			sched.SetMemoryBudget(b)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = sched.CurrentChunkSize(50)
		}
	}()
	wg.Wait()
}

func TestCollector_ConcurrentIncrNoUnderflow(t *testing.T) {
	c := NewCollector(nil, 100*time.Millisecond, nil)
	c.lastSample.Store(time.Now().Add(-2 * time.Second).UnixNano())

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.IncrProcessedLines(1)
			}
		}()
	}
	wg.Wait()

	if lps := c.LinesPerSecond(); lps > 1_000_000_000 {
		t.Fatalf("uint64 underflow detected in LPS: %d", lps)
	}
}

func TestWorkerPool_RemoveWorkersBeforeStartDoesNotHang(t *testing.T) {
	pool := NewWorkerPool(WorkerOptions{NumWorkers: 2}, func(l *Line) ([]byte, error) {
		return l.Content, nil
	})
	remaining := pool.RemoveWorkers(1)
	if remaining != 1 {
		t.Fatalf("remaining = %d, want 1", remaining)
	}

	reader := NewSliceReader([]string{"a", "b", "c"}, ReaderOptions{ChunkSize: 2})
	sink := NewWriterSink(nil)
	pipe := NewPipeline(reader, pool, sink)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats, err := pipe.Run(ctx)
	if err != nil {
		t.Fatalf("Pipeline.Run err: %v", err)
	}
	if stats.SuccessLines != 3 {
		t.Fatalf("SuccessLines = %d, want 3", stats.SuccessLines)
	}
}

func TestRetryPool_BlockOnFullNoWorkerSelfDeadlock(t *testing.T) {
	dlx := NewDeadLetterSink(nil)
	rp := NewRetryPool(RetryOptions{
		NumWorkers:     1,
		QueueSize:      1,
		BlockOnFull:    true,
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
		DeadLetterSink: dlx,
	}, func(l *Line) ([]byte, error) {
		return nil, errors.New("always fails")
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resQ := make(chan *ChunkResult, 8)
	var wg sync.WaitGroup
	rp.Start(ctx, resQ, &wg)

	// Fill queue with 2 tasks while QueueSize == 1
	rp.EnqueueContext(ctx, &RetryTask{Line: Line{ID: 1, Content: []byte("one")}, MaxAttempts: 3})
	rp.EnqueueContext(ctx, &RetryTask{Line: Line{ID: 2, Content: []byte("two")}, MaxAttempts: 3})

	rp.Close()
	wg.Wait()

	if dlx.Count() != 2 {
		t.Fatalf("expected 2 DLX entries, got %d", dlx.Count())
	}
}

func TestTracker_NegativeLineIndexSafeAndPlaneNilCtx(t *testing.T) {
	tr := NewTracker()
	chk := &Chunk{Lines: []Line{{ID: 1, Content: []byte("x")}}}
	tr.UpdateWorkerProgress(0, chk, -1) // must not panic

	plane := NewPlane(tr)
	plane.Pause()
	done := make(chan error, 1)
	go func() {
		done <- plane.WaitIfPaused(nil)
	}()
	time.Sleep(10 * time.Millisecond)
	plane.Resume()
	if err := <-done; err != nil {
		t.Fatalf("WaitIfPaused(nil) err: %v", err)
	}
}

func TestSliceAndLinesReader_ZeroChunkSize(t *testing.T) {
	sched := NewAdaptiveScheduler(AdaptiveSchedulerOptions{
		TotalItems:   2,
		NumWorkers:   1,
		MinChunkSize: 1,
		MaxChunkSize: 2,
	})
	sched.currentChunkSz.Store(0)

	sr := NewSliceReader([]string{"a", "b"}, ReaderOptions{ChunkSize: 1, Scheduler: sched})
	chk, err := sr.NextChunk()
	if err != nil || len(chk.Lines) == 0 {
		t.Fatalf("SliceReader NextChunk err=%v chk=%+v", err, chk)
	}

	lr := NewLinesReader([]Line{{ID: 1, Content: []byte("a")}}, ReaderOptions{ChunkSize: 1, Scheduler: sched})
	chk2, err := lr.NextChunk()
	if err != nil || len(chk2.Lines) == 0 {
		t.Fatalf("LinesReader NextChunk err=%v chk=%+v", err, chk2)
	}
}

func TestPipeline_MultiPassWithRetryPoolAndNilGuard(t *testing.T) {
	var nilPipe *Pipeline
	if _, err := nilPipe.Run(context.Background()); err == nil {
		t.Fatal("expected error for nil Pipeline")
	}

	reader := NewSliceReader([]string{"ok", "fail"}, ReaderOptions{ChunkSize: 1})
	pool := NewWorkerPool(WorkerOptions{NumWorkers: 1}, func(l *Line) ([]byte, error) {
		if string(l.Content) == "fail" {
			return nil, errors.New("boom")
		}
		return l.Content, nil
	})
	rp := NewRetryPool(RetryOptions{
		NumWorkers:     1,
		QueueSize:      4,
		MaxAttempts:    2,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
	}, func(l *Line) ([]byte, error) {
		return nil, errors.New("still failing")
	})

	pipe := Build(reader, pool, NewWriterSink(nil)).
		WithRetryPool(rp).
		WithMaxRetries(1).
		Pipeline()
	defer pipe.Cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats, err := pipe.Run(ctx)
	if err != nil {
		t.Fatalf("Pipeline.Run err: %v", err)
	}
	if stats.TotalLines != 2 || stats.SuccessLines != 1 || stats.FailedLines != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
