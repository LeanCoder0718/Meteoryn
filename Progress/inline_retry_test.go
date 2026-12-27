package progress

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// Verifica que WithInlineRetries reintenta la línea en el mismo worker sin esperar ronda.
func TestInlineRetries_RecoversWithoutRound(t *testing.T) {
	lines := []string{"l1", "l2", "l3"}
	var mu sync.Mutex
	attempts := map[string]int{}

	stats, err := Process(context.Background(), lines,
		func(line *Line) ([]byte, error) {
			mu.Lock()
			attempts[string(line.Content)]++
			n := attempts[string(line.Content)]
			mu.Unlock()
			// Falla las 2 primeras veces por línea, éxito en la 3ª
			if n < 3 {
				return nil, errors.New("transient")
			}
			return []byte("ok"), nil
		},
		WithWorkers(2),
		WithMaxRetries(0), // sin rondas: solo inline retries pueden salvar la línea
		WithInlineRetries(3),
		WithInlineRetryBackoff(time.Millisecond, 5*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Process error: %v", err)
	}
	if stats.SuccessLines != 3 {
		t.Fatalf("SuccessLines=%d, want 3 (stats=%+v)", stats.SuccessLines, stats)
	}
	for _, l := range lines {
		mu.Lock()
		n := attempts[l]
		mu.Unlock()
		if n != 3 {
			t.Fatalf("línea %s intentos=%d, want 3", l, n)
		}
	}
}

// Verifica que un error no-reintentable no se reintenta en caliente.
func TestInlineRetries_SkipsNonRetryable(t *testing.T) {
	var calls int
	_, err := Process(context.Background(), []string{"bad"},
		func(line *Line) ([]byte, error) {
			calls++
			return nil, errors.New("fatal")
		},
		WithWorkers(1),
		WithMaxRetries(0),
		WithInlineRetries(5),
		WithInlineRetryBackoff(time.Millisecond, time.Millisecond),
		WithRetryClassifier(func(err error) bool { return false }),
	)
	if err != nil {
		t.Fatalf("Process error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls=%d, want 1 (no debió reintentar)", calls)
	}
}
