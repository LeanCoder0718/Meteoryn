package retry

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestEngine_ZeroConfigTerminates(t *testing.T) {
	eng := New(RetryConfig{}, nil)
	dec := eng.Decide(1, Signal{NetErr: errors.New("connection reset")})
	if dec.Retry {
		t.Fatalf("expected Retry=false for attempt=1 with zero RetryConfig, got %+v", dec)
	}
}

func TestEngine_BackoffWaitMaxZeroAndJitterBounds(t *testing.T) {
	eng := New(RetryConfig{
		MaxAttempts:  3,
		WaitMin:      50 * time.Millisecond,
		WaitMax:      0,
		JitterFactor: 0.2,
	}, nil)
	w := eng.backoff(1, ClassTransientNetwork)
	if w <= 0 {
		t.Fatalf("expected positive backoff when WaitMax==0, got %v", w)
	}

	engCapped := New(RetryConfig{
		MaxAttempts:  5,
		WaitMin:      50 * time.Millisecond,
		WaitMax:      100 * time.Millisecond,
		JitterFactor: 0.5,
	}, nil)
	for i := 0; i < 50; i++ {
		w := engCapped.backoff(4, ClassRateLimited)
		if w > 100*time.Millisecond {
			t.Fatalf("backoff %v exceeded WaitMax 100ms", w)
		}
	}
}

func TestEngine_SharedClassifierNotMutatedConcurrently(t *testing.T) {
	shared := NewDefaultClassifier()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(code int) {
			defer wg.Done()
			eng := New(RetryConfig{
				MaxAttempts:      2,
				RetryStatusCodes: []int{code},
				BodyMatch:        []string{"retry-me"},
			}, shared)
			if !eng.IsRetryableStatus(code) {
				t.Errorf("expected status %d to be retryable", code)
			}
		}(410 + i)
	}
	wg.Wait()
	if len(shared.CustomRetryStatusSet) != 0 || len(shared.BodyMatch) != 0 {
		t.Fatalf("shared classifier was mutated: statuses=%v body=%v", shared.CustomRetryStatusSet, shared.BodyMatch)
	}
}
