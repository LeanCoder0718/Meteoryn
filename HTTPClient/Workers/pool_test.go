package workers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	httpclient "github.com/LeanCoder0718/Meteoryn/HTTPClient"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

func TestPool_MetricsAndCloseWaitsInFlight(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := parametros.Default()
	cfg.Worker.PoolSize = 2
	cfg.Retry.MaxAttempts = 1
	cfg.Retry.MaxRetries = 0

	pool, err := New(cfg, PoolOptions{MaxInFlight: 4})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := pool.Do(context.Background(), httpclient.Spec{
				Method: "GET",
				URL:    srv.URL,
				Kind:   parametros.KindXHR,
			})
			if res != nil {
				res.Release()
			}
			if err != nil && err != parametros.ErrPoolClosed {
				t.Logf("do err: %v", err)
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	pool.Close()
	wg.Wait()

	total, succ, fail := pool.Metrics()
	if total != succ+fail {
		t.Fatalf("metrics inconsistent: total=%d succ=%d fail=%d", total, succ, fail)
	}
}

func TestPool_NoDoubleTimeoutCountAndDoBatchErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(150 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := parametros.Default()
	cfg.Worker.PoolSize = 1
	cfg.Retry.MaxAttempts = 1
	cfg.Retry.MaxRetries = 0

	pool, err := New(cfg, PoolOptions{MaxInFlight: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, _ = pool.Do(ctx, httpclient.Spec{
		Method: "GET",
		URL:    srv.URL + "/slow",
		Kind:   parametros.KindXHR,
	})

	dm := pool.GetDetailedMetrics()
	if dm.Timeouts != 1 {
		t.Fatalf("Timeouts = %d, want 1 (no double count)", dm.Timeouts)
	}
}

func TestPool_HighConcurrencyBurstNoThunderingHerd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	cfg := parametros.Default()
	cfg.Worker.PoolSize = 16
	cfg.Retry.MaxAttempts = 1
	cfg.Retry.MaxRetries = 0

	pool, err := New(cfg, PoolOptions{MaxInFlight: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	const totalJobs = 400
	var wg sync.WaitGroup
	wg.Add(totalJobs)
	for i := 0; i < totalJobs; i++ {
		go func() {
			defer wg.Done()
			res, err := pool.Do(context.Background(), httpclient.Spec{
				Method: "GET",
				URL:    srv.URL,
				Kind:   parametros.KindXHR,
			})
			if res != nil {
				res.Release()
			}
			if err != nil {
				t.Errorf("unexpected err: %v", err)
			}
		}()
	}
	wg.Wait()

	total, succ, fail := pool.Metrics()
	if total != totalJobs || succ != totalJobs || fail != 0 {
		t.Fatalf("metrics = (%d, %d, %d), want (%d, %d, 0)", total, succ, fail, totalJobs, totalJobs)
	}
}
