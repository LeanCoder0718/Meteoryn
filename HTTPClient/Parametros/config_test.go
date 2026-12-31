package parametros

import (
	"testing"
	"time"
)

func TestFirefoxLayoutSet_HasKindNavigate(t *testing.T) {
	l := FirefoxLayoutSet.Get(KindNavigate)
	if l.Kind != KindNavigate {
		t.Fatalf("FirefoxLayoutSet.Get(KindNavigate) returned %v, want KindNavigate", l.Kind)
	}
}

func TestConfig_ValidateRejectsInvalidValues(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Default() should validate, got %v", err)
	}

	badTLS := Default()
	badTLS.Transport.TLSVersion = "ssl3"
	if err := badTLS.Validate(); err == nil {
		t.Fatal("expected error for invalid TLSVersion")
	}

	badJitter := Default()
	badJitter.Retry.JitterFactor = 1.5
	if err := badJitter.Validate(); err == nil {
		t.Fatal("expected error for JitterFactor > 1")
	}

	badWait := Default()
	badWait.Retry.WaitMin = -1 * time.Millisecond
	if err := badWait.Validate(); err == nil {
		t.Fatal("expected error for negative WaitMin")
	}
}

func TestTuneForWorkers_5000MaxProxySpeedDefaults(t *testing.T) {
	cfg := TuneForWorkers(Default(), 5000)
	if cfg.Worker.PoolSize != MaxAdaptiveSessions {
		t.Fatalf("PoolSize = %d, want %d", cfg.Worker.PoolSize, MaxAdaptiveSessions)
	}
	if cfg.Worker.RateLimitGlobalPerSec != 0 || cfg.Worker.RateLimitPerHost != 0 {
		t.Fatalf("expected uncapped rate limits, got global=%v perHost=%v",
			cfg.Worker.RateLimitGlobalPerSec, cfg.Worker.RateLimitPerHost)
	}
	if !cfg.Lifecycle.AutoResetOnRelease || cfg.Lifecycle.RotateIdentityOnReset {
		t.Fatalf("expected AutoResetOnRelease=true and RotateIdentityOnReset=false, got reset=%v rotate=%v",
			cfg.Lifecycle.AutoResetOnRelease, cfg.Lifecycle.RotateIdentityOnReset)
	}
	if cfg.Browser.FollowRedirects {
		t.Fatal("expected FollowRedirects=false in Default()")
	}
	if cfg.Transport.MaxResponseBodyBytes != 256*1024 {
		t.Fatalf("MaxResponseBodyBytes = %d, want %d", cfg.Transport.MaxResponseBodyBytes, 256*1024)
	}
	if cfg.Retry.MaxAttempts != 2 || cfg.Retry.MaxRetries != 1 || cfg.Retry.WaitMin != 150*time.Millisecond || cfg.Retry.WaitMax != 2*time.Second {
		t.Fatalf("unexpected Retry defaults: %+v", cfg.Retry)
	}
}
