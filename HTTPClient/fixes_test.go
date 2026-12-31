package httpclient

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	Geo "github.com/LeanCoder0718/Meteoryn/HTTPClient/Geo"
	parametros "github.com/LeanCoder0718/Meteoryn/HTTPClient/Parametros"
)

func TestHostRateLimiter_NoContentionBypass(t *testing.T) {
	lim := NewHostRateLimiter(5, 1) // 1 burst, 5/s => 200ms per token after first
	// Consume burst
	if wait, ok := lim.take("example.com"); !ok || wait != 0 {
		t.Fatalf("expected initial burst token, got ok=%v wait=%v", ok, wait)
	}
	// Multiple failed takes right after must NOT build up tokens
	for i := 0; i < 50; i++ {
		if _, ok := lim.take("example.com"); ok {
			t.Fatalf("take #%d unexpectedly succeeded without waiting", i)
		}
	}
}

func TestWithProxyRaw_InvalidReturnsError(t *testing.T) {
	cfg := parametros.Default()
	_, err := NewSession(cfg, WithProxyRaw("not-a-valid-proxy"))
	if err == nil {
		t.Fatal("expected error for malformed WithProxyRaw, got nil")
	}
}

func TestJar_DeleteWithoutLeadingSlashAndMaxAgeRefresh(t *testing.T) {
	j := NewJarDefault()
	u, _ := url.Parse("https://example.com/app/login")

	j.SetCookies(u, []*http.Cookie{
		{Name: "sid", Value: "v1", Path: "app", MaxAge: 1},
	})
	if got := j.Cookies(u); len(got) != 1 || got[0].Value != "v1" {
		t.Fatalf("expected stored cookie, got %+v", got)
	}

	// Refresh MaxAge on overwrite
	j.SetCookies(u, []*http.Cookie{
		{Name: "sid", Value: "v2", Path: "app", MaxAge: 3600},
	})
	if got := j.Cookies(u); len(got) != 1 || got[0].Value != "v2" {
		t.Fatalf("expected refreshed cookie v2, got %+v", got)
	}

	// Delete using path without leading '/'
	j.SetCookies(u, []*http.Cookie{
		{Name: "sid", Value: "", Path: "app", MaxAge: -1},
	})
	if got := j.Cookies(u); len(got) != 0 {
		t.Fatalf("expected cookie to be deleted, got %+v", got)
	}
}

func TestJar_EvictPerDomainIsolation(t *testing.T) {
	cfg := parametros.Default().Cookie
	cfg.MaxCookiesPerDomain = 2
	j := NewJar(cfg)

	u1, _ := url.Parse("https://a.example.com/")
	u2, _ := url.Parse("https://b.example.com/")

	j.SetCookies(u1, []*http.Cookie{
		{Name: "c1", Value: "1"},
		{Name: "c2", Value: "2"},
	})
	j.SetCookies(u2, []*http.Cookie{
		{Name: "d1", Value: "1"},
		{Name: "d2", Value: "2"},
	})

	if len(j.Cookies(u1)) != 2 || len(j.Cookies(u2)) != 2 {
		t.Fatalf("domains evicted each other: a=%d b=%d", len(j.Cookies(u1)), len(j.Cookies(u2)))
	}
}

func TestResponse_DecompressConcurrentAndRedirect(t *testing.T) {
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, _ = zw.Write([]byte("hello world"))
	_ = zw.Close()

	resp := &Response{
		StatusCode: 200,
		Headers:    http.Header{"Content-Encoding": {"gzip"}},
		BodyBytes:  gzBuf.Bytes(),
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := resp.DecompressIfNeeded(); err != nil {
				t.Errorf("DecompressIfNeeded err: %v", err)
			}
		}()
	}
	wg.Wait()
	if string(resp.BodyBytes) != "hello world" {
		t.Fatalf("got %q, want %q", string(resp.BodyBytes), "hello world")
	}

	redir := &Response{
		StatusCode: 302,
		FinalURL:   "https://example.com/auth/login",
		Headers:    http.Header{"Location": {"//cdn.example.com/next"}},
	}
	if got := redir.GetURLRedirect(); got != "https://cdn.example.com/next" {
		t.Fatalf("protocol-relative redirect = %q, want https://cdn.example.com/next", got)
	}
}

func TestResult_PreserveBodyForError_DoesNotAliasPoolAfterPut(t *testing.T) {
	buf := parametros.GetBuffer()
	buf.WriteString("secret-error-body")
	resp := &Response{
		BodyBytes: buf.Bytes(),
		poolBuf:   buf,
	}
	res := &Result{
		Body:     buf.Bytes(),
		Response: resp,
	}
	res.PreserveBodyForError()
	// Overwrite buf to simulate pool reuse
	buf.Reset()
	buf.WriteString("corrupted-by-pool")
	if string(res.Body) != "secret-error-body" {
		t.Fatalf("Result.Body corrupted: %q", string(res.Body))
	}
}

func TestRetryBudget_ZeroIsUnlimited(t *testing.T) {
	b := NewRetryBudget(0)
	for i := 0; i < 10; i++ {
		if !b.TryConsume() {
			t.Fatalf("expected unlimited RetryBudget(0) to allow consume #%d", i)
		}
	}
}

func TestIdentityPool_NilSafeAndExportedEntry(t *testing.T) {
	p := NewIdentityPoolFrom([]IdentityEntry{
		NewIdentityEntry(DefaultIdentity(), parametros.ChromeLayoutSet),
	})
	p.AddGenerator(nil) // should not panic
	id, _ := p.NextEntry()
	if id.UserAgent == "" {
		t.Fatal("expected non-empty UserAgent")
	}
}

func TestProxy_IPv6LegacyParse(t *testing.T) {
	p, err := ParseProxy("[::1]:8080:user:pass")
	if err != nil {
		t.Fatalf("ParseProxy IPv6 failed: %v", err)
	}
	if p.Host != "::1" || p.Port != "8080" || p.Username != "user" || p.Password != "pass" {
		t.Fatalf("unexpected parsed proxy: %+v", p)
	}
}

func TestHostCircuitBreaker_IsOpenNonMutating(t *testing.T) {
	cb := NewHostCircuitBreaker(1, 10*time.Millisecond)
	cb.Record("example.com", true)
	if !cb.IsOpen("example.com") {
		t.Fatal("expected circuit to be open")
	}
	time.Sleep(20 * time.Millisecond)
	// Calling IsOpen after cooldown must return false, and repeated calls remain consistent
	if cb.IsOpen("example.com") {
		t.Fatal("expected circuit to be closed after cooldown")
	}
}

func TestLifecycle_NilSessionSafe(t *testing.T) {
	m, err := NewLifecycleManager(parametros.Default(), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	h := &SessionHandle{Session: nil}
	m.Release(h, nil) // must not panic

	m.pool <- nil
	if closed := m.FlushSessions(); closed != 1 {
		t.Fatalf("FlushSessions = %d, want 1", closed)
	}
}

func TestSession_RotateProxyClearsStaleOnErrorOrNil(t *testing.T) {
	fail := false
	src := func(ctx context.Context) (*ProxyLease, error) {
		if fail {
			return nil, errors.New("boom")
		}
		return &ProxyLease{
			Entry: Entry{Host: "127.0.0.1", Port: "8080", User: "u1", Pass: "p1"},
		}, nil
	}
	s, err := NewSession(parametros.Default(), WithProxySource(src))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	fail = true
	if err := s.RotateProxy(context.Background()); err == nil {
		t.Fatal("expected error from RotateProxy")
	}
	if s.CurrentProxy() != nil {
		t.Fatalf("expected stale proxy cleared on RotateProxy error, got %+v", s.CurrentProxy())
	}
}

func TestSession_SpecMaxResponseBytesAndKeepAliveCleanIsolation(t *testing.T) {
	var connCount atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/big" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte("A"), 4096))
			return
		}
		if r.Header.Get("Cookie") != "" {
			http.Error(w, "cookie leaked: "+r.Header.Get("Cookie"), http.StatusBadRequest)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "leaked", Value: "secret", Path: "/"})
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("clean"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connCount.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	mgr, err := NewLifecycleManager(parametros.Default(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	for i := 0; i < 5; i++ {
		h, err := mgr.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		res, err := h.Session.Do(context.Background(), Spec{
			Method: "GET",
			URL:    srv.URL + "/check",
			Kind:   parametros.KindXHR,
		})
		if res != nil {
			if res.StatusCode != 200 {
				res.Release()
				mgr.Release(h, err)
				t.Fatalf("iter %d status=%d (cross-contamination?)", i, res.StatusCode)
			}
			res.Release()
		}
		mgr.Release(h, err)
	}

	if got := connCount.Load(); got != 1 {
		t.Fatalf("expected 1 reused keep-alive connection across 5 clean releases, got %d", got)
	}

	h, err := mgr.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Release(h, nil)

	res, err := h.Session.Do(context.Background(), Spec{
		Method:           "GET",
		URL:              srv.URL + "/big",
		Kind:             parametros.KindXHR,
		MaxResponseBytes: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Release()
	if !res.Response.Truncated || len(res.Body) != 128 {
		t.Fatalf("expected truncated 128-byte body, got truncated=%v len=%d", res.Response.Truncated, len(res.Body))
	}
}

func TestSession_GeoCountryRestoreAndConfigureProxyOptions(t *testing.T) {
	prevApply := Geo.ActiveApplyGeo
	prevProvider := Geo.ActiveProviderConfig
	defer func() {
		Geo.ActiveApplyGeo = prevApply
		Geo.ActiveProviderConfig = prevProvider
	}()

	Geo.ActiveApplyGeo = true
	Geo.ActiveProviderConfig = Geo.BrightDataProviderConfig()

	cfg := parametros.Default()
	cfg.Proxy.Mode = parametros.ModeSticky
	cfg.Proxy.StickySessionLength = 6

	opts, cleanup, err := ConfigureProxyOptions(cfg, []string{"127.0.0.1:8080:user-country-US:pass"}, "http")
	if err != nil {
		t.Fatalf("ConfigureProxyOptions failed: %v", err)
	}
	defer cleanup()

	s, err := NewSession(cfg, opts...)
	if err != nil {
		t.Fatalf("NewSession failed: %v", err)
	}
	defer s.Close()

	s.mu.Lock()
	baseUser := s.baseProxy.User
	s.mu.Unlock()

	// Apply FR
	if err := s.applyGeoCountry(Geo.WithCountry(context.Background(), "FR")); err != nil {
		t.Fatalf("applyGeoCountry FR failed: %v", err)
	}
	s.mu.Lock()
	frUser := s.proxy.User
	effFR := s.effectiveProxy().User
	s.mu.Unlock()
	if frUser == baseUser || effFR == frUser {
		t.Fatalf("expected country FR + sticky token, got frUser=%q effFR=%q", frUser, effFR)
	}

	// RestoreBaseProxy (called on LifecycleManager release) restores clean base user instead of keeping FR
	if err := s.RestoreBaseProxy(); err != nil {
		t.Fatalf("RestoreBaseProxy failed: %v", err)
	}
	s.mu.Lock()
	restoredUser := s.proxy.User
	s.mu.Unlock()
	if restoredUser != baseUser {
		t.Fatalf("expected restored base user %q on RestoreBaseProxy, got %q", baseUser, restoredUser)
	}

	// Single-gateway RotateProxy must succeed (not quarantine the sole proxy)
	for i := 0; i < 5; i++ {
		if err := s.RotateProxy(context.Background()); err != nil {
			t.Fatalf("RotateProxy %d on single gateway failed: %v", i, err)
		}
	}
}

func TestLifecycleManager_StickyStatsHistogram(t *testing.T) {
	cfg := parametros.Default()
	if cfg.Lifecycle.MaxRequestsPerSession != 200 {
		t.Fatalf("expected Default MaxRequestsPerSession=200, got %d", cfg.Lifecycle.MaxRequestsPerSession)
	}

	// Test exact LastUse / Resets transitions with small MaxUse on custom config
	testCfg := cfg.Clone()
	testCfg.Lifecycle.MaxRequestsPerSession = 4
	testCfg.Lifecycle.EnablePreWarm = false

	mgr, err := NewLifecycleManager(testCfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Acquire + Release 5 times cleanly: Fresh(0), U1(1), U2(2), LastUse(3) -> retire -> Fresh(0)
	for i := 0; i < 5; i++ {
		h, err := mgr.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		mgr.Release(h, nil)
	}

	st := mgr.StickyStats()
	if st.Gets != 5 || st.Fresh != 2 || st.Buckets[0] != 1 || st.Buckets[1] != 1 || st.LastUse != 1 || st.Resets != 1 || st.MaxUse != 4 {
		t.Fatalf("unexpected sticky stats: %+v", st)
	}
	var sum uint64 = st.Fresh + st.LastUse
	for _, b := range st.Buckets {
		sum += b
	}
	if sum != st.Gets {
		t.Fatalf("histogram sum=%d != Gets=%d", sum, st.Gets)
	}
}
