package geo

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestULPParser_ProcessFileParallelBlocks_NoDuplicates(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "ulp.txt")

	const totalLines = 500
	var content []byte
	for i := 0; i < totalLines; i++ {
		content = append(content, []byte(fmt.Sprintf("https://site%d.com:8080/login:user%d:pass%d\n", i, i, i))...)
	}
	if err := os.WriteFile(p, content, 0644); err != nil {
		t.Fatal(err)
	}

	parser := NewULPParser()
	var mu sync.Mutex
	seen := make(map[string]int)
	var count atomic.Int64

	n, err := parser.ProcessFileParallelBlocks(p, 8, func(svc, user, pass, raw []byte) {
		count.Add(1)
		mu.Lock()
		seen[string(raw)]++
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("ProcessFileParallelBlocks failed: %v", err)
	}
	if n != totalLines || count.Load() != totalLines || len(seen) != totalLines {
		t.Fatalf("got n=%d count=%d unique=%d, want %d", n, count.Load(), len(seen), totalLines)
	}
	for k, c := range seen {
		if c != 1 {
			t.Fatalf("line %q processed %d times", k, c)
		}
	}
}

func TestULPParser_URLWithPort(t *testing.T) {
	parser := NewULPParser()
	rec, err := parser.ParseULPLine("https://example.com:8080/login:alice:s3cr3t")
	if err != nil {
		t.Fatalf("ParseULPLine err: %v", err)
	}
	if rec.Service != "https://example.com:8080/login" || rec.Email != "alice" || rec.Password != "s3cr3t" {
		t.Fatalf("unexpected rec: %+v", rec)
	}

	svc, usr, pwd, ok := ParseULPBytesZeroCopy([]byte("https://example.com:8080/login:alice:s3cr3t"))
	if !ok || string(svc) != "https://example.com:8080/login" || string(usr) != "alice" || string(pwd) != "s3cr3t" {
		t.Fatalf("ParseULPBytesZeroCopy got ok=%v svc=%q usr=%q pwd=%q", ok, svc, usr, pwd)
	}
}

func TestCountryDetector_NoExplicitTagFalsePositives(t *testing.T) {
	d := NewCountryDetector(100)

	cases := []struct {
		in   string
		want CountryCode
	}{
		{"my_user@domain.es:pass", "ES"},
		{"id_123@gmail.com:pass", Unknown},
		{"go:pass", Unknown},
		{"US | alice@example.com:pass", "US"},
		{"[FR] bob@example.com:pass", "FR"},
	}
	for _, tc := range cases {
		if got := d.Detect(tc.in); got != tc.want {
			t.Errorf("Detect(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestGeoScheduler_ConcurrentStateAndPriorityAging(t *testing.T) {
	cfg := DefaultSchedulerConfig()
	cfg.Mode = ModePriorityAging
	cfg.Quantum = 2
	cfg.AgingThreshold = 1

	sched := NewGeoScheduler(nil, cfg)
	lines := []string{
		"a@mail.es:1", "b@mail.es:1", "c@mail.es:1", "d@mail.es:1",
		"x@mail.fr:1",
	}
	reordered := sched.ReorderCombos(lines)
	if len(reordered) != len(lines) {
		t.Fatalf("reordered len=%d, want %d", len(reordered), len(lines))
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			sched.SetActiveCountry("ES")
			sched.RecordProgress("ES", 1, 0)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = sched.GetProcessingOrder()
			_ = sched.RenderDashboard()
		}
	}()
	wg.Wait()
}

func TestProxyParser_EdgeCases(t *testing.T) {
	p, err := ParseProxy("[::1]:8080:user:pass")
	if err != nil {
		t.Fatalf("IPv6 ParseProxy failed: %v", err)
	}
	if p.Host != "::1" || p.Port != "8080" {
		t.Fatalf("unexpected IPv6 parsed proxy: %+v", p)
	}

	got, ok := SetCountryInUsername("user__cr.us.extra", "FR")
	if !ok || got != "user__cr.fr.extra" {
		t.Fatalf("SetCountryInUsername got %q ok=%v", got, ok)
	}

	cleaned := CleanCountryFromUsername("my-id-user")
	if cleaned != "my-id-user" {
		t.Fatalf("CleanCountryFromUsername corrupted username: %q", cleaned)
	}

	sticky := FormatProxyUserWithSession("my__user-country-us", "abc12")
	if sticky != "my__user-country-us-session-abc12" {
		t.Fatalf("FormatProxyUserWithSession got %q", sticky)
	}

	applied := ApplyCountryToUsernameWithConfig("baseuser", "DE", ProxyProviderConfig{
		RegionTemplate: "-country-{country}",
	})
	if applied != "baseuser-country-DE" {
		t.Fatalf("ApplyCountryToUsernameWithConfig got %q", applied)
	}
}
