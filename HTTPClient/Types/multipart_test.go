package types

import (
	"bytes"
	"testing"
)

func TestMultipartBuilder_NilSafeAndSanitizesCRLF(t *testing.T) {
	var m *MultipartBuilder
	if m.Fields() != nil {
		t.Fatalf("expected nil fields for nil receiver, got %v", m.Fields())
	}
	m = m.SetBoundary("abc\r\nEvil: true")
	if len(m.Fields()) != 0 {
		t.Fatalf("expected empty fields, got %v", m.Fields())
	}

	m.AddFile("f", "a.bin", "text/plain\r\nX-Injected: 1", []byte("data"))
	body, ct, err := m.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	if bytes.Contains([]byte(ct), []byte("\r")) || bytes.Contains([]byte(ct), []byte("\n")) {
		t.Fatalf("Content-Type contains CRLF: %q", ct)
	}
	if bytes.Contains(body, []byte("\r\nEvil:")) || bytes.Contains(body, []byte("\r\nX-Injected:")) {
		t.Fatalf("CRLF injection succeeded in body:\n%s", string(body))
	}
}
