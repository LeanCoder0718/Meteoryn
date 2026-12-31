package files

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadUniqueCombos_SmallAndEmptyFiles(t *testing.T) {
	dir := t.TempDir()

	emptyPath := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(emptyPath, nil, 0644); err != nil {
		t.Fatal(err)
	}
	stats, combos, err := LoadUniqueCombos(emptyPath)
	if err != nil {
		t.Fatalf("empty file err: %v", err)
	}
	if stats.UniqueLines != 0 || len(combos) != 0 {
		t.Fatalf("expected 0 combos, got stats=%+v combos=%d", stats, len(combos))
	}

	tinyPath := filepath.Join(dir, "tiny.txt")
	if err := os.WriteFile(tinyPath, []byte("a:b"), 0644); err != nil {
		t.Fatal(err)
	}
	stats, combos, err = LoadUniqueCombos(tinyPath)
	if err != nil {
		t.Fatalf("tiny file err: %v", err)
	}
	if stats.UniqueLines != 1 || len(combos) != 1 || combos[0] != "a:b" {
		t.Fatalf("unexpected tiny combos: stats=%+v combos=%+v", stats, combos)
	}
}

func TestFastCountNonEmptyLines(t *testing.T) {
	p := filepath.Join(t.TempDir(), "combos.txt")
	if err := os.WriteFile(p, []byte("a:1\r\n\r\n   \t\nb:2\nc:3"), 0644); err != nil {
		t.Fatal(err)
	}
	n, err := FastCountNonEmptyLines(p)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("FastCountNonEmptyLines = %d, want 3", n)
	}
}
