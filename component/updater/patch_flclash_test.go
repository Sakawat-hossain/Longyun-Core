package updater

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/metacubex/mihomo/component/geodata"
	C "github.com/metacubex/mihomo/constant"
)

func TestFallbackURLs(t *testing.T) {
	urls := geodata.FallbackURLs("https://github.com/MetaCubeX/meta-rules-dat/releases/download/latest/geoip.metadb")
	if len(urls) < 4 {
		t.Fatalf("expected mirror fallbacks, got %v", urls)
	}
	if urls[0] != "https://github.com/MetaCubeX/meta-rules-dat/releases/download/latest/geoip.metadb" {
		t.Fatalf("unexpected primary URL: %s", urls[0])
	}

	custom := geodata.FallbackURLs("https://example.com/custom.dat")
	if len(custom) != 1 || custom[0] != "https://example.com/custom.dat" {
		t.Fatalf("expected custom URL untouched, got %v", custom)
	}
}

func TestUpdateMMDBWithPathMissingFileDoesNotCrash(t *testing.T) {
	dir := t.TempDir()
	C.SetHomeDir(dir)
	geodata.SetMmdbUrl("http://127.0.0.1:1/missing.metadb")
	t.Cleanup(func() {
		geodata.SetMmdbUrl("")
	})

	err := UpdateMMDBWithPath(filepath.Join(dir, "Country.mmdb"))
	if err == nil {
		t.Fatalf("expected error on unreachable MMDB URL")
	}
}

func TestSaveFileAtomic(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "nested", "test.dat")
	if err := saveFile([]byte("hello-v1"), target); err != nil {
		t.Fatalf("saveFile failed: %v", err)
	}
	if err := saveFile([]byte("v2"), target); err != nil {
		t.Fatalf("overwrite failed: %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if string(got) != "v2" {
		t.Fatalf("expected v2, got %q", string(got))
	}
}
