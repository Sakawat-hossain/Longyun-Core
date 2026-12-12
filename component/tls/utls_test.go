package tls

import "testing"

func TestDefaultClientFingerprint(t *testing.T) {
	prev := DefaultClientFingerprint()
	t.Cleanup(func() { SetDefaultClientFingerprint(prev) })

	SetDefaultClientFingerprint("chrome")
	if got := DefaultClientFingerprint(); got != "chrome" {
		t.Fatalf("expected chrome, got %q", got)
	}
	if _, ok := GetFingerprint(DefaultClientFingerprint()); !ok {
		t.Fatalf("expected GetFingerprint(chrome) to succeed")
	}
}
