package ntp

import (
	"testing"
	"time"
)

func TestSkewCallback(t *testing.T) {
	t.Cleanup(func() { SetSkewCallback(nil) })

	var captured time.Duration
	SetSkewCallback(func(offset time.Duration) {
		captured = offset
	})

	NotifySkew(42 * time.Second)
	if captured != 42*time.Second {
		t.Fatalf("expected 42s skew callback, got %v", captured)
	}
}
