package outboundgroup

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestQUICBlackholeDetectorTriggersDebouncedFailover(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name: "Auto",
		Type: C.URLTest,
	})

	if !isQUICAdapter(C.Hysteria2) || !isQUICAdapter(C.Tuic) {
		t.Fatal("expected Hysteria2 and Tuic to be classified as QUIC adapters")
	}
	if isQUICAdapter(C.Vless) {
		t.Fatal("did not expect TCP/VLESS adapter to match QUIC adapter check")
	}
	if !isQUICBlackholeError(context.DeadlineExceeded) {
		t.Fatal("expected DeadlineExceeded to match QUIC blackhole")
	}
	if !isQUICBlackholeError(errors.New("quic: timeout: no recent network activity")) {
		t.Fatal("expected QUIC idle timeout to match blackhole")
	}

	var calls atomic.Int32
	done := make(chan struct{}, 1)
	gb.onDialFailed(C.Hysteria2, errors.New("i/o timeout"), func() {
		if calls.Add(1) == 1 {
			select {
			case done <- struct{}{}:
			default:
			}
		}
	})

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("expected immediate debounced healthCheck trigger on QUIC blackhole")
	}

	// Burst duplicate failures within cooldown should not trigger another healthCheck.
	gb.onDialFailed(C.Hysteria2, errors.New("i/o timeout"), func() {
		calls.Add(1)
	})
	time.Sleep(30 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("expected cooldown debounce to keep healthCheck calls at 1, got %d", calls.Load())
	}
}
