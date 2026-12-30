package v5

import (
	"errors"
	"github.com/metacubex/mihomo/common/atomic"
	"net"
	"testing"
	"time"
)

func TestDatagramQueueWaiters(t *testing.T) {
	var writer datagramWriter
	var closed, active atomic.Bool
	done := make(chan error, 64)
	send := func([]byte) error {
		if !active.CompareAndSwap(false, true) {
			return errors.New("concurrent waiters")
		}
		defer active.Store(false)
		time.Sleep(time.Microsecond)
		return nil
	}
	for i := 0; i < 64; i++ {
		go func() { done <- writer.send(&closed, send, nil) }()
	}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for i := 0; i < 64; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-timer.C:
			t.Fatal("writer failed to drain")
		}
	}
	closed.Store(true)
	if !errors.Is(writer.send(&closed, send, nil), net.ErrClosed) {
		t.Fatal("write after close")
	}
}
