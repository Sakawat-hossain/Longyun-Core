// Package ntp provide time.Now
//
// DON'T import other package in mihomo to keep minimal internal dependencies
package ntp

import (
	"sync"
	"sync/atomic"
	"time"
)

var _offset atomic.Int64 // [time.Duration]
var (
	_skewMu       sync.RWMutex
	_skewCallback func(offset time.Duration)
)

func SetOffset(offset time.Duration) {
	_offset.Store(int64(offset))
}

func GetOffset() time.Duration {
	return time.Duration(_offset.Load())
}

// SetSkewCallback registers a hook notified whenever NTP measures a non-trivial
// system clock offset (e.g. >= 15s) that would break TLS/REALITY/VMess handshakes.
func SetSkewCallback(fn func(offset time.Duration)) {
	_skewMu.Lock()
	_skewCallback = fn
	_skewMu.Unlock()
}

func NotifySkew(offset time.Duration) {
	_skewMu.RLock()
	fn := _skewCallback
	_skewMu.RUnlock()
	if fn != nil {
		fn(offset)
	}
}

func Now() time.Time {
	now := time.Now()
	if offset := GetOffset(); offset != 0 {
		now = now.Add(offset)
	}
	return now
}
