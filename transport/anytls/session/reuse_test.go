package session

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestDeadIdleStreamRedialsOnce(t *testing.T) {
	dials := 0
	stop := errors.New("test dial stopped")
	c := NewClient(context.Background(), func(context.Context) (net.Conn, error) {
		dials++
		return nil, stop
	}, nil, "", time.Hour, time.Hour, 0, false)
	defer c.Close()
	a, b := net.Pipe()
	defer b.Close()
	session := &Session{conn: a, die: make(chan struct{})}
	session.Close()
	c.idleSession.Insert(1, session)
	_, err := c.CreateStream(context.Background())
	if !errors.Is(err, stop) || dials != 1 {
		t.Fatalf("unexpected dials %d, error %v", dials, err)
	}
}
