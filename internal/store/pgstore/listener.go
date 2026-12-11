package pgstore

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// listener holds one dedicated connection in LISTEN mode and turns
// notifications into wake-ups for WaitForWork callers.
//
// It is an optimisation only (ARCHITECTURE D1): workers also poll with a
// bounded wait, so a lost notification, a dropped connection or a failed
// reconnect only lengthens idle latency. Whenever the listener (re)connects
// it wakes every waiter, because notifications sent while it was not
// listening are lost.
type listener struct {
	s      *Store
	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	wake      chan struct{}
	connected bool
	pid       uint32 // backend pid of the LISTEN session, for tests
}

const (
	listenBackoffMin = 100 * time.Millisecond
	listenBackoffMax = 5 * time.Second
)

func newListener(s *Store) *listener {
	ctx, cancel := context.WithCancel(context.Background())
	l := &listener{s: s, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{})}
	go l.run(ctx)
	return l
}

func (l *listener) stop() {
	l.cancel()
	<-l.done
}

// waitCh returns a channel closed at the next wake-up.
func (l *listener) waitCh() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.wake
}

func (l *listener) broadcast() {
	l.mu.Lock()
	close(l.wake)
	l.wake = make(chan struct{})
	l.mu.Unlock()
}

func (l *listener) setConnected(ok bool, pid uint32) {
	l.mu.Lock()
	l.connected, l.pid = ok, pid
	l.mu.Unlock()
}

func (l *listener) state() (bool, uint32) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.connected, l.pid
}

func (l *listener) run(ctx context.Context) {
	defer close(l.done)
	backoff := listenBackoffMin
	for {
		listened, err := l.session(ctx)
		l.setConnected(false, 0)
		if ctx.Err() != nil {
			return
		}
		if listened {
			backoff = listenBackoffMin
		}
		l.s.log.Warn("work notification listener disconnected; waiters fall back to polling",
			"channel", l.s.channel, "error", err, "retry_in", backoff)
		l.broadcast()
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		backoff = min(2*backoff, listenBackoffMax)
	}
}

// session connects, listens and relays notifications until the connection
// fails or ctx ends. listened reports whether LISTEN succeeded.
func (l *listener) session(ctx context.Context) (listened bool, err error) {
	cfg := l.s.pool.Config().ConnConfig.Copy()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return false, err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{l.s.channel}.Sanitize()); err != nil {
		return false, err
	}
	l.setConnected(true, conn.PgConn().PID())
	l.broadcast()
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return true, err
		}
		l.broadcast()
	}
}

// WaitForWork implements store.Store. It returns when a notification
// arrives on the channel, when max elapses, or with ctx.Err() when ctx ends.
// Spurious returns happen (any notification, listener reconnects).
func (s *Store) WaitForWork(ctx context.Context, max time.Duration) error {
	s.lstOnce.Do(func() { s.lst = newListener(s) })
	var wake <-chan struct{}
	if s.lst != nil {
		wake = s.lst.waitCh()
	}
	t := time.NewTimer(max)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
	case <-t.C:
	}
	return nil
}
