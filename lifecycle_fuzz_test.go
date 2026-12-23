package m3ua

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

// FuzzASPLifecycle interleaves an RC2 Inactive procedure with BEAT rounds,
// unsolicited RC1 withdrawal and shutdown. Virtual time and a synchronous
// transport make every event boundary reproducible (RFC 4666 §§4.3.4.4,
// 4.3.4.6 and 4.9).
func FuzzASPLifecycle(f *testing.F) {
	f.Add([]byte{0, 1, 0, 2, 0, 3, 4, 5, 6})
	f.Add([]byte{2, 2, 0, 3, 5, 0, 4, 6})
	f.Add([]byte{0, 0, 0, 4, 0, 5, 6})
	f.Add([]byte{6})
	f.Fuzz(func(t *testing.T, events []byte) {
		synctest.Test(t, func(t *testing.T) {
			c, _ := newTestConn(t, StateASPActive, RoleASP)
			c.noteRoutingContextsAcked(params.NewRoutingContext(1, 2))
			c.cfg.TAck, c.cfg.TAckRetries = time.Second, 64
			c.hb = HeartbeatInfo{Enabled: true, Timer: 2 * time.Second, Interval: time.Second}
			var current, previous *messages.HeartbeatAck
			echoes := make(chan *messages.HeartbeatAck, 1)
			var sends atomic.Int32
			c.signalWriter = func(m messages.M3UA) (int, error) {
				switch msg := m.(type) {
				case *messages.Heartbeat:
					echoes <- messages.NewHeartbeatAck(msg.HeartbeatData.Copy())
				case *messages.AspInactive:
					sends.Add(1)
				}
				return m.MarshalLen(), nil
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			c.allowHeartbeat()
			go c.heartbeat(ctx)
			if _, err := c.beginASPInactive(ctx, params.NewRoutingContext(2)); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			wantSends := int32(1)
			active := [2]bool{true, true}
			for i, event := range events[:min(len(events), 48)] {
				select {
				case echo := <-echoes:
					previous, current = current, echo
				default:
				}
				switch event % 7 {
				case 0:
					time.Sleep(time.Second)
					if active[1] {
						wantSends++
					}
				case 1:
					c.notePeerActivity()
				case 2:
					pending := len(c.currentBeatData()) != 0
					if err := c.handleHeartbeatAck(current); (err == nil) != pending {
						t.Fatalf("step %d: echo pending=%t, err=%v", i, pending, err)
					}
				case 3:
					if previous != nil && c.handleHeartbeatAck(previous) == nil {
						t.Fatalf("step %d: old echo accepted", i)
					}
				case 4, 5:
					index := int(event%7) - 4
					ack := messages.NewAspInactiveAck(params.NewRoutingContext(uint32(index+1)), nil)
					if err := c.handleAspInactiveAck(ack); err != nil {
						t.Fatal(err)
					}
					active[index] = false
				case 6:
					stop()
					synctest.Wait()
					fuzzCancelWithdrawal(t, c)
					return
				}
				synctest.Wait()
				wantPending := 0
				if active[1] {
					wantPending = 1
				}
				if got := sends.Load(); got != wantSends || c.pendingTAck() != wantPending {
					t.Fatalf("step %d: sends=%d want %d, pending=%d", i, got, wantSends, c.pendingTAck())
				}
				for j, want := range active {
					if c.outboundRoutingContextActive(uint32(j+1)) != want {
						t.Fatalf("step %d: RC%d active want %t", i, j+1, want)
					}
				}
				if (c.State() == StateASPActive) != (active[0] || active[1]) {
					t.Fatalf("step %d: state %v, active %v", i, c.State(), active)
				}
			}
		})
	})
}

func fuzzCancelWithdrawal(t *testing.T, c *Association) {
	t.Helper()
	buffer := newFullSendBuffer()
	c.signalWriter = nil
	c.controlTransport = buffer
	c.transportCloser = buffer.close
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.ShutdownContext(ctx) }()
	synctest.Wait()
	if len(buffer.waiting) != 1 {
		t.Fatal("withdrawal never reached the blocked transport")
	}
	cancel()
	synctest.Wait()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || c.pendingTAck() != 0 || c.State() != StateASPDown {
			t.Fatalf("cancelled shutdown: %v, pending=%d state=%v", err, c.pendingTAck(), c.State())
		}
	default:
		t.Fatal("shutdown still waiting after cancellation")
	}
	select {
	case <-buffer.closed:
	default:
		t.Fatal("transport still open")
	}
}
