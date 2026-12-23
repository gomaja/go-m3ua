package m3ua

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

func TestDirectASPDataDrainsBeforeWithdrawal(t *testing.T) {
	c := newSendAllocationAssociation(t)
	release := holdASPTestLock(t, &c.sendMu)
	write := startASPTestCall(func() error { _, err := c.WriteDataContext(t.Context(), allocationRequest(1)); return err })
	if !awaitASPTestStack(t, write, "(*Association).submitDataContext(", "lockSlow(") {
		t.Fatalf("DATA did not queue: %v", write.err)
	}
	ack := startASPTestCall(func() error {
		return c.handleAspInactiveAck(messages.NewAspInactiveAck(params.NewRoutingContext(1), nil))
	})
	blocked := awaitASPTestStack(t, ack, "(*Association).noteRoutingContextsUnacked(", "(*RWMutex).Lock(")
	release()
	if err := write.wait(t, "admitted DATA"); err != nil {
		t.Fatal(err)
	}
	if err := ack.wait(t, "withdrawal"); err != nil {
		t.Fatal(err)
	}
	if !blocked {
		t.Fatal("withdrawal passed DATA queued for the socket")
	}
	if _, err := c.WriteData(allocationRequest(1)); err == nil {
		t.Fatal("DATA accepted after withdrawal")
	}
}

func TestDirectASPDataWaitsForActivationBarrier(t *testing.T) {
	c := newSendAllocationAssociation(t)
	unlock := holdASPTestLock(t, &c.aspTransferMu)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := startASPTestCall(func() error { _, err := c.WriteDataContext(ctx, allocationRequest(1)); return err })
	if !awaitASPTestStack(t, w, "(*RWMutex).readLock(") {
		t.Fatalf("DATA bypassed activation barrier: %v", w.err)
	}
	cancel()
	if err := w.wait(t, "cancelled DATA"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	unlock()
}

func TestDirectASPDataRechecksRCBehindWithdrawal(t *testing.T) {
	c, capture := newDataWriteAssociation(t, 1, 2)
	unlock := holdASPTestLock(t, &c.aspTransferMu)
	w := startASPTestCall(func() error { _, err := c.WriteData(allocationRequest(1)); return err })
	if !awaitASPTestStack(t, w, "(*RWMutex).readLock(") {
		t.Fatalf("DATA bypassed withdrawal: %v", w.err)
	}
	// Finish the scope mutation that owns the write side of the barrier.
	// RC2 keeps the aggregate state ACTIVE throughout.
	c.muAckedRCs.Lock()
	delete(c.ackedRCs, 1)
	c.muAckedRCs.Unlock()
	unlock()
	err := w.wait(t, "queued write")
	requireDataWriteError(t, err, DataNotSent, ErrRoutingContextNotActive)
	if capture.submissions() != 0 {
		t.Fatal("withdrawn RC reached transport")
	}
}

func TestShutdownCancelsInitialWithdrawal(t *testing.T) {
	for _, step := range []string{"retry", "send", "inactive", "down"} {
		t.Run(step, func(t *testing.T) {
			state := StateASPActive
			if step == "down" {
				state = StateASPInactive
			}
			c, _ := newTestConn(t, state, RoleASP)
			buffer := newFullSendBuffer()
			c.signalWriter = nil
			c.controlTransport = buffer
			c.transportCloser = buffer.close
			c.cfg.ControlWriteTimeout = time.Hour
			var release func()
			switch step {
			case "retry":
				release = holdASPTestLock(t, &c.tack.retryMu)
			case "send":
				release = holdASPTestLock(t, &c.sendMu)
			default:
				release = func() { close(buffer.space) }
			}
			defer release()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			call := startASPTestCall(func() error { return c.ShutdownContext(ctx) })
			if step == "retry" || step == "send" {
				if !awaitASPTestStack(t, call, "(*Association).ShutdownContext(", "lockSlow(") {
					t.Fatalf("early shutdown: %v", call.err)
				}
			} else {
				receiveASPTest(t, buffer.waiting, "initial withdrawal")
			}
			cancel()
			select {
			case <-buffer.closed:
			case <-time.After(time.Second):
				t.Fatal("shutdown cancellation did not release transport")
			}
			if err := call.wait(t, "shutdown"); !errors.Is(err, context.Canceled) {
				t.Fatalf("shutdown: %v", err)
			}
			if c.pendingTAck() != 0 || len(buffer.waitedFrames()) != 0 {
				t.Fatal("withdrawal survived shutdown cancellation")
			}
		})
	}
}

func TestCancellationBetweenWithdrawalRegistrationAndSubmission(t *testing.T) {
	c, _ := newTestConn(t, StateASPActive, RoleASP)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := c.startTAckRequest(ctx, messages.NewAspInactive(nil, nil), requestAspInactive, true)
	unlock := holdASPTestLock(t, &c.tack.retryMu)
	defer unlock()
	call := startASPTestCall(func() error { _, err := c.writePendingControl(ctx, req, req.msg); return err })
	if !awaitASPTestStack(t, call, "(*Association).submitPendingControl(", "lockSlow(") {
		t.Fatalf("early submission: %v", call.err)
	}
	cancel()
	if err := call.wait(t, "cancelled retry lock"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	c.cancelTAckRequest(req)
}

func TestHeartbeatRetiresRoundDuringInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := newTestConn(t, StateASPActive, RoleASP)
		c.hb = HeartbeatInfo{Enabled: true, Timer: 2 * time.Second, Interval: time.Second}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c.allowHeartbeat()
		go c.heartbeat(ctx)
		synctest.Wait()
		first := c.currentBeatData()
		if len(first) == 0 {
			t.Fatal("missing BEAT")
		}
		time.Sleep(time.Second)
		c.notePeerActivity()
		time.Sleep(time.Second)
		synctest.Wait()
		if err := c.handleHeartbeatAck(messages.NewHeartbeatAck(params.NewHeartbeatData(first))); err == nil {
			t.Fatal("expired echo accepted during interval")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if len(c.currentBeatData()) == 0 {
			t.Fatal("next BEAT not pending")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case err := <-c.errChan:
			if !errors.Is(err, ErrHeartbeatExpired) {
				t.Fatal(err)
			}
		default:
			t.Fatal("old echo satisfied next BEAT")
		}
	})
}

func TestTAckStartsAtSuccessfulSubmission(t *testing.T) {
	for _, kind := range []string{"up", "active", "inactive", "down"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, _ := newTestConn(t, StateASPActive, RoleASP)
				c.cfg.TAck = time.Second
				c.cfg.ApplicationServers[1].TrafficMode = params.TrafficModeOverride
				count := 1
				if kind == "active" {
					count = 2
				}
				sends := make(chan time.Time, 2*count+1)
				remaining := count
				c.signalWriter = func(m messages.M3UA) (int, error) {
					// Stagger both Active groups. Each must get its own full
					// interval, even if another group's submission is delayed.
					if remaining > 0 {
						remaining--
						time.Sleep(time.Second / 4)
					}
					sends <- time.Now()
					return m.MarshalLen(), nil
				}
				var err error
				switch kind {
				case "up":
					_, err = c.beginASPSM()
				case "active":
					_, err = c.beginASPActive(params.NewRoutingContext(1, 2))
				case "inactive":
					_, err = c.beginASPInactive(t.Context(), nil)
				case "down":
					_, err = c.beginASPDown(t.Context(), false)
				}
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if len(sends) != count {
					t.Fatalf("initial submissions = %d, want %d", len(sends), count)
				}
				for i := range count {
					initial := <-sends
					time.Sleep(time.Until(initial.Add(c.cfg.TAck)) - time.Nanosecond)
					synctest.Wait()
					if len(sends) != count-1 {
						t.Fatalf("early retry for group %d at %v", i, time.Now())
					}
					time.Sleep(time.Nanosecond)
					synctest.Wait()
					if len(sends) != count {
						t.Fatalf("missing retry for group %d at %v", i, time.Now())
					}
				}
			})
		})
	}
}

func TestCumulativeASPOverrides(t *testing.T) {
	for _, scoped := range []bool{false, true} {
		c, _ := newTestConnWithContexts(t, StateASPActive, RoleASP, 1, 2)
		if scoped {
			c.noteRoutingContextsAcked(params.NewRoutingContext(1, 2))
		}
		for _, rc := range []uint32{1, 2} {
			c.handleSignals(t.Context(), messages.NewNotify(params.NewStatus(params.AlternateAspActive), nil, params.NewRoutingContext(rc), nil))
			want := StateASPActive
			if rc == 2 {
				want = StateASPInactive
			}
			if c.State() != want || c.outboundRoutingContextActive(rc) {
				t.Errorf("scoped=%t after RC%d state=%v, want %v and no permission for RC%d", scoped, rc, c.State(), want, rc)
			}
		}
	}
}
