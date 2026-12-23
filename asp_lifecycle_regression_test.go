package m3ua

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
	"github.com/gomaja/go-sctp"
)

func TestASPDataSubmissionPanicReleasesBarrier(t *testing.T) {
	c, _ := newDataWriteAssociation(t, 1)
	c.dataWriter = func([]byte, *sctp.SndInfo) (int, error) { panic("submission") }
	func() {
		defer func() {
			if got := recover(); got != "submission" {
				t.Fatalf("recovered %v, want submission panic", got)
			}
		}()
		_, _ = c.WriteData(allocationRequest(1))
	}()
	if !c.aspTransferMu.TryLock() {
		// Release the leaked reader so test cleanup can still close the association.
		c.aspTransferMu.RUnlock()
		t.Fatal("submission panic left the transfer barrier locked")
	}
	c.aspTransferMu.Unlock()
}

func TestShutdownCancelsBlockedAutomaticActivation(t *testing.T) {
	c := initialSubmissionAssociation(t, "ASP")
	c.cfg.ASPProcedures = ipspInitiationPolicy(false, true)
	c.cfg.ControlWriteTimeout = time.Hour
	c.stateEntered = true
	c.appliedState = StateASPDown
	buffer := newFullSendBuffer()
	defer close(buffer.space)
	c.signalWriter = nil
	c.controlTransport = buffer
	c.transportCloser = buffer.close
	entry := startASPTestCall(func() error { return c.handleStateUpdate(StateASPInactive) })
	receiveASPTest(t, buffer.waiting, "blocked automatic ASP Active")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	shutdown := startASPTestCall(func() error { return c.ShutdownContext(ctx) })
	if !awaitASPTestStack(t, shutdown, "(*Association).ShutdownContext(", "sync.(*RWMutex).RLock(") {
		t.Fatalf("shutdown returned before cancellation: %v", shutdown.err)
	}
	cancel()
	select {
	case <-buffer.closed:
	case <-time.After(time.Second):
		t.Fatal("shutdown waited for the automatic write before releasing SCTP")
	}
	if err := shutdown.wait(t, "cancelled shutdown"); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown = %v", err)
	}
	_ = entry.wait(t, "automatic activation")
	if c.State() != StateASPDown || c.pendingTAck() != 0 || len(buffer.waitedFrames()) != 0 {
		t.Fatal("automatic activation survived cancellation")
	}
}

func newTwoModeActivation(t *testing.T) *Association {
	t.Helper()
	c, _ := newTestConn(t, StateASPInactive, RoleASP)
	c.cfg.TAck = time.Hour
	c.cfg.ApplicationServers = []ASConfig{
		{ASKey: routingContextASKey(1), TrafficMode: params.TrafficModeLoadshare},
		{ASKey: routingContextASKey(2), TrafficMode: params.TrafficModeBroadcast},
	}
	c.noteNoRoutingContextsAcked()
	return c
}

func TestASPActiveAckCannotRetireUnsentGroup(t *testing.T) {
	c := newTwoModeActivation(t)
	var sent []uint32
	ack := func(rc uint32) error {
		return c.handleAspActiveAck(messages.NewAspActiveAck(nil, params.NewRoutingContext(rc), nil))
	}
	c.signalWriter = func(m messages.M3UA) (int, error) {
		rc := m.(*messages.AspActive).RoutingContext.RoutingContexts()[0]
		sent = append(sent, rc)
		if rc == 1 {
			if err := ack(2); err == nil || c.routingContextAcked(2) {
				t.Error("delayed Ack granted the unsent group")
			}
		}
		// The peer can acknowledge a submitted group before the write returns.
		return m.MarshalLen(), ack(rc)
	}
	if err := c.ActivateRoutingContexts(1, 2); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sent, []uint32{1, 2}) || c.pendingTAck() != 0 || !c.routingContextAcked(1) || !c.routingContextAcked(2) {
		t.Fatalf("sent %v, pending %d, want both groups sent and confirmed", sent, c.pendingTAck())
	}
}

func TestASPActiveAckCannotRetireGroupBlockedAfterEAGAIN(t *testing.T) {
	c := newTwoModeActivation(t)
	c.cfg.ControlWriteTimeout = time.Hour
	buffer := newFullSendBuffer()
	c.signalWriter = nil
	c.controlTransport = buffer
	c.transportCloser = buffer.close
	ack := func(rc uint32) error {
		return c.handleAspActiveAck(messages.NewAspActiveAck(nil, params.NewRoutingContext(rc), nil))
	}

	call := startASPTestCall(func() error { return c.ActivateRoutingContexts(1, 2) })
	awaitASPTestSend(t, buffer.waiting, call, "RC1 buffer wait")
	buffer.space <- struct{}{} // admit only RC1
	awaitASPTestSend(t, buffer.waiting, call, "RC2 buffer wait")
	if err := ack(1); err != nil {
		t.Fatal(err)
	}
	if err := ack(2); err == nil || c.routingContextAcked(2) || c.pendingTAck() != 1 {
		t.Fatalf("delayed Ack while RC2 blocked: err=%v, granted=%v, pending=%d", err, c.routingContextAcked(2), c.pendingTAck())
	}
	select {
	case <-call.done:
		t.Fatalf("activation returned before RC2 had buffer space: %v", call.err)
	default:
	}

	close(buffer.space)
	if err := call.wait(t, "RC2 submission"); err != nil {
		t.Fatal(err)
	}
	frames := buffer.waitedFrames()
	if len(frames) != 2 {
		t.Fatalf("accepted %d frames, want one per group", len(frames))
	}
	for i, frame := range frames {
		msg, err := messages.Parse(frame)
		if err != nil {
			t.Fatal(err)
		}
		active, ok := msg.(*messages.AspActive)
		if !ok || !slices.Equal(active.RoutingContext.RoutingContexts(), []uint32{uint32(i + 1)}) {
			t.Fatalf("frame %d = %v, want ASP Active for RC%d", i, msg, i+1)
		}
	}
	if c.routingContextAcked(2) || c.pendingTAck() != 1 {
		t.Fatal("delayed Ack carried over to the accepted RC2 frame")
	}
	if err := ack(2); err != nil || !c.routingContextAcked(2) || c.pendingTAck() != 0 {
		t.Fatalf("fresh RC2 Ack: err=%v, granted=%v, pending=%d", err, c.routingContextAcked(2), c.pendingTAck())
	}
}

func TestASPActiveAckRacingAcceptedBufferRetry(t *testing.T) {
	c := newTwoModeActivation(t)
	transport := &acceptanceWinsSender{newFullSendBuffer()}
	c.signalWriter = nil
	c.controlTransport = transport
	c.transportCloser = transport.close
	call := startASPTestCall(func() error { return c.ActivateRoutingContexts(2) })
	awaitASPTestSend(t, transport.waiting, call, "accepted RC2 send before return")
	if err := c.handleAspActiveAck(messages.NewAspActiveAck(nil, params.NewRoutingContext(2), nil)); err != nil {
		t.Fatal(err)
	}
	if err := call.wait(t, "accepted send"); err != nil {
		t.Fatal(err)
	}
	if len(transport.waitedFrames()) != 1 || !c.routingContextAcked(2) || c.pendingTAck() != 0 {
		t.Fatal("same-cycle Ack did not confirm exactly one accepted RC2 frame")
	}
}

func TestASPActiveAckStopsBlockedRetransmission(t *testing.T) {
	c := newTwoModeActivation(t)
	buffer := newFullSendBuffer()
	c.signalWriter = nil
	c.controlTransport = buffer
	c.transportCloser = buffer.close
	call := startASPTestCall(func() error { return c.ActivateRoutingContexts(2) })
	awaitASPTestSend(t, buffer.waiting, call, "initial RC2 send")
	buffer.space <- struct{}{}
	if err := call.wait(t, "accepted RC2 send"); err != nil {
		t.Fatal(err)
	}
	c.tack.mu.Lock()
	requests := c.pendingRequestsLocked(requestAspActive)
	c.tack.mu.Unlock()
	if len(requests) != 1 {
		t.Fatalf("pending Active requests = %d, want 1", len(requests))
	}
	req := requests[0]
	retry := startASPTestCall(func() error {
		c.tack.retryMu.Lock()
		defer c.tack.retryMu.Unlock()
		_, err := c.writeTAckControl(t.Context(), req, req.msg)
		return err
	})
	awaitASPTestSend(t, buffer.waiting, retry, "blocked RC2 retransmission")
	if err := c.handleAspActiveAck(messages.NewAspActiveAck(nil, params.NewRoutingContext(2), nil)); err != nil {
		t.Fatal(err)
	}
	if err := retry.wait(t, "cancelled retransmission"); err != nil {
		t.Fatal(err)
	}
	if len(buffer.waitedFrames()) != 1 || !c.routingContextAcked(2) || c.pendingTAck() != 0 {
		t.Fatal("Ack of the first frame did not stop the blocked retransmission")
	}
}

func TestASPWholeOverrideRequiresFreshAckPerContext(t *testing.T) {
	for _, scope := range []*params.Param{nil, params.NewRoutingContext(1, 2)} {
		c, capture := newDataWriteAssociation(t, 1, 2)
		c.recvStream.Store(0)
		c.handleSignals(t.Context(), messages.NewNotify(params.NewStatus(params.AlternateAspActive), nil, scope, nil))
		if c.State() != StateASPInactive {
			t.Fatalf("override left state %v", c.State())
		}
		if err := c.ActivateRoutingContexts(1); err != nil {
			t.Fatal(err)
		}
		if err := c.handleAspActiveAck(messages.NewAspActiveAck(nil, params.NewRoutingContext(1), nil)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.WriteData(allocationRequest(1)); err != nil {
			t.Fatal(err)
		}
		rc2 := allocationRequest(1)
		rc2.AS = writeScope(2)
		_, err := c.WriteData(rc2)
		requireDataWriteError(t, err, DataNotSent, ErrRoutingContextNotActive)
		if capture.submissions() != 1 {
			t.Fatal("unacknowledged RC2 reached transport")
		}
	}
}

func TestASPScopedOverridePreservesContextlessAS(t *testing.T) {
	c, _ := newTestConn(t, StateASPActive, RoleASP)
	c.cfg.ApplicationServers = []ASConfig{{}}
	c.addDynamicASKey(routingContextASKey(1), RoutingKey{}, false)
	c.noteRoutingContextsAcked(nil)
	c.handleSignals(t.Context(), messages.NewNotify(params.NewStatus(params.AlternateAspActive), nil, params.NewRoutingContext(1), nil))
	if c.State() != StateASPActive || c.outboundRoutingContextActive(1) {
		t.Fatalf("scoped override left state %v, RC1 active %v", c.State(), c.outboundRoutingContextActive(1))
	}
	release, err := c.admitDataWrite(ASKey{})
	if err != nil {
		t.Fatalf("contextless DATA refused: %v", err)
	}
	release()
}

func TestShutdownCancellationInterruptsGracefulRelease(t *testing.T) {
	c, _ := newTestConn(t, StateASPDown, RoleASP)
	closing := make(chan struct{})
	aborted := make(chan struct{})
	resume := make(chan struct{})
	defer close(resume)
	c.transportCloser = func() error {
		close(closing)
		select {
		case <-aborted:
		case <-resume:
		}
		return nil
	}
	c.transportAborter = func() error { close(aborted); return nil }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	call := startASPTestCall(func() error { return c.ShutdownContext(ctx) })
	receiveASPTest(t, closing, "graceful release")
	cancel()
	select {
	case <-aborted:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt graceful SCTP release")
	}
	if err := call.wait(t, "release"); err != nil || !errors.Is(c.Err(), ErrAssociationClosed) {
		t.Fatalf("late cancellation replaced the winning release: %v / %v", err, c.Err())
	}
}
