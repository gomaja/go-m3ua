package m3ua

import (
	"bytes"
	"context"
	"testing"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

// Fuzz the transport boundary as well as dispatch. The same bytes must be
// inert under a foreign PPID, regardless of state (RFC 4666 §7.1).
func FuzzDispatchRaw(f *testing.F) {
	for _, msg := range []messages.M3UA{
		messages.NewAspUp(nil, nil), messages.NewAspDown(nil),
		messages.NewHeartbeat(params.NewHeartbeatData([]byte("alive"))),
		messages.NewAspActive(nil, params.NewRoutingContext(1), nil),
		messages.NewError(params.NewErrorCode(params.ErrProtocolError), nil, nil, nil, nil),
		messages.NewNotify(params.NewStatus(params.AsStateActive), nil, nil, nil),
		messages.NewDestinationStateAudit(nil, nil, params.NewAffectedPointCode(1), nil),
		messages.NewDeregistrationRequest(params.NewRoutingContext(1)),
		messages.NewData(nil, params.NewRoutingContext(1), params.NewProtocolData(1, 2, 3, 0, 0, 1, []byte{7}), nil),
	} {
		wire, err := msg.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(wire, uint8(2), uint16(0), uint32(3))
		f.Add(wire, uint8(4), uint16(1), uint32(0))
	}
	f.Add([]byte{1, 0, 3, 3, 0, 0, 0, 8}, uint8(0), uint16(1), uint32(4))
	f.Fuzz(func(t *testing.T, wire []byte, mode uint8, stream uint16, ppid uint32) {
		role := []Role{RoleASP, RoleSGP}[mode%2]
		state := State((mode / 2) % 3)
		a, sent := newTestConn(t, state, role)
		a.dispatchRaw(context.Background(), inbound{kind: inboundMessage, data: wire, stream: stream, ppid: ppid})
		if ppid != 0 && ppid != M3UAPPID {
			if a.State() != state || len(*sent)+len(a.errChan)+len(a.stateChan)+len(a.dataChan) != 0 || a.lastRecv.Load() != 0 {
				t.Fatal("foreign PPID reached dispatch")
			}
			return
		}
		if len(wire) < 4 {
			return
		}
		if wire[2] == messages.MsgClassManagement && wire[3] == messages.MsgTypeError && (len(a.errChan) != 0 || len(*sent) != 0) {
			t.Fatal("ERR triggered a reply")
		}
		if wire[2] == messages.MsgClassTransfer && stream == 0 && len(a.dataChan) != 0 {
			t.Fatal("DATA delivered on stream zero")
		}
		if wire[0] != 1 || wire[2] != messages.MsgClassASPSM || wire[3] != messages.MsgTypeHeartbeat {
			return
		}
		beat, err := messages.ParseHeartbeat(wire)
		if err != nil {
			return
		}
		if len(*sent) != 1 {
			t.Fatal("missing or repeated BEAT Ack")
		}
		ack, ok := (*sent)[0].(*messages.HeartbeatAck)
		if !ok || a.State() != state {
			t.Fatal("BEAT changed state or produced the wrong reply")
		}
		want, err := beat.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		got, err := ack.MarshalBinary()
		if err != nil || !bytes.Equal(got[8:], want[8:]) {
			t.Fatal("BEAT parameters changed")
		}
	})
}
