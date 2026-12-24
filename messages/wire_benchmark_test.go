package messages_test

import (
	"testing"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

func BenchmarkWire(b *testing.B) {
	na, rc, pc := params.NewNetworkAppearance(7), params.NewRoutingContext(1), params.NewAffectedPointCode(0x123456)
	pd := params.NewProtocolData(1, 2, 3, 2, 0, 1, make([]byte, 128))
	for _, tc := range []struct {
		name    string
		message messages.M3UA
	}{
		{"DATA", messages.NewData(na, rc, pd, nil)},
		{"BEAT", messages.NewHeartbeat(params.NewHeartbeatData([]byte("challenge")))},
		{"BEATAck", messages.NewHeartbeatAck(params.NewHeartbeatData([]byte("challenge")))},
		{"DUNA", messages.NewDestinationUnavailable(na, rc, pc, nil)},
		{"DAVA", messages.NewDestinationAvailable(na, rc, pc, nil)},
		{"DAUD", messages.NewDestinationStateAudit(na, rc, pc, nil)},
		{"SCON", messages.NewSignallingCongestion(na, rc, pc, nil, params.NewCongestionIndications(2), nil)},
		{"DUPU", messages.NewDestinationUserPartUnavailable(na, rc, pc, params.NewUserCause(params.SCCP, params.Unequipped), nil)},
		{"DRST", messages.NewDestinationRestricted(na, rc, pc, nil)},
	} {
		wire, err := tc.message.MarshalBinary()
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/MarshalTo", func(b *testing.B) {
			dst := make([]byte, len(wire))
			for b.Loop() {
				if err := tc.message.MarshalTo(dst); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/Parse", func(b *testing.B) {
			for b.Loop() {
				if _, err := messages.Parse(wire); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	ps := []*params.Param{na, rc, pd}
	wire, err := params.MarshalMultiParams(ps)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("TLV/MarshalMultiParams", func(b *testing.B) {
		for b.Loop() {
			if _, err := params.MarshalMultiParams(ps); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("TLV/ParseMultiParams", func(b *testing.B) {
		for b.Loop() {
			if _, err := params.ParseMultiParams(wire); err != nil {
				b.Fatal(err)
			}
		}
	})
	single, err := pd.MarshalBinary()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("TLV/MarshalTo", func(b *testing.B) {
		for b.Loop() {
			if err := pd.MarshalTo(single); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("TLV/Parse", func(b *testing.B) {
		for b.Loop() {
			if _, err := params.Parse(single); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("APC/First", func(b *testing.B) {
		for b.Loop() {
			_ = pc.AffectedPointCode()
		}
	})
}
