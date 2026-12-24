package messages

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/gomaja/go-m3ua/messages/params"
)

// Keep the envelope valid so mutations exercise the entire routing label,
// user octets and each possible padding width (RFC 4666 §§3.2, 3.3.1).
func FuzzProtocolDataRoundTrip(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 0, 4, 5, 6, 3, 2, 1, 15, 0xde, 0xad})
	f.Add(make([]byte, 12))
	f.Add(make([]byte, 11))
	f.Add(make([]byte, 65531))
	f.Add(make([]byte, 65532))
	f.Fuzz(func(t *testing.T, value []byte) {
		pd := params.NewParam(int(params.ProtocolData), value)
		msg := NewData(nil, params.NewRoutingContext(1), pd, nil)
		wire := bytes.Repeat([]byte{0xff}, msg.MarshalLen())
		err := msg.MarshalTo(wire)
		if len(value) < 12 || len(value) > 65531 {
			if !errors.Is(err, params.ErrInvalidLength) {
				t.Fatalf("value length %d: %v", len(value), err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if int(binary.BigEndian.Uint32(wire[4:])) != len(wire) || int(binary.BigEndian.Uint16(wire[18:])) != len(value)+4 || !bytes.Equal(wire[20:20+len(value)], value) {
			t.Fatal("DATA framing or value changed")
		}
		for _, pad := range wire[20+len(value):] {
			if pad != 0 {
				t.Fatal("nonzero outbound padding")
			}
		}
		var owned Data
		if err := owned.UnmarshalBinary(wire); err != nil {
			t.Fatal(err)
		}
		clear(wire)
		label, err := owned.ProtocolData.ProtocolData()
		if err != nil {
			t.Fatal(err)
		}
		if label.OriginatingPointCode != binary.BigEndian.Uint32(value) || label.DestinationPointCode != binary.BigEndian.Uint32(value[4:]) ||
			label.ServiceIndicator != value[8] || byte(label.NetworkIndicator) != value[9] || label.MessagePriority != value[10] || label.SignallingLinkSelection != value[11] || !bytes.Equal(label.Data, value[12:]) {
			t.Fatal("routing label or user data changed")
		}
		got, err := label.MarshalBinary()
		if err != nil || !bytes.Equal(got, value) {
			t.Fatalf("Protocol Data round trip: %v", err)
		}
	})
}

// Exercise all six RFC 4666 §3.4 bodies with a matching common header,
// including TLV insertions and truncations that change the frame size.
func FuzzSSNMWire(f *testing.F) {
	for _, fixture := range validTypedMessageFixtures() {
		if fixture.message.MessageClass() != MsgClassSSNM {
			continue
		}
		wire, err := fixture.message.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(wire[3]-1, wire[8:])
	}
	f.Fuzz(func(t *testing.T, kind byte, body []byte) {
		typ := 1 + kind%6
		wire, err := NewHeader(1, MsgClassSSNM, typ, body).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		msg, err := Parse(wire)
		if err != nil {
			return
		}
		clear(wire)
		out, err := msg.MarshalBinary()
		if err != nil || len(out) != msg.MarshalLen() || out[3] != typ {
			t.Fatalf("SSNM %d marshal: %v", typ, err)
		}
		again, err := Parse(out)
		if err != nil || !reflect.DeepEqual(msg, again) {
			t.Fatalf("SSNM %d round trip: %v", typ, err)
		}
	})
}
