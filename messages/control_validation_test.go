package messages

import (
	"bytes"
	"errors"
	"testing"

	"github.com/gomaja/go-m3ua/messages/params"
)

// RFC 4666 §3.8.1 marks some fields mandatory only for particular codes.
// Use Generic to generate incomplete peer input independently of Error.
func TestErrorRequiredDetails(t *testing.T) {
	for _, tc := range []struct {
		code   uint32
		detail *params.Param
	}{
		{params.UnsupportedMessageErrorClass, params.NewDiagnosticInformation(nil)},
		{params.UnsupportedMessageErrorType, params.NewDiagnosticInformation([]byte("type"))},
		{params.ErrDestinationStatusUnknown, params.NewAffectedPointCode(42)},
		{params.ErrInvalidNetworkAppearance, params.NewNetworkAppearance(0)},
	} {
		code := params.NewErrorCode(tc.code)
		incomplete := NewError(code, nil, nil, nil, nil)
		peer, err := New(1, MsgClassManagement, MsgTypeError, code).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := incomplete.MarshalBinary(); !errors.Is(err, ErrMissingParameter) {
			t.Errorf("code %#x encoded without detail: %v", tc.code, err)
		}
		// The duty is the sender's: a peer omitting the detail is still heard.
		if received, err := Parse(peer); err != nil {
			t.Errorf("code %#x from a peer omitting the detail: %v", tc.code, err)
		} else if e, ok := received.(*Error); !ok || e.ErrorCode.ErrorCode() != tc.code {
			t.Errorf("code %#x decoded as %v", tc.code, received)
		}
		complete, err := New(1, MsgClassManagement, MsgTypeError, code, tc.detail).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		got, err := Parse(complete)
		if err != nil {
			t.Fatalf("code %#x with detail: %v", tc.code, err)
		}
		wire, err := got.MarshalBinary()
		if err != nil || !bytes.Equal(wire, complete) {
			t.Fatalf("code %#x round trip: %x %v", tc.code, wire, err)
		}
	}

	// RFC 4666 §4.3.4.3 directs sending Invalid Routing Context without a
	// Routing Context parameter when a contextless ASP Active finds no RKs.
	for _, rc := range []*params.Param{nil, params.NewRoutingContext(0, 1)} {
		msg := NewError(params.NewErrorCode(params.ErrInvalidRoutingContext), rc, nil, nil, nil)
		wire, err := msg.MarshalBinary()
		if err != nil {
			t.Fatalf("Invalid Routing Context (rc=%v) MarshalBinary: %v", rc != nil, err)
		}
		got, err := Parse(wire)
		if err != nil {
			t.Fatalf("Invalid Routing Context (rc=%v) Parse: %v", rc != nil, err)
		}
		reencoded, err := got.MarshalBinary()
		if err != nil || !bytes.Equal(reencoded, wire) {
			t.Fatalf("Invalid Routing Context (rc=%v) round trip: %x %v", rc != nil, reencoded, err)
		}
	}
}

func TestTLVAppendDoesNotOverwriteSibling(t *testing.T) {
	wire, err := NewAspUp(params.NewAspIdentifier(1), params.NewInfoString("xyz")).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	msg, err := ParseAspUp(wire)
	if err != nil {
		t.Fatal(err)
	}
	msg.AspIdentifier.Data = append(msg.AspIdentifier.Data, make([]byte, 7)...)
	if msg.InfoString.InfoString() != "xyz" {
		t.Fatal("append overwrote the following INFO String")
	}
}

func TestMarshalMultiParamsBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  *params.Param
		want error
	}{
		{"nil", nil, params.ErrInvalidType},
		{"oversize", params.NewHeartbeatData(make([]byte, 65532)), params.ErrInvalidLength},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := params.MarshalMultiParams([]*params.Param{params.NewRoutingContext(1), tc.bad})
			if wire != nil || !errors.Is(err, tc.want) {
				t.Fatalf("got %d bytes, %v", len(wire), err)
			}
		})
	}
}

func TestGenericNilParameter(t *testing.T) {
	msg := New(1, MsgClassASPSM, MsgTypeHeartbeat, nil)
	if _, err := msg.MarshalBinary(); !errors.Is(err, params.ErrInvalidType) {
		t.Fatalf("nil parameter: %v", err)
	}
}
