package messages

import (
	"bytes"
	"encoding"
	"errors"
	"reflect"
	"testing"

	"github.com/gomaja/go-m3ua/messages/params"
)

func TestBinaryUnmarshalOwnsInput(t *testing.T) {
	pd := params.NewProtocolData(1, 2, 3, 0, 0, 1, []byte("payload"))
	frame, err := NewData(nil, params.NewRoutingContext(9), pd, nil).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	tlv, err := pd.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	key := params.NewRoutingKey(params.NewRoutingKeyPayload(params.NewLocalRoutingKeyIdentifier(1), nil, nil, nil, params.NewRoutingKeyGroup(params.NewDestinationPointCode(6), nil, nil)))
	reg := params.NewRegistrationResult(params.NewRegistrationResultPayload(params.NewLocalRoutingKeyIdentifier(1), params.NewRegistrationStatus(params.SuccessfullyRegistered), params.NewRoutingContext(2)))
	dereg := params.NewDeregistrationResult(params.NewDeregResultPayload(params.NewRoutingContext(2), params.NewDeregistrationStatus(params.SuccessfullyDeregistered)))
	for _, tc := range []struct {
		dst   encoding.BinaryUnmarshaler
		input []byte
	}{
		{&Header{}, frame}, {&Data{}, frame}, {&Generic{}, frame}, {&params.Param{}, tlv}, {&params.ProtocolDataPayload{}, pd.Data},
		{&params.RoutingKeyPayload{}, key.Data}, {&params.RegistrationResultPayload{}, reg.Data}, {&params.DeregResultPayload{}, dereg.Data},
	} {
		t.Run(reflect.TypeOf(tc.dst).Elem().Name(), func(t *testing.T) {
			input := bytes.Clone(tc.input)
			want := reflect.New(reflect.TypeOf(tc.dst).Elem()).Interface().(encoding.BinaryUnmarshaler)
			if err := want.UnmarshalBinary(tc.input); err != nil {
				t.Fatal(err)
			}
			if err := tc.dst.UnmarshalBinary(input); err != nil {
				t.Fatal(err)
			}
			clear(input)
			if !reflect.DeepEqual(tc.dst, want) {
				t.Fatal("buffer reuse modified decoded value")
			}
		})
	}
}

func TestTypedUnmarshalOwnsExtensions(t *testing.T) {
	for _, fixture := range validTypedMessageFixtures() {
		t.Run(fixture.name, func(t *testing.T) {
			wire := appendUnknownParameters(t, fixture.message)
			want, got := newMessageFor(wire[2], wire[3]), newMessageFor(wire[2], wire[3])
			if err := want.UnmarshalBinary(bytes.Clone(wire)); err != nil {
				t.Fatal(err)
			}
			if err := got.UnmarshalBinary(wire); err != nil {
				t.Fatal(err)
			}
			clear(wire)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("buffer reuse modified header, parameters or extensions")
			}
		})
	}
}

func TestBorrowedDATAKeepsReceiveBuffer(t *testing.T) {
	frame, err := NewData(nil, nil, params.NewProtocolData(1, 2, 3, 0, 0, 1, []byte("test")), nil).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	msg, err := Parse(frame)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := msg.(*Data).ProtocolData.ProtocolData()
	if err != nil {
		t.Fatal(err)
	}
	if &payload.Data[0] != &frame[len(frame)-4] {
		t.Fatal("receive path copied user payload")
	}
}

func TestControlEncoderParameterIdentity(t *testing.T) {
	for _, fixture := range validTypedMessageFixtures() {
		m := fixture.message
		if m.MessageClass() == MsgClassTransfer || m.MessageClass() == MsgClassRKM {
			continue
		}
		t.Run(fixture.name, func(t *testing.T) {
			v := reflect.ValueOf(m).Elem()
			others := v.FieldByName("Others")
			for i := range v.NumField() {
				field := v.Field(i)
				if field.Type() != reflect.TypeFor[*params.Param]() {
					continue
				}
				name := v.Type().Field(i).Name
				original := field.Interface().(*params.Param)
				if original == nil {
					// The legacy AspIdentifier fields on BEAT and BEAT Ack
					// are not part of their wire format (RFC 4666 §3.5.5–6).
					continue
				}
				field.Set(reflect.ValueOf(params.NewParam(0xeffe, []byte("wrong"))))
				if _, err := m.MarshalBinary(); !errors.Is(err, params.ErrInvalidType) {
					t.Errorf("%s wrong tag: %v", name, err)
				}
				field.Set(reflect.ValueOf(original))
				others.Set(reflect.ValueOf([]*params.Param{original.Copy()}))
				if _, err := m.MarshalBinary(); !errors.Is(err, ErrInvalidParameter) {
					t.Errorf("duplicate %s in Others: %v", name, err)
				}
				field.SetZero()
				if _, err := m.MarshalBinary(); !errors.Is(err, ErrInvalidParameter) && !errors.Is(err, ErrMissingParameter) {
					t.Errorf("hidden %s in Others: %v", name, err)
				}
				others.SetZero()
				field.Set(reflect.ValueOf(original))
			}
		})
	}
}
