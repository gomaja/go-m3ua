// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package messages

import (
	"testing"

	"github.com/gomaja/go-m3ua/messages/params"
)

func TestDestinationUserPartUnavailable(t *testing.T) {
	cases := []testCase{
		{
			"has-all",
			NewDestinationUserPartUnavailable(
				params.NewNetworkAppearance(1),
				params.NewRoutingContext(2),
				params.NewAffectedPointCode(3),
				params.NewUserCause(params.SCCP, params.Unequipped),
				params.NewInfoString("deadbeef"),
			),
			[]byte{
				// Header
				0x01, 0x00, 0x02, 0x05, 0x00, 0x00, 0x00, 0x34,
				// NetworkAppearance
				0x02, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x01,
				// RoutingContext
				0x00, 0x06, 0x00, 0x08, 0x00, 0x00, 0x00, 0x02,
				// AffectedPointCode
				0x00, 0x12, 0x00, 0x08, 0x00, 0x00, 0x00, 0x03,
				// User/Cause
				0x02, 0x04, 0x00, 0x08, 0x00, 0x01, 0x00, 0x03,
				// InfoString
				0x00, 0x04, 0x00, 0x0c, 0x64, 0x65, 0x61, 0x64, 0x62, 0x65, 0x65, 0x66,
			},
		},
	}

	runTests(t, cases, func(b []byte) (serializeable, error) {
		v, err := ParseDestinationUserPartUnavailable(b)
		if err != nil {
			return nil, err
		}
		v.Payload = nil
		return v, nil
	})
}

func TestDUPURejectsListsAndMasks(t *testing.T) {
	for _, apc := range []*params.Param{params.NewAffectedPointCode(3, 4), params.NewAffectedPointCodeWithMask(1, 3)} {
		cause := params.NewUserCause(params.SCCP, params.Unequipped)
		if _, err := NewDestinationUserPartUnavailable(nil, nil, apc, cause, nil).MarshalBinary(); err == nil {
			t.Error("typed marshal accepted invalid point code")
		}
		raw, err := New(1, MsgClassSSNM, MsgTypeDestinationUserPartUnavailable, apc, cause).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = ParseDestinationUserPartUnavailable(raw); err == nil {
			t.Error("typed unmarshal accepted invalid point code")
		}
	}
}
