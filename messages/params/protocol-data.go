// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package params

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/gomaja/go-pointcode"
)

// Service Indicator definitions. RFC 4666 §3.3.1 carries the original SS7 SI
// in Protocol Data; §3.4.5 aligns these values with the MTP3-User Identity table.
const (
	ServiceIndUnused                 uint8 = 0
	ServiceIndSCCP                   uint8 = 3
	ServiceIndTUP                    uint8 = 4
	ServiceIndISUP                   uint8 = 5
	ServiceIndBroadbandISUP          uint8 = 9
	ServiceIndSatelliteISUP          uint8 = 10
	ServiceIndAALType2Signalling     uint8 = 12
	ServiceIndBICC                   uint8 = 13
	ServiceIndGatewayControlProtocol uint8 = 14
)

// ProtocolDataPayload is a M3UA ProtocolDataPayload.
type ProtocolDataPayload struct {
	OriginatingPointCode uint32
	DestinationPointCode uint32
	ServiceIndicator     uint8
	// NetworkIndicator preserves the received octet, including unknown values.
	// Applications can call Valid to check the Q.704 (07/96) §14.2.2 range.
	NetworkIndicator        pointcode.NetworkIndicator
	MessagePriority         uint8
	SignallingLinkSelection uint8
	Data                    []byte
}

// NewProtocolDataPayload creates a new ProtocolDataPayload payload.
// Note that this does not contain the Tag and Length inside.
// You need to create new Param using serialized ProtocolDataPayload.
func NewProtocolDataPayload(opc, dpc uint32, si uint8, ni pointcode.NetworkIndicator, mp, sls uint8, data []byte) *ProtocolDataPayload {
	return &ProtocolDataPayload{
		OriginatingPointCode:    opc,
		DestinationPointCode:    dpc,
		ServiceIndicator:        si,
		NetworkIndicator:        ni,
		MessagePriority:         mp,
		SignallingLinkSelection: sls,
		Data:                    data,
	}
}

// NewProtocolData creates a new ProtocolData.
// Note that this returns *Param, as no specific structure in this parameter.
// Also, Payload will be serialized and not accessible until calling ProtocolData() func.
func NewProtocolData(opc, dpc uint32, si uint8, ni pointcode.NetworkIndicator, mp, sls uint8, data []byte) *Param {
	pd, _ := NewProtocolDataPayload(opc, dpc, si, ni, mp, sls, data).MarshalBinary()
	p := &Param{
		Tag:  ProtocolData,
		Data: pd,
	}
	p.SetLength()

	return p
}

// ProtocolData returns ProtocolDataPayload
func (p *Param) ProtocolData() (*ProtocolDataPayload, error) {
	if p.Tag != ProtocolData {
		return nil, ErrInvalidType
	}

	return ParseProtocolDataPayload(p.Data)
}

// MarshalBinary returns the byte sequence generated from a M3UA ProtocolDataPayload instance.
func (p *ProtocolDataPayload) MarshalBinary() ([]byte, error) {
	b := make([]byte, p.MarshalLen())
	if err := p.MarshalTo(b); err != nil {
		return nil, err
	}
	return b, nil
}

// MarshalTo puts the byte sequence in the byte array given as b.
func (p *ProtocolDataPayload) MarshalTo(b []byte) error {
	if len(b) < p.MarshalLen() {
		return ErrTooShortToMarshalBinary
	}

	binary.BigEndian.PutUint32(b[0:4], p.OriginatingPointCode)
	binary.BigEndian.PutUint32(b[4:8], p.DestinationPointCode)
	b[8] = p.ServiceIndicator
	b[9] = uint8(p.NetworkIndicator)
	b[10] = p.MessagePriority
	b[11] = p.SignallingLinkSelection
	copy(b[12:p.MarshalLen()], p.Data)
	return nil
}

// ParseProtocolDataPayload borrows b for Data. Keep b unchanged while using it.
func ParseProtocolDataPayload(b []byte) (*ProtocolDataPayload, error) {
	if len(b) < 12 {
		return nil, ErrTooShortToParse
	}
	return &ProtocolDataPayload{
		OriginatingPointCode: binary.BigEndian.Uint32(b[0:4]),
		DestinationPointCode: binary.BigEndian.Uint32(b[4:8]),
		ServiceIndicator:     b[8],
		// RFC 4666 §3.3.1 specifies no receive error for unused NI bits.
		NetworkIndicator:        pointcode.NetworkIndicator(b[9]),
		MessagePriority:         b[10],
		SignallingLinkSelection: b[11],
		Data:                    b[12:],
	}, nil
}

// UnmarshalBinary decodes Protocol Data and owns the retained user octets.
func (p *ProtocolDataPayload) UnmarshalBinary(b []byte) error {
	decoded, err := ParseProtocolDataPayload(b)
	if err != nil {
		return err
	}
	*p = *decoded
	p.Data = bytes.Clone(p.Data)
	return nil
}

// MarshalLen returns serial length in integer.
func (p *ProtocolDataPayload) MarshalLen() int {
	return 12 + len(p.Data)
}

// String returns the M3UA header values in human readable format.
func (p *ProtocolDataPayload) String() string {
	return fmt.Sprintf("{OriginatingPointCode: %d, DestinationPointCode: %d, ServiceIndicator: %d, NetworkIndicator: %d, MessagePriority: %d, SignallingLinkSelection: %d, Data: %x}",
		p.OriginatingPointCode,
		p.DestinationPointCode,
		p.ServiceIndicator,
		p.NetworkIndicator,
		p.MessagePriority,
		p.SignallingLinkSelection,
		p.Data,
	)
}
