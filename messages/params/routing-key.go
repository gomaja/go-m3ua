// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package params

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/gomaja/go-m3ua/internal/rkm"
)

// RoutingKeyGroup is one Destination Point Code and its optional Service
// Indicators and Originating Point Code List.
//
// RFC 4666 Section 3.6.1 permits this three-parameter grouping to repeat
// within one Routing Key. DestinationPointCode is mandatory in every group.
type RoutingKeyGroup struct {
	DestinationPointCode     *Param
	ServiceIndicators        *Param
	OriginatingPointCodeList *Param
}

// NewRoutingKeyGroup creates one repeatable Routing Key grouping.
func NewRoutingKeyGroup(dpc, si, opcs *Param) RoutingKeyGroup {
	return RoutingKeyGroup{
		DestinationPointCode:     dpc,
		ServiceIndicators:        si,
		OriginatingPointCodeList: opcs,
	}
}

// RoutingKeyPayload is the payload of RoutingKey.
//
// Groups is the only representation of the RFC 4666 Section 3.6.1 Destination
// Point Code, Service Indicators and Originating Point Code List grouping.
// That grouping repeats within one Routing Key, so a singular field naming
// only the first one cannot describe the parameter.
type RoutingKeyPayload struct {
	LocalRoutingKeyIdentifier, RoutingContext, TrafficModeType, NetworkAppearance *Param

	// Groups contains every DPC-led grouping in wire order.
	Groups []RoutingKeyGroup
	Others []*Param
}

// NewRoutingKeyPayload creates a Routing Key payload from its singleton
// sub-parameters and one or more DPC-led groupings.
func NewRoutingKeyPayload(rkID, rtCtx, tmType, nwApr *Param, groups ...RoutingKeyGroup) *RoutingKeyPayload {
	return &RoutingKeyPayload{
		LocalRoutingKeyIdentifier: rkID,
		RoutingContext:            rtCtx,
		TrafficModeType:           tmType,
		NetworkAppearance:         nwApr,
		Groups:                    append([]RoutingKeyGroup(nil), groups...),
	}
}

// Note that this parameter contains some optional parameters inside.

// NewRoutingKey creates a new RoutingKey.
// Note that this returns *Param, as no specific structure in this parameter.
func NewRoutingKey(rk *RoutingKeyPayload) *Param {
	if rk == nil {
		return invalidNestedParam(RoutingKey)
	}

	parameters := []*Param{
		rk.LocalRoutingKeyIdentifier,
		rk.RoutingContext,
		rk.TrafficModeType,
	}
	groups := rk.Groups
	if len(groups) == 0 {
		return invalidNestedParam(RoutingKey)
	}
	for _, group := range groups {
		if group.DestinationPointCode == nil {
			return invalidNestedParam(RoutingKey)
		}
	}
	for groupIndex, group := range groups {
		parameters = append(parameters, group.DestinationPointCode)
		if groupIndex == 0 {
			// Preserve the legacy constructor's RFC diagram order exactly.
			parameters = append(parameters, rk.NetworkAppearance)
		}
		parameters = append(parameters, group.ServiceIndicators, group.OriginatingPointCodeList)
	}
	parameters = append(parameters, rk.Others...)
	return newNestedParam(RoutingKey, parameters...)
}

// RoutingKey returns RoutingKeyPayload.
func (p *Param) RoutingKey() (*RoutingKeyPayload, error) {
	if p.Tag != RoutingKey {
		return nil, ErrInvalidType
	}

	r, err := ParseRoutingKeyPayload(p.Data)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// ParseRoutingKeyPayload decodes given byte sequence as a RoutingKeyPayload.
func ParseRoutingKeyPayload(b []byte) (*RoutingKeyPayload, error) {
	return parseRoutingKeyPayloadAtDepth(b, 0)
}

func parseRoutingKeyPayloadAtDepth(b []byte, depth int) (*RoutingKeyPayload, error) {
	r := &RoutingKeyPayload{}
	if err := r.unmarshalBinaryAtDepth(b, depth); err != nil {
		return nil, err
	}
	return r, nil
}

// UnmarshalBinary sets the values retrieved from byte sequence in a Param.
func (r *RoutingKeyPayload) UnmarshalBinary(b []byte) error {
	return r.unmarshalBinaryAtDepth(bytes.Clone(b), 0)
}

func (r *RoutingKeyPayload) unmarshalBinaryAtDepth(b []byte, depth int) error {
	err := r.decodeAtDepth(b, depth)
	// Only the outer key may carry correlation. A fault from a forbidden
	// nested key must never supply the enclosing key's identifier.
	if depth == 0 && err != nil && errors.Is(err, ErrInvalidValue) {
		if fault := correlatedRoutingKeyFault(b, err); fault != nil {
			return fault
		}
	}
	return err
}

// correlatedRoutingKeyFault never guesses at correlation or boundaries. RFC
// 4666 Sections 3.6.1 and 4.4.1 distinguish invalid key values from input that
// cannot be answered with a Local-RK-Identifier. Check the entire container,
// including fields after the first semantic fault, before recovering a result.
func correlatedRoutingKeyFault(b []byte, cause error) *rkm.SemanticFault {
	fault := &rkm.SemanticFault{Status: InvalidRoutingKey, Cause: cause}
	identifiers, appearances := 0, 0
	for len(b) > 0 {
		if len(b) < 4 {
			return nil
		}
		tag, length := binary.BigEndian.Uint16(b), int(binary.BigEndian.Uint16(b[2:]))
		if length < 4 || length > len(b) {
			return nil
		}
		data := b[4:length]
		if validateValueLength(tag, len(data)) != nil {
			return nil
		}
		switch tag {
		case RoutingContext:
			if len(data) != 4 {
				return nil
			}
		case LocalRoutingKeyIdentifier:
			identifiers++
			fault.LocalIdentifier = binary.BigEndian.Uint32(data)
		case DestinationPointCode:
			if data[0] != 0 {
				fault.Status = InvalidDPC
			}
		case TrafficModeType:
			mode := binary.BigEndian.Uint32(data)
			if mode < TrafficModeOverride || mode > TrafficModeBroadcast {
				fault.Status = UnsupportedTrafficHandlingMode
			}
		case NetworkAppearance:
			appearances++
			if appearances > 1 {
				fault.Status = InvalidNetworkAppearance
			}
		case RoutingKey, RegistrationResult, DeregistrationResult:
			// A nested container is not a Routing Key field; do not bypass the
			// generic decoder's recursion limit or try to recover its identifiers.
			return nil
		}
		if length == len(b) {
			break
		}
		padded := (length + 3) &^ 3
		if padded > len(b) {
			return nil
		}
		b = b[padded:]
	}
	if identifiers != 1 {
		return nil
	}
	return fault
}

func (r *RoutingKeyPayload) decodeAtDepth(b []byte, depth int) error {
	*r = RoutingKeyPayload{}
	ps, err := parseMultiParamsAtDepth(b, depth+1)
	if err != nil {
		return err
	}

	decoded := RoutingKeyPayload{}
	for _, p := range ps {
		switch p.Tag {
		case LocalRoutingKeyIdentifier:
			if decoded.LocalRoutingKeyIdentifier != nil {
				return duplicateNestedParameter("Routing Key", "Local RK Identifier")
			}
			decoded.LocalRoutingKeyIdentifier = p
		case RoutingContext:
			if decoded.RoutingContext != nil {
				return duplicateNestedParameter("Routing Key", "Routing Context")
			}
			decoded.RoutingContext = p
		case TrafficModeType:
			if decoded.TrafficModeType != nil {
				return duplicateNestedParameter("Routing Key", "Traffic Mode Type")
			}
			decoded.TrafficModeType = p
		case DestinationPointCode:
			decoded.Groups = append(decoded.Groups, RoutingKeyGroup{DestinationPointCode: p})
		case NetworkAppearance:
			if decoded.NetworkAppearance != nil {
				return duplicateNestedParameter("Routing Key", "Network Appearance")
			}
			decoded.NetworkAppearance = p
		case ServiceIndicators:
			if len(decoded.Groups) == 0 {
				return ungroupedRoutingKeyParameter("Service Indicators")
			}
			group := &decoded.Groups[len(decoded.Groups)-1]
			if group.ServiceIndicators != nil {
				return duplicateNestedParameter("Routing Key group", "Service Indicators")
			}
			if bytesContain(p.Data, 0) {
				return invalidNestedParameter("Routing Key", "Service Indicators contains MTP management SI 0")
			}
			group.ServiceIndicators = p
		case OriginatingPointCodeList:
			if len(decoded.Groups) == 0 {
				return ungroupedRoutingKeyParameter("Originating Point Code List")
			}
			group := &decoded.Groups[len(decoded.Groups)-1]
			if group.OriginatingPointCodeList != nil {
				return duplicateNestedParameter("Routing Key group", "Originating Point Code List")
			}
			group.OriginatingPointCodeList = p
		default:
			if IsKnownM3UAParameterTag(p.Tag) {
				return invalidNestedParameter("Routing Key", fmt.Sprintf("unexpected parameter tag %#04x", p.Tag))
			}
			decoded.Others = append(decoded.Others, p)
		}
	}

	// The Routing Key format in RFC 4666 Section 3.6.1 marks every
	// sub-parameter "(optional)" except these two, so the pair on its own is
	// the smallest legal Routing Key. Counting the sub-parameters instead
	// rejected exactly that form, which is what an ASP registering a whole
	// point code without narrowing by service or originator sends.
	if decoded.LocalRoutingKeyIdentifier == nil {
		return invalidNestedParameter("Routing Key", "missing Local RK Identifier")
	}
	if len(decoded.Groups) == 0 {
		return invalidNestedParameter("Routing Key", "missing Destination Point Code")
	}
	if decoded.RoutingContext != nil && len(decoded.RoutingContext.Data) != 4 {
		return invalidNestedLength("Routing Key Routing Context", len(decoded.RoutingContext.Data), 4)
	}
	*r = decoded
	return nil
}

func bytesContain(value []byte, target byte) bool {
	for _, octet := range value {
		if octet == target {
			return true
		}
	}
	return false
}

func ungroupedRoutingKeyParameter(name string) error {
	return invalidNestedParameter("Routing Key", name+" precedes its Destination Point Code")
}
