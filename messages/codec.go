package messages

import (
	"bytes"
	"fmt"

	"github.com/gomaja/go-m3ua/messages/params"
)

func requireParameter(param *params.Param, tag uint16, name string) error {
	if param == nil {
		return fmt.Errorf("%w: %s", ErrMissingParameter, name)
	}
	return checkParameterTag(param, tag)
}

func checkParameterTag(param *params.Param, tag uint16) error {
	if param != nil && param.Tag != tag {
		return fmt.Errorf("%w: %w: tag %#04x, want %#04x", ErrInvalidParameter, params.ErrInvalidType, param.Tag, tag)
	}
	return nil
}

type parameterField struct {
	value        *params.Param
	tag          uint16
	requiredName string
}

// RFC 4666 §3.2 makes fields singletons unless explicitly repeated. A known tag in Others
// would bypass its typed field or produce a duplicate on the wire.
func validateParameterFields(others []*params.Param, fields ...parameterField) error {
	for _, field := range fields {
		var err error
		if field.requiredName != "" {
			err = requireParameter(field.value, field.tag, field.requiredName)
		} else {
			err = checkParameterTag(field.value, field.tag)
		}
		if err != nil {
			return err
		}
		for _, other := range others {
			if other != nil && other.Tag == field.tag {
				return fmt.Errorf("%w: tag %#04x in Others", ErrInvalidParameter, field.tag)
			}
		}
	}
	return nil
}

// RFC 4666 §§3.5 and 3.7. Validate the same fields we write, including
// absent optional fields whose tags must not be hidden in Others.
func marshalASPParameters(b []byte, header *Header, length int, others []*params.Param, fields ...parameterField) error {
	if header == nil || len(b) < length {
		return ErrTooShortToMarshalBinary
	}
	if err := validateParameterFields(others, fields...); err != nil {
		return err
	}
	payload := make([]byte, length-8)
	offset := 0
	for _, field := range fields {
		if p := field.value; p != nil {
			if err := p.MarshalTo(payload[offset:]); err != nil {
				return err
			}
			offset += p.MarshalLen()
		}
	}
	if err := marshalOtherParams(payload, offset, others); err != nil {
		return err
	}
	header.Payload = payload
	return header.MarshalTo(b)
}

func validateDestinationParameters(na, rc, apc, info *params.Param, others []*params.Param) error {
	return validateParameterFields(others,
		parameterField{apc, params.AffectedPointCode, "Affected Point Code"},
		parameterField{na, params.NetworkAppearance, ""},
		parameterField{rc, params.RoutingContext, ""},
		parameterField{info, params.InfoString, ""})
}

func parseTypedHeader(b []byte, expectedClass, expectedType uint8) (*Header, error) {
	header, err := parseBorrowedTypedHeader(b, expectedClass, expectedType)
	if err != nil {
		return nil, err
	}
	// The message owns one payload. Its TLVs can safely share that copy.
	header.Payload = bytes.Clone(header.Payload)
	return header, nil
}

func parseBorrowedTypedHeader(b []byte, expectedClass, expectedType uint8) (*Header, error) {
	header, err := ParseHeader(b)
	if err != nil {
		return nil, err
	}
	if header.Class != expectedClass || header.Type != expectedType {
		return nil, fmt.Errorf(
			"%w: got class %d type %d, want class %d type %d",
			ErrUnexpectedMessageType,
			header.Class,
			header.Type,
			expectedClass,
			expectedType,
		)
	}
	return header, nil
}

func marshalOtherParams(payload []byte, offset int, others []*params.Param) error {
	othersLength := paramsMarshalLen(others)
	if offset < 0 || offset > len(payload) || othersLength > len(payload)-offset {
		return ErrTooShortToMarshalBinary
	}
	if offset+othersLength != len(payload) {
		return fmt.Errorf(
			"%w: parameters occupy %d of %d payload octets",
			ErrInvalidMessageLength,
			offset+othersLength,
			len(payload),
		)
	}

	for _, param := range others {
		if param == nil {
			continue
		}
		if err := param.MarshalTo(payload[offset:]); err != nil {
			return err
		}
		offset += param.MarshalLen()
	}
	return nil
}

func setParamLengths(parameters []*params.Param) {
	for _, param := range parameters {
		if param != nil {
			param.SetLength()
		}
	}
}

func paramsMarshalLen(parameters []*params.Param) int {
	length := 0
	for _, param := range parameters {
		if param != nil {
			length += param.MarshalLen()
		}
	}
	return length
}
