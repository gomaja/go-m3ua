// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package m3ua

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
	"github.com/gomaja/go-pointcode"
	"github.com/gomaja/go-sctp"
)

// DataRequest is one outbound DATA message.
// SI 0 is refused with ErrMTPManagementData (RFC 4666 §1.4.3.2).
//
// Everything the message carries is in the request, because RFC 4666 Section
// 3.3.1 makes all of it per-message: the Protocol Data holds "the MTP3 routing
// label" and the user part payload, and the Routing Context "contains the
// Routing Context value associated with the DATA message". Nothing is completed
// from association-wide state, so concurrent senders on one association cannot
// take each other's scope or routing label.
type DataRequest struct {
	// AS is the exact Application Server scope this message belongs to: the
	// Network Appearance and Routing Context, each with its own presence flag
	// because zero is a legitimate value for either. It must name a scope this
	// association is configured and authorized to carry.
	AS ASKey

	// ProtocolData is the complete MTP3 routing label and user octets. The
	// Data slice is read during the call and never retained. NetworkIndicator
	// must be Valid; RFC 4666 §3.3.1 requires unused NI bits to be zero.
	ProtocolData params.ProtocolDataPayload

	// Stream selects the SCTP stream. Zero asks for the stream this message's
	// own Signalling Link Selection maps to, which is what keeps one SLS in
	// sequence; an explicit value is validated against the negotiated stream
	// count. RFC 4666 Section 1.4.7 rule 1 forbids stream 0 for DATA either way.
	Stream uint16

	// CorrelationID carries the Section 3.3.1 Correlation Id parameter for this
	// one message. CorrelationIDSet distinguishes an explicit zero from an
	// omitted parameter.
	CorrelationID    uint32
	CorrelationIDSet bool
}

const (
	// m3uaVersionRelease1 is the Version field of RFC 4666 Section 3.1.1:
	// "1 Release 1.0".
	m3uaVersionRelease1 = 1
	// commonHeaderOctets is the Section 3.1 common header.
	commonHeaderOctets = 8
	// parameterHeaderOctets is the Tag and Length of Section 3.2.
	parameterHeaderOctets = 4
	// uint32ParameterOctets is a whole 32-bit parameter, header included.
	uint32ParameterOctets = parameterHeaderOctets + 4
	// routingLabelOctets is the fixed part of Protocol Data: OPC, DPC, SI, NI,
	// MP and SLS (Section 3.3.1).
	routingLabelOctets = 12
	// maxProtocolDataOctets is the largest user payload one DATA can carry. The
	// Section 3.2 Length field is 16 bits and covers the whole parameter.
	maxProtocolDataOctets = int(^uint16(0)) - parameterHeaderOctets - routingLabelOctets
)

// WriteData sends one DATA message and reports the SS7 user octets it carried.
// MTP3 management (SI 0) returns ErrMTPManagementData wrapped in a
// *DataWriteError with DataNotSent, before submission (RFC 4666 §1.4.3.2).
//
// Success means the local transport accepted the message, not that the peer
// received it: RFC 4666 defines no acknowledgement for DATA. Every failure is a
// *DataWriteError whose Outcome says whether the message can safely be sent
// again; the cause remains matchable with errors.Is and errors.As.
//
// The checks are, in order: the association state, which Section 4.3.1 defines
// as ASP-ACTIVE — "the remote M3UA peer at the ASP/IPSP is available and
// application traffic is active (for a particular Routing Context or set of
// Routing Contexts)" — then the structure of the message, the stream
// constraints of Section 1.4.7, and the Application Server binding with its
// activation. Destination availability is deliberately not among them: an
// application that owns outbound selection has already made that decision, and
// SSNM state is published to it separately. Configured methods additionally
// validate MP, and ASP/IPSP national-priority local-user offers below effective
// congestion return DataNotSent with ErrNoMTPRoute. SGP transit is not subject
// to that discard rule (Q.704 (07/96) §11.2.4): it preserves MP0..3 from
// its NIF and reports method mismatches without refusing them (RFC 4666 §3.3.1).
func (c *Association) WriteData(request DataRequest) (int, error) {
	return c.WriteDataContext(context.Background(), request)
}

// WriteDataContext sends one DATA message with cancellation for this call.
// Like WriteData, it refuses SI 0 with ErrMTPManagementData and DataNotSent
// (RFC 4666 §1.4.3.2).
// It observes ctx before admission, while waiting for Application Server and
// association delivery barriers, while waiting behind any sender on the socket,
// and while waiting for send-buffer space under an association write deadline.
// Without a write deadline, a full buffer still returns EAGAIN immediately.
// It preserves application socket deadlines and does not cancel other sends.
//
// A context interruption before the transport accepts any of the message
// returns zero and a *DataWriteError with Outcome DataNotSent and a cause
// matching ctx.Err() through errors.Is. The transport queues a complete
// message or nothing (RFC 6458 §3.1.4; Errata 6111 clarifies explicit EOR,
// which Linux does not implement), so a SendMsgContext error with zero
// accepted bytes is DataNotSent. An unexpected positive short count is
// DataSendIndeterminate and must not be retried as if nothing was queued.
// The call retains no pending submission after returning. Completed acceptance
// returns success even if ctx is cancelled concurrently; success says nothing
// about delivery to the peer (RFC 4666 §3.3.1).
//
// ctx must be non-nil. A context with no Done channel uses WriteData's ordinary
// submission path and conservative outcome classification. WriteData uses
// context.Background().
func (c *Association) WriteDataContext(ctx context.Context, request DataRequest) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, newDataNotSent(request.AS, 0, err)
	}
	if !c.outboundDataActive() {
		return 0, newDataNotSent(request.AS, 0, ErrNotEstablished)
	}
	// RFC 4666 §1.4.3.2: MTP3 management terminates at the SG, never in DATA.
	if request.ProtocolData.ServiceIndicator == 0 {
		return 0, newDataNotSent(request.AS, 0, ErrMTPManagementData)
	}
	if err := validateNetworkIndicator(request.ProtocolData.NetworkIndicator); err != nil {
		return 0, newDataNotSent(request.AS, 0, err)
	}
	if len(request.ProtocolData.Data) > maxProtocolDataOctets {
		return 0, newDataNotSent(request.AS, 0, ErrProtocolDataTooLarge)
	}

	stream := request.Stream
	if stream == 0 {
		// Section 1.4.7: "MTP3-User traffic may be assigned to individual
		// streams based on, for example, the SLS value in the MTP3 Routing
		// Label, subject of course to the maximum number of streams supported
		// by the underlying SCTP association."
		stream = c.streamFor(request.ProtocolData.SignallingLinkSelection)
	}
	if err := c.checkDataStream(stream); err != nil {
		return 0, newDataNotSent(request.AS, request.Stream, err)
	}

	// Encoded before admission so the barrier the send holds at an SGP is held
	// only across the transport write, not across marshalling.
	frame := c.encodeDataFrame(&request)

	if err := c.withSGPCongestionAdmission(ctx, request.AS, &request.ProtocolData, stream, func(decision *sgpCongestionDecision) error {
		return c.submitDataContext(ctx, frame, request.AS, stream, dataAdmission{payload: &request.ProtocolData, decision: decision})
	}); err != nil {
		return 0, err
	}
	return len(request.ProtocolData.Data), nil
}

// dataAdmission carries the validated routing label to final admission.
// Raw messages may omit a scope that was resolved from configuration. Keep
// their wire parameters for diagnostics without re-parsing the frame.
type dataAdmission struct {
	payload  *params.ProtocolDataPayload
	raw      *messages.Data
	decision *sgpCongestionDecision
}

// submitDataContext owns the socket gate across submission, so DATA cannot
// overtake a control frame between its NoWait attempt and blocking retry.
func (c *Association) submitDataContext(ctx context.Context, frame []byte, key ASKey, stream uint16, admission dataAdmission) error {
	if err := c.sendMu.LockContext(ctx); err != nil {
		return newDataNotSent(key, stream, err)
	}
	defer c.sendMu.Unlock()
	if err := c.checkSGPCongestionDecision(key, stream, admission.decision); err != nil {
		return err
	}
	mismatch, err := c.validateDataAdmission(key, admission)
	if err != nil {
		return newDataNotSent(key, stream, err)
	}
	if mismatch != nil {
		c.recordDataProfileMismatch(*mismatch)
	}
	if err := c.checkCachedDataCongestionAdmission(); err != nil {
		return newDataNotSent(key, stream, err)
	}
	// Copied by value: the template is shared by every send on this
	// association, and only the stream varies per message.
	info := *c.sctpInfo
	info.Stream = stream
	if ctx.Done() == nil {
		// Keep ordinary writes on their existing submission path and outcome
		// classification; only cancellable calls need SendMsgContext.
		written, err := c.writeSCTPData(frame, &info)
		if result := dataSubmissionResult(key, stream, len(frame), written, err); result != nil {
			return result
		}
		return nil
	}

	if c.dataWriter != nil {
		// The test seam can model partial acceptance; retain its conservative
		// outcome classification independently of the transport's guarantee.
		written, err := c.dataWriter(frame, &info)
		result := dataSubmissionResult(key, stream, len(frame), written, err)
		if result != nil && ctx.Err() != nil {
			result.Err = errors.Join(result.Err, ctx.Err())
		}
		if result != nil {
			return result
		}
		return nil
	}
	written, err := c.controlSender().SendMsgContext(ctx, frame, sctp.SendOptions{
		Info: &info, NoWait: c.applicationWriteDeadline.Load() == nil,
	})
	if errors.Is(err, net.ErrClosed) {
		select {
		case <-c.done:
			err = errors.Join(err, ErrAssociationClosed, ctx.Err())
		default:
		}
	}
	if written > 0 || err == nil {
		// go-sctp preserves an unexpected short send's count and reports
		// io.ErrShortWrite. Never turn that partial acceptance into a safe
		// retry, or accept a short success as one complete M3UA DATA message
		// (RFC 4666 Section 3.3.1).
		if result := dataSubmissionResult(key, stream, len(frame), written, err); result != nil {
			return result
		}
		return nil
	}
	// RFC 6458 §3.1.4 and Errata 6111: without explicit EOR, sendmsg is
	// atomic, so a zero-byte SendMsgContext error queues none of this DATA.
	return newDataNotSent(key, stream, err)
}

func dataSubmissionResult(key ASKey, stream uint16, size, written int, err error) *DataWriteError {
	if err != nil {
		if written > 0 {
			return newDataSendIndeterminate(key, stream, err)
		}
		return newDataSubmissionError(key, stream, err)
	}
	if written != size {
		// RFC 4666 §3.3.1 defines one DATA message; a partially accepted
		// SCTP user message cannot be completed by sending the remainder.
		return newDataSendIndeterminate(key, stream, ErrPartialDataWrite)
	}
	return nil
}

// outboundDataActive reports whether DATA may leave this association at all.
//
// RFC 4666 Section 4.3.1 defines ASP-ACTIVE as the state in which "application
// traffic is active (for a particular Routing Context or set of Routing
// Contexts)", and Section 3.8.1 gives the receiving end of the same rule:
// "silent discard is used by an ASP if it received a DATA message from an SGP
// while it was in the ASP-INACTIVE state". In the Section 5.6.2 Double Exchange
// model the state that governs sending is the peer-directed one, which is what
// Association.State holds.
func (c *Association) outboundDataActive() bool {
	return c.State() == StateASPActive
}

// encodeDataFrame serializes one DATA message directly into a single buffer.
//
// It is the wire form of messages.NewData(...).MarshalBinary() for the same
// parameters — codec_test pins that equivalence — built without constructing
// the intermediate parameters. Building them would copy the payload a second
// time for every message on the busiest path in the library.
func (c *Association) encodeDataFrame(request *DataRequest) []byte {
	protocolDataValue := routingLabelOctets + len(request.ProtocolData.Data)
	// RFC 4666 Section 3.2: "If the length of the parameter is not a multiple
	// of 4 octets, the sender pads the Parameter at the end (i.e., after the
	// Parameter Value field) with all zero octets. The length of the padding is
	// NOT included in the parameter length field."
	protocolDataPadding := (4 - protocolDataValue%4) % 4

	length := commonHeaderOctets + parameterHeaderOctets + protocolDataValue + protocolDataPadding
	if request.AS.NetworkAppearanceSet {
		length += uint32ParameterOctets
	}
	if request.AS.RoutingContextSet {
		length += uint32ParameterOctets
	}
	if request.CorrelationIDSet {
		length += uint32ParameterOctets
	}

	frame := make([]byte, length)
	frame[0] = m3uaVersionRelease1
	frame[1] = 0
	frame[2] = messages.MsgClassTransfer
	frame[3] = messages.MsgTypePayloadData
	binary.BigEndian.PutUint32(frame[4:8], uint32(length))

	offset := commonHeaderOctets
	// Section 3.3.1 orders the parameters, and requires the Network Appearance
	// to be first when it is present.
	if request.AS.NetworkAppearanceSet {
		offset += putUint32Parameter(frame[offset:], params.NetworkAppearance, request.AS.NetworkAppearance)
	}
	if request.AS.RoutingContextSet {
		offset += putUint32Parameter(frame[offset:], params.RoutingContext, request.AS.RoutingContext)
	}

	binary.BigEndian.PutUint16(frame[offset:offset+2], params.ProtocolData)
	binary.BigEndian.PutUint16(frame[offset+2:offset+4], uint16(parameterHeaderOctets+protocolDataValue))
	offset += parameterHeaderOctets
	binary.BigEndian.PutUint32(frame[offset:offset+4], request.ProtocolData.OriginatingPointCode)
	binary.BigEndian.PutUint32(frame[offset+4:offset+8], request.ProtocolData.DestinationPointCode)
	frame[offset+8] = request.ProtocolData.ServiceIndicator
	frame[offset+9] = uint8(request.ProtocolData.NetworkIndicator)
	frame[offset+10] = request.ProtocolData.MessagePriority
	frame[offset+11] = request.ProtocolData.SignallingLinkSelection
	offset += routingLabelOctets
	offset += copy(frame[offset:], request.ProtocolData.Data)
	// The padding octets are already zero: the buffer was allocated, not reused.
	offset += protocolDataPadding

	if request.CorrelationIDSet {
		putUint32Parameter(frame[offset:], params.CorrelationID, request.CorrelationID)
	}
	return frame
}

// putUint32Parameter writes one 32-bit parameter and reports its length.
func putUint32Parameter(b []byte, tag uint16, value uint32) int {
	binary.BigEndian.PutUint16(b[0:2], tag)
	binary.BigEndian.PutUint16(b[2:4], uint32ParameterOctets)
	binary.BigEndian.PutUint32(b[4:8], value)
	return uint32ParameterOctets
}

// writeRawData is WriteSignal's path for a caller-built DATA message. It runs
// the same admission and the same outcome classification as WriteData, and
// keeps WriteSignal's own return convention: the encoded message length.
//
// enforceTrafficScope is false for managed SGP and IPSP distribution, including
// recovery drains: the distributor has resolved the AS and owns its delivery barrier;
// re-entering the barrier there would deadlock against itself.
func (c *Association) writeRawData(
	message messages.M3UA,
	frame []byte,
	encoded int,
	enforceTrafficScope bool,
	resolvedDataScope *ASKey,
	decisions ...*sgpCongestionDecision,
) (int, error) {
	if enforceTrafficScope && !c.outboundDataActive() {
		return 0, newDataNotSent(ASKey{}, 0, ErrNotEstablished)
	}

	data, err := decodeOutboundData(frame)
	if err != nil {
		return 0, newDataNotSent(ASKey{}, 0, err)
	}

	// The same order as WriteData: the stream constraints of Section 1.4.7
	// before the Application Server binding.
	stream, payload, err := c.outboundDataStream(data)
	if err != nil {
		return 0, newDataNotSent(ASKey{}, 0, err)
	}

	// The scope is resolved and admitted only where the caller owns the
	// selection. The distribution engine has already chosen the Application
	// Server and holds its delivery barrier, so re-resolving the scope here
	// would judge its message against this association's own configuration and
	// re-entering the barrier would deadlock against itself.
	var scope ASKey
	if enforceTrafficScope {
		scope, err = c.outboundDataScopeForMessage(data)
		if err != nil {
			return 0, newDataNotSent(scope, stream, err)
		}
	}
	if !enforceTrafficScope {
		if resolvedDataScope == nil {
			return 0, newDataNotSent(scope, stream, ErrUnknownApplicationServerScope)
		}
		scope = normalizeOutboundASKey(*resolvedDataScope)
	}
	written := encoded
	submit := func(decision *sgpCongestionDecision) error {
		admission := dataAdmission{payload: payload, raw: data, decision: decision}
		// The decoded-message seam preserves the same final decision fence.
		if c.signalWriter != nil {
			// Preserve per-AS recorder concurrency when the gate is disabled.
			// A configured gate uses the production serialization boundary
			// before reading its cached sample.
			if c.cfg.CongestionAdmission != nil {
				c.sendMu.Lock()
				defer c.sendMu.Unlock()
			}
			mismatch, validationErr := c.validateDataAdmission(scope, admission)
			if validationErr != nil {
				return newDataNotSent(scope, stream, validationErr)
			}
			if err := c.checkSGPCongestionDecision(scope, stream, decision); err != nil {
				return err
			}
			if mismatch != nil {
				c.recordDataProfileMismatch(*mismatch)
			}
			if err := c.checkCachedDataCongestionAdmission(); err != nil {
				return newDataNotSent(scope, stream, err)
			}
			var writeErr error
			written, writeErr = c.signalWriter(message)
			if result := dataSubmissionResult(scope, stream, len(frame), written, writeErr); result != nil {
				return result
			}
			return nil
		}
		return c.submitDataContext(context.Background(), frame, scope, stream, admission)
	}
	if enforceTrafficScope {
		err = c.withSGPCongestionAdmission(context.Background(), scope, payload, stream, submit)
	} else {
		var decision *sgpCongestionDecision
		if len(decisions) != 0 {
			decision = decisions[0]
		}
		err = submit(decision)
	}
	if err != nil {
		return 0, err
	}
	return written, nil
}

// decodeOutboundData decodes a caller-built DATA so its scope and stream can be
// read from the message rather than from association-wide state.
func decodeOutboundData(frame []byte) (*messages.Data, error) {
	decoded, err := messages.Parse(frame)
	if err != nil {
		if errors.Is(err, messages.ErrMissingParameter) {
			return nil, ErrMissingProtocolData
		}
		return nil, err
	}
	data, ok := decoded.(*messages.Data)
	if !ok {
		return nil, ErrMissingProtocolData
	}
	if data.ProtocolData == nil {
		return nil, ErrMissingProtocolData
	}
	return data, nil
}

// outboundDataStream resolves the caller-built DATA stream and returns its
// validated routing label for congestion checks at submission.
func (c *Association) outboundDataStream(data *messages.Data) (uint16, *params.ProtocolDataPayload, error) {
	payload, err := data.ProtocolData.ProtocolData()
	if err != nil {
		return 0, nil, err
	}
	// Built-in and custom codecs preserve received octets for inspection.
	// Keep SI-0 send admission uniform across roles: RFC 4666 §1.4.3.2
	// forbids SG/ASP encapsulation, and IPSP needs no SS7 interworking (§1.4.3.4).
	if payload.ServiceIndicator == 0 {
		return 0, nil, ErrMTPManagementData
	}
	if err := validateNetworkIndicator(payload.NetworkIndicator); err != nil {
		return 0, nil, err
	}
	stream := c.streamFor(payload.SignallingLinkSelection)
	if err := c.checkDataStream(stream); err != nil {
		return 0, nil, err
	}
	return stream, payload, nil
}

// outboundDataScopeForMessage resolves the Application Server a caller-built
// DATA belongs to.
//
// Unlike DataRequest, whose ASKey is the scope, a raw message carries only what
// RFC 4666 Section 3.3.1 puts on the wire. An omitted Routing Context is
// resolved to the single coordinated one, which is what the same section
// permits — "Where multiple Routing Keys and Routing Contexts are used across a
// common association, the Routing Context MUST be sent to identify the traffic
// flow" — and an omitted Network Appearance, which is Optional there, resolves
// to the appearance of the Application Server the context names. The admission
// that follows is then identical.
func (c *Association) outboundDataScopeForMessage(data *messages.Data) (ASKey, error) {
	var key ASKey
	if data.RoutingContext != nil {
		contexts := data.RoutingContext.RoutingContexts()
		if len(contexts) != 1 {
			return key, NewInvalidRoutingContextError(contexts...)
		}
		key.RoutingContext, key.RoutingContextSet = contexts[0], true
	} else {
		switch configured := c.configuredRoutingContexts(); len(configured) {
		case 0:
			// No Routing Key coordinated: the contextless Application Server.
		case 1:
			key.RoutingContext, key.RoutingContextSet = configured[0], true
		default:
			return key, ErrMissingRoutingContext
		}
	}

	if data.NetworkAppearance == nil {
		if dynamic, ok := c.dynamicASKey(key.RoutingContext, false); ok && key.RoutingContextSet {
			key.NetworkAppearance, key.NetworkAppearanceSet = dynamic.NetworkAppearance, dynamic.NetworkAppearanceSet
			return key, nil
		}
		configured := c.contextlessASKey(false)
		if key.RoutingContextSet {
			configured = c.staticASKeyForRoutingContext(key.RoutingContext, false)
		}
		key.NetworkAppearance, key.NetworkAppearanceSet = configured.NetworkAppearance, configured.NetworkAppearanceSet
		return key, nil
	}
	if data.NetworkAppearance.Tag != params.NetworkAppearance || len(data.NetworkAppearance.Data) != 4 {
		return key, ErrInvalidNetworkAppearance
	}
	key.NetworkAppearance, key.NetworkAppearanceSet = data.NetworkAppearance.NetworkAppearance(), true
	return key, nil
}

// validateNetworkIndicator enforces RFC 4666 §3.3.1: unused NI bits are zero
// on transmission. Q.704 (07/96) §14.2.2 defines the four two-bit NI codes.
// The codec remains a plain encoder so received octets can be inspected intact.
func validateNetworkIndicator(ni pointcode.NetworkIndicator) error {
	if !ni.Valid() {
		return fmt.Errorf("%w: Network Indicator %d has unused bits set (RFC 4666 §3.3.1)", ErrInvalidParameterValue, ni)
	}
	return nil
}
