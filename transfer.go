// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package m3ua

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

// receivedDataMessage coallocates the public message and its decoded payload.
// Retaining either pointer retains this one holder, but no other message and no
// library-owned shared buffer.
type receivedDataMessage struct {
	message      DataMessage
	protocolData params.ProtocolDataPayload
}

// raw is the message as received, carried so an error reported against it can
// quote the octets without marshalling the decoded message; see sendErrForMessage.
func (c *Association) handleData(ctx context.Context, data *messages.Data, raw []byte) {
	if !c.inboundDataActive() {
		c.sendErrForMessage(data, raw, NewUnexpectedMessageError(data))
		return
	}

	// RFC 4666 Section 1.4.7 rule 1: "The DATA message MUST NOT be sent on
	// stream 0." The rule binds both ends, and the ASPSM handlers already enforce the
	// mirror of it from the same recorded arrival stream; leaving this
	// direction unchecked meant a peer that broke the rule was rewarded with
	// delivery.
	if c.receivedStreamID() == 0 {
		c.sendErrForMessage(data, raw, NewInvalidSCTPStreamIDError(0))
		return
	}

	if err := c.validateDataNetworkAppearance(data.NetworkAppearance, data.RoutingContext); err != nil {
		c.sendErrForMessage(data, raw, err)
		return
	}

	if err := c.validateDataRoutingContext(data.RoutingContext); err != nil {
		c.sendErrForMessage(data, raw, err)
		return
	}

	// RFC 4666 Section 4.3.1 maintains ASP state per Application Server. The
	// association-wide State remains ASP-ACTIVE while any Routing Context is
	// active, so it cannot by itself authorize this DATA's flow. An SGP may
	// report DATA from an ASP-INACTIVE flow as Unexpected Message; an ASP is the
	// explicit silent-discard example in Section 3.8.1.
	if rtCtx, ok := c.receivedDataRoutingContext(data.RoutingContext); ok {
		switch c.role {
		case RoleSGP:
			if !c.activeForRoutingContext(rtCtx) {
				c.sendErrForMessage(data, raw, NewUnexpectedMessageError(data))
				return
			}
		case RoleASP:
			if !c.routingContextAcked(rtCtx) || c.routingContextOverridden(rtCtx) {
				return
			}
		case RoleIPSP:
			active := c.activeForRoutingContext(rtCtx)
			if c.isIPSPDoubleExchange() {
				active = c.routingContextAcked(rtCtx)
			}
			if !active || c.routingContextOverridden(rtCtx) {
				c.sendErrForMessage(data, raw, NewUnexpectedMessageError(data))
				return
			}
		}
	}

	// RFC 4666 Section 3.3.1 lists Protocol Data as Mandatory in DATA, so only
	// a broken or hostile peer omits it. handleData runs on its own goroutine
	// and the package installs no recover(), so dereferencing the absent
	// parameter would terminate the process and every association it serves.
	if data.ProtocolData == nil {
		c.sendErrForMessage(data, raw, ErrMissingProtocolData)
		return
	}

	message := &receivedDataMessage{}
	if data.ProtocolData.Tag != params.ProtocolData {
		c.sendErrForMessage(data, raw, ErrFailedToPeelOff)
		return
	}
	// The receive frame already belongs to this delivery. Borrow its user
	// octets on ordinary DATA frames to avoid a second payload-sized copy, but
	// compact oversized frames (for example, a small payload paired with large
	// accepted extensions) so queued deliveries cannot pin excess frame memory.
	payload, err := params.ParseProtocolDataPayload(data.ProtocolData.Data)
	if err != nil {
		c.sendErrForMessage(data, raw, ErrFailedToPeelOff)
		return
	}
	const maxBorrowedFrameSlack = 256
	// TLV values are capacity-limited to isolate adjacent parameters.
	// Check the original receive buffer for slack hidden by that limit.
	if len(payload.Data) == 0 {
		payload.Data = []byte{}
	} else if cap(payload.Data)-len(payload.Data) > maxBorrowedFrameSlack || cap(raw)-len(payload.Data) > maxBorrowedFrameSlack {
		payload.Data = bytes.Clone(payload.Data)
	}
	message.protocolData = *payload

	// RFC 4666 §§1.4.3.2 and 3.3.1 exclude MTP3 management from DATA.
	// For every role, discard it and report Invalid Parameter Value (§3.8.1),
	// including the received bytes in Diagnostic Information and an M-ERROR
	// indication (§4.2). SG/NIF management interworking uses SSNM instead.
	if message.protocolData.ServiceIndicator == 0 {
		fault := &mtpManagementDataError{raw: diagnosticInformation(raw)}
		appearance, appearanceSet := appearanceOf(data.NetworkAppearance)
		c.notifyManagement(&ManagementIndication{
			Kind:                 ManagementError,
			ASKeys:               []ASKey{c.receivedASKey(data)},
			NetworkAppearance:    appearance,
			NetworkAppearanceSet: appearanceSet,
			RoutingContexts:      routingContextsOf(data.RoutingContext),
			ErrorCode:            params.ErrInvalidParameterValue,
			Description:          errorCodeName(params.ErrInvalidParameterValue),
			Cause:                ErrMTPManagementData,
		})
		c.sendErrForMessage(data, raw, fault)
		return
	}

	// Everything the application needs to distribute this message and to answer
	// in the scope it arrived on travels with the payload: the exact wire scope,
	// the Application Server it resolves to, the arrival stream, the peer's
	// correlation, and the association and SCTP epoch that carried it.
	// validateDataRoutingContext has already established that a present DATA
	// Routing Context contains exactly one value.
	msg := &message.message
	*msg = DataMessage{
		Received:     c.recvReceived,
		ProtocolData: &message.protocolData,
		Scope:        receivedDataScope(data),
		AS:           c.receivedASKey(data),
		Stream:       c.receivedStreamID(),
		Association:  c.ID(),
		Epoch:        c.Epoch(),
	}
	c.observeDataProfile(msg)
	if data.CorrelationID != nil {
		msg.CorrelationID = data.CorrelationID.CorrelationID()
		msg.CorrelationIDSet = true
	}

	// Never block the dispatcher.
	//
	// handleData runs inline on the single dispatch goroutine, because that is
	// what keeps DATA in the order the peer sent it. The cost is that parking
	// here parks everything: with the queue full, no message of any class is
	// parsed, so the ASP Up Ack and ASP Down Ack that RFC 4666 Sections 4.3.4.1
	// and 4.3.4.2 make mandatory are never sent, the BEAT Ack that Section 3.5.5
	// requires is never sent, and the peer concludes a perfectly healthy node is
	// dead and tears the association down — losing the whole queue along with
	// everything else.
	//
	// dataChan holds the configured, bounded number of payloads. Once an
	// application has fallen that far behind, the excess is discarded and
	// reported instead. Section 3.4.4's SCON is the RFC's way of telling the
	// peer about ASP/IPSP local congestion (RFC 4666 Section 1.4.6).
	// Sections 3.3.1 and 3.4.4 identify the discarded DPC as the affected
	// destination; SGP queue exhaustion alone is not SS7 destination congestion.
	// Observe only an active episode, using the queue's actual occupancy.
	// Ordinary DATA takes no tracker lock, clock read or extra queue call.
	select {
	case c.dataChan <- msg:
		if c.dataOverflow.Load() {
			// Retain a real high-water observation before waiting for the tracker:
			// a concurrent dequeue may hide the refill from later occupancy samples.
			if len(c.dataChan) > cap(c.dataChan)/dataOverflowDrainDivisor {
				c.recordDataQueueRefill()
			}
			c.observeDataQueue()
		}
		return
	case <-c.done:
		return
	case <-ctx.Done():
		return
	default:
	}

	// Count every discarded payload, even when the bounded scope tracker is full.
	c.dataDiscarded.Add(1)
	if overflow := c.recordDataOverflow(msg); overflow != nil {
		c.sendErr(overflow)
	}
}

// validateDataRoutingContext applies DATA's narrower use of Routing Context.
// The general parameter can carry a list for ASPTM and SSNM messages, but RFC
// 4666 Section 3.3.1 defines exactly one 32-bit value for DATA. It is optional
// on a dedicated or uncoordinated association and mandatory when several
// Routing Keys share the association, because without it the traffic flow is
// unknowable.
func (c *Association) validateDataRoutingContext(peer *params.Param) error {
	if peer == nil {
		if count, _, _ := c.dataRoutingContextScope(0); count > 1 {
			return ErrMissingRoutingContext
		}
		return nil
	}
	if theirs, ok := singleDataRoutingContext(peer); ok {
		var carries bool
		if c.isIPSPDoubleExchange() {
			// Inbound double-exchange DATA names the local traffic scope
			// (RFC 4666 Section 5.6.2); the outbound helper names the peer.
			_, _, carries = c.dataRoutingContextScope(theirs)
		} else {
			carries = c.routingContextConfigured(theirs)
		}
		if !carries {
			// RFC 4666 Section 3.8.1 requires the offending value in ERR.
			return NewInvalidRoutingContextError(theirs)
		}
		return nil
	}

	// Keep list validation's exact malformed/multi-value error and offending
	// contexts, including a list mixing configured and unconfigured values.
	configured := c.configuredRoutingContexts()
	if c.isIPSPDoubleExchange() {
		configured = c.configuredLocalRoutingContexts()
	}
	if err := validateRoutingContextAgainst(peer, configured); err != nil {
		return err
	}
	if len(peer.Data) != 4 {
		return NewInvalidRoutingContextError(peer.RoutingContexts()...)
	}
	return nil
}

// RFC 4666 Section 3.3.1 gives DATA one 32-bit Routing Context. Checking both
// tag and cardinality before decoding keeps an explicit zero distinct from an
// omitted or malformed parameter, without building an owned management list.
func singleDataRoutingContext(peer *params.Param) (uint32, bool) {
	if peer == nil || peer.Tag != params.RoutingContext || len(peer.Data) != 4 {
		return 0, false
	}
	return binary.BigEndian.Uint32(peer.Data), true
}

// receivedDataRoutingContext returns the DATA's explicit flow, or the single
// configured flow an omitted parameter unambiguously implies. With no
// coordinated Routing Key there is no per-AS state to consult.
func (c *Association) receivedDataRoutingContext(peer *params.Param) (uint32, bool) {
	if peer != nil {
		return singleDataRoutingContext(peer)
	}
	if count, single, _ := c.dataRoutingContextScope(0); count == 1 {
		return single, true
	}
	return 0, false
}

func (c *Association) validateDataNetworkAppearance(peer, routingContext *params.Param) error {
	value, set, allNetworkAppearances, err := c.resolveDataNetworkAppearanceScope(routingContext)
	if err != nil {
		return err
	}
	return c.validateNetworkAppearanceValue(peer, value, set, allNetworkAppearances)
}

// DATA's single flow selects its Network Appearance (RFC 4666 Section 3.3.1).
// Preserve NA-first validation and the list resolver for malformed/multi-value
// DATA, including its mixed-appearance error before Routing Context validation.
// Read the scalar scope without constructing a temporary owned NA parameter.
func (c *Association) resolveDataNetworkAppearanceScope(routingContext *params.Param) (uint32, bool, bool, error) {
	local := c.isIPSPDoubleExchange()
	value, single := singleDataRoutingContext(routingContext)
	if routingContext == nil {
		count, inferred, _ := c.dataRoutingContextScope(0)
		if count == 0 {
			key := c.contextlessASKey(local)
			return key.NetworkAppearance, key.NetworkAppearanceSet, false, nil
		}
		value, single = inferred, count == 1
	}
	if !single {
		return c.resolveNetworkAppearanceValue(routingContext, local)
	}
	key := c.staticASKeyForRoutingContext(value, local)
	all := false
	if dynamic, ok := c.dynamicASKey(value, local); ok {
		key = dynamic
		all = !key.NetworkAppearanceSet
	}
	return key.NetworkAppearance, key.NetworkAppearanceSet, all, nil
}

func (c *Association) validateSSNMNetworkAppearance(peer, routingContext *params.Param) error {
	configured, allNetworkAppearances, err := c.resolveNetworkAppearanceScope(routingContext, false)
	if err != nil {
		return err
	}
	return c.validateNetworkAppearanceAgainst(peer, configured, allNetworkAppearances)
}

func (c *Association) validateNetworkAppearanceAgainst(peer, configured *params.Param, allNetworkAppearances bool) error {
	set := configured != nil && configured.Tag == params.NetworkAppearance && len(configured.Data) == 4
	var value uint32
	if set {
		value = configured.NetworkAppearance()
	}
	return c.validateNetworkAppearanceValue(peer, value, set, allNetworkAppearances)
}

func (c *Association) validateNetworkAppearanceValue(peer *params.Param, value uint32, set, allNetworkAppearances bool) error {
	if peer == nil {
		return nil
	}
	// No octets to pass: these faults are found after the message has decoded,
	// and the dispatcher keeps the received octets only for the messages it
	// could not parse. RFC 4666 Section 3.8.1 makes Diagnostic Information
	// Conditional, so handleErrors omits it rather than quoting nothing.
	if peer.Tag != params.NetworkAppearance {
		return NewParameterFaultErrorFor(nil, params.ErrInvalidType)
	}
	if len(peer.Data) != 4 {
		return NewParameterFaultErrorFor(nil, params.ErrInvalidLength)
	}

	// The Invalid Network Appearance Error is explicitly originated by an SGP
	// when an ASP sends an invalid value. An ASP receiving an SGP's value keeps
	// it for the MTP3-User rather than reflecting Error code 21 back.
	if c.role != RoleSGP && c.role != RoleIPSP {
		return nil
	}
	if allNetworkAppearances {
		return nil
	}

	if !set || value != peer.NetworkAppearance() {
		return NewInvalidNetworkAppearanceError(peer.NetworkAppearance())
	}

	return nil
}
