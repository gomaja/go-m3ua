// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package m3ua

import (
	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
)

// handleError processes an incoming ERR.
//
// RFC 4666 Section 3.8.1: "The Error message is used to notify a peer of an
// error event associated with an incoming message." The condition is reported
// for operator visibility, but the association is left up: most error codes
// concern one message rather than the link, and the peer has already taken
// whatever action it intends.
//
// Nothing is written back. Section 3.8.1 requires that "Error messages MUST NOT
// be generated in response to other Error messages", and every non-nil error
// returned from here reaches handleErrors, which answers recognised errors with
// an ERR on the wire and closes the Association on the rest. Returning an error for a
// well-formed peer ERR would therefore either bounce an ERR back or tear down a
// healthy association.
func (c *Association) handleError(e *messages.Error) error {
	switch c.State() {
	case StateSCTPCDI, StateSCTPRI:
		return NewUnexpectedMessageError(e)
	}

	code := uint32(0)
	if e.ErrorCode != nil {
		code = e.ErrorCode.ErrorCode()
	}
	name := errorCodeName(code)
	logf("m3ua: received ERR from peer: code=0x%02x (%s)", code, name)

	// RFC 4666 Section 4.2's M-ERROR indication. The log line above was the
	// only place this went, so an application could not tell that the peer had
	// refused something, nor why.
	ind := &ManagementIndication{
		Kind:        ManagementError,
		ErrorCode:   code,
		Description: name,
	}
	if e.DiagnosticInformation != nil {
		ind.DiagnosticInformation = e.DiagnosticInformation.Data
		if ind.DiagnosticInformation == nil {
			ind.DiagnosticInformation = []byte{}
		}
	}
	// Section 3.8.1 lists Routing Context, Network Appearance and Affected
	// Point Code as "Mandatory*" — mandatory for specific Error Codes — because
	// they are what makes the refusal actionable: the "Invalid Routing Context"
	// error carries the context that was invalid, "Invalid Network Appearance"
	// carries the appearance, and "Destination Status Unknown" carries the point
	// codes. All three were parsed and dropped, so an application was told only
	// that something had been refused, never what.
	//
	// The Routing Context an Error names is reported exactly as the peer named
	// it, and separately from the AS membership it resolves to. That separation
	// is the point for this message: the "Invalid Routing Context" error
	// "is sent if a message is received from a peer with an invalid
	// (unconfigured) Routing Context value", so the very value the peer is
	// complaining about matches no configured Application Server, and resolving
	// it away would leave the application with the contexts the peer did not
	// name and without the one it did.
	ind.RoutingContexts = routingContextsOf(e.RoutingContext)
	ind.NetworkAppearance, ind.NetworkAppearanceSet = uint32ParamOf(
		e.NetworkAppearance, params.NetworkAppearance, (*params.Param).NetworkAppearance)
	ind.ASKeys = c.managementASKeys(e.NetworkAppearance, e.RoutingContext)
	ind.AffectedDestinations = managementAffectedDestinations(ind.ASKeys, e.AffectedPointCode)
	// RFC 4666 §3.8.1 makes Diagnostic Information optional and allows any
	// information relevant to the error. It is not a transaction identifier:
	// report the ERR to Layer Management without retiring an ASPAC by its bytes.
	c.notifyManagement(ind)

	return nil
}

// errorCodeName renders an Error Code as the name RFC 4666 Section 3.8.1 gives
// it, so operators reading a log can match it against the spec without a
// lookup table. Unassigned values are reported numerically by the caller.
func errorCodeName(code uint32) string {
	switch code {
	case params.InvalidVersionError:
		return "Invalid Version"
	case params.UnsupportedMessageErrorClass:
		return "Unsupported Message Class"
	case params.UnsupportedMessageErrorType:
		return "Unsupported Message Type"
	case params.ErrUnsupportedTrafficModeType:
		return "Unsupported / Invalid Traffic Handling Mode"
	case params.UnexpectedMessageError:
		return "Unexpected Message"
	case params.ErrProtocolError:
		return "Protocol Error"
	case params.ErrInvalidStreamIdentifier:
		return "Invalid Stream Identifier"
	case params.ErrRefusedManagementBlocking:
		return "Refused - Management Blocking"
	case params.ErrAspIdentifierRequired:
		return "ASP Identifier Required"
	case params.ErrInvalidAspIdentifier:
		return "Invalid ASP Identifier"
	case params.ErrInvalidParameterValue:
		return "Invalid Parameter Value"
	case params.ErrParameterFieldError:
		return "Parameter Field Error"
	case params.ErrUnexpectedParameter:
		return "Unexpected Parameter"
	case params.ErrDestinationStatusUnknown:
		return "Destination Status Unknown"
	case params.ErrInvalidNetworkAppearance:
		return "Invalid Network Appearance"
	case params.ErrMissingParameter:
		return "Missing Parameter"
	case params.ErrInvalidRoutingContext:
		return "Invalid Routing Context"
	case params.ErrNoConfiguredAsForAsp:
		return "No Configured AS for ASP"
	default:
		return "unassigned"
	}
}

// handleNotify processes an incoming NTFY.
//
// A Notify carries the peer's view of AS or ASP state. RFC 4666 Section 4.3.4.5
// is explicit that the AS-state notifications are advisory: such a message "does
// not explicitly compel the ASP(s) receiving the message to become active. The
// ASPs remain in control of what (and when) traffic action is taken." They are
// therefore reported, not acted on.
//
// The one case the RFC makes normative for the receiver is an Override by
// another ASP. Section 4.3.4.3: "The ASP receiving this Notify MUST consider
// itself now in the ASP-INACTIVE state, if it is not already aware of this via
// inter-ASP communication with the Overriding ASP." That transition is applied
// by the dispatcher, which owns state publishing.
func (c *Association) handleNotify(n *messages.Notify) error {
	state := c.State()
	if c.isIPSPDoubleExchange() {
		state = c.localIPSPStateValue()
	}
	switch state {
	case StateSCTPCDI, StateSCTPRI, StateASPDown:
		return NewUnexpectedMessageError(n)
	}
	// In the SG-AS model Notify is originated by an SGP and consumed by an ASP.
	// RFC 4666 Section 4.3.4.5.1 applies the same procedure between IPSPs and
	// permits either peer to send it to a remote IPSP that is not ASP-DOWN.
	if c.role != RoleASP && c.role != RoleIPSP {
		return NewUnexpectedMessageError(n)
	}

	// The Status parameter is Mandatory (Section 3.8.2); without it there is
	// nothing to report or act on.
	if n.Status == nil {
		return ErrMissingStatus
	}
	// RFC 4666 Section 3.8.2 gives the conditional ASP Identifier the
	// Section 3.5.1 format: tag 0x0011, length 8, and a 32-bit value. Reject a
	// malformed value before Layer Management or the IPSP Override transition
	// can observe it.
	if n.AspIdentifier != nil && n.AspIdentifier.Tag == params.AspIdentifier &&
		len(n.AspIdentifier.Data) != 4 {
		return ErrInvalidParameterValue
	}

	// Both Status Type values and their Status Information ranges are closed
	// tables in Section 3.8.2. Reserved values are not state: surfacing one as
	// an ordinary indication makes a malformed peer message indistinguishable
	// from a defined transition.
	switch n.Status.Status() {
	case params.AsStateInactive,
		params.AsStateActive,
		params.AsStatePending,
		params.InsufficientAspResources,
		params.AlternateAspActive,
		params.AspFailure:
	default:
		return ErrInvalidParameterValue
	}

	// RFC 4666 Section 3.8.2 lists "Routing Context            Optional".
	// The project adopts the interpretation proposed by Held for Document
	// Update erratum 2065: include Routing Context when a notification concerns
	// only a subset of the Application Servers this ASP serves. The Held
	// erratum does not correct the published RFC. Omission still has the meaning
	// Section 4.3.4.5 gives it: configuration identifies the ASP's AS
	// memberships and the notification applies in each one.
	//
	// Validate before publishing M-NOTIFY or letting the dispatcher act on an
	// Alternate ASP Active status. An unknown context must be reported with the
	// peer's offending values, and rejection must not change any AS state.
	if err := c.validateLocalRoutingContext(n.RoutingContext); err != nil {
		return err
	}
	configured := c.configuredLocalRoutingContexts()
	if n.RoutingContext == nil && len(configured) == 0 && c.hasExplicitlyEmptyASPAuthorization() {
		// Section 3.8.1 assigns this exact case its own Error: no RC was
		// present and configuration cannot identify any referenced AS.
		return NewNoConfiguredASError()
	}
	name := notifyStatusName(n.Status.Status())
	logf("m3ua: received NTFY from peer: type=%d info=%d (%s)",
		n.Status.StatusType(), n.Status.StatusInfo(), name)

	// RFC 4666 Section 4.2's M-NOTIFY indication. Section 4.3.4.5 makes the
	// AS-state notifications advisory -- they do "not explicitly compel the
	// ASP(s) receiving the message to become active" -- which is precisely why
	// they have to reach the application: the decision is the application's to
	// make, and it could not previously see that there was one to make.
	ind := &ManagementIndication{
		Kind:        ManagementNotify,
		StatusType:  n.Status.StatusType(),
		StatusInfo:  n.Status.StatusInfo(),
		Description: name,
	}
	if n.InfoString != nil {
		ind.InfoString = n.InfoString.Data
		if ind.InfoString == nil {
			ind.InfoString = []byte{}
		}
	}
	// Which Application Server the notification is about, and which ASP it
	// concerns. Both were parsed and dropped, so an ASP serving several Routing
	// Contexts was told that "an" AS had gone AS-PENDING, or that "an"
	// alternate ASP had become active, with no way to tell which — and the
	// decision Section 4.3.4.5 leaves to it is not one it could then make.
	// See ManagementIndication.RoutingContexts and RFC 4666 Errata ID 2065.
	ind.RoutingContexts = routingContextsOf(n.RoutingContext)
	if n.RoutingContext == nil {
		ind.RoutingContexts = append([]uint32(nil), configured...)
	}
	ind.ASKeys = c.managementASKeys(nil, n.RoutingContext)
	ind.ASPIdentifier, ind.ASPIdentifierSet = uint32ParamOf(
		n.AspIdentifier, params.AspIdentifier, (*params.Param).AspIdentifier)
	c.notifyManagement(ind)

	return nil
}

func (c *Association) managementASKeys(
	networkAppearance *params.Param,
	routingContext *params.Param,
) []ASKey {
	// Only an actual wire Network Appearance constrains this lookup. Notify
	// and ASPTM carry none: each configured or registered AS keeps its own
	// appearance (RFC 4666 §3.8.1, §3.8.2, §4.3.4.4).
	appearance, appearanceSet := uint32ParamOf(networkAppearance, params.NetworkAppearance, (*params.Param).NetworkAppearance)
	routingContexts := routingContextsOf(routingContext)
	if len(routingContexts) == 0 {
		if routingContext == nil {
			configured := c.configuredLocalASKeysForStatus()
			if len(configured) > 0 && !appearanceSet {
				return configured
			}
			if appearanceSet {
				matching := make([]ASKey, 0, len(configured))
				for _, key := range configured {
					if key.NetworkAppearanceSet && key.NetworkAppearance == appearance {
						matching = append(matching, key)
					}
				}
				if len(matching) > 0 {
					return uniqueASKeys(matching)
				}
			}
		}
		if appearanceSet {
			return []ASKey{{
				NetworkAppearance: appearance, NetworkAppearanceSet: true,
			}}
		}
		return nil
	}

	configured := c.configuredLocalASKeysForStatus()
	keys := make([]ASKey, 0, len(routingContexts))
	for _, routingContext := range routingContexts {
		if appearanceSet {
			keys = append(keys, ASKey{
				NetworkAppearance: appearance, NetworkAppearanceSet: true,
				RoutingContext: routingContext, RoutingContextSet: true,
			})
			continue
		}
		matched := false
		for _, key := range configured {
			if key.RoutingContextSet && key.RoutingContext == routingContext {
				keys = append(keys, key)
				matched = true
			}
		}
		if !matched {
			keys = append(keys, ASKey{
				RoutingContext: routingContext, RoutingContextSet: true,
			})
		}
	}
	return uniqueASKeys(keys)
}

func managementAffectedDestinations(
	keys []ASKey,
	affectedPointCode *params.Param,
) []AffectedDestination {
	if affectedPointCode == nil {
		return nil
	}
	pointCodes := affectedPointCode.AffectedPointCodes()
	masks := affectedPointCode.AffectedPointCodeMasks()
	if len(pointCodes) == 0 || len(pointCodes) != len(masks) {
		return nil
	}
	if len(keys) == 0 {
		keys = []ASKey{{}}
	}
	destinations := make([]AffectedDestination, 0, len(pointCodes)*len(keys))
	for index, pointCode := range pointCodes {
		for _, key := range keys {
			destinations = append(destinations, AffectedDestination{
				NetworkAppearance:    key.NetworkAppearance,
				NetworkAppearanceSet: key.NetworkAppearanceSet,
				RoutingContext:       key.RoutingContext,
				RoutingContextSet:    key.RoutingContextSet,
				PointCode:            pointCode,
				Mask:                 masks[index],
			})
		}
	}
	return destinations
}

// notifyStatusName renders a Status as the name RFC 4666 Section 3.8.2 gives it.
func notifyStatusName(status uint32) string {
	switch status {
	case params.AsStateInactive:
		return "AS-INACTIVE"
	case params.AsStateActive:
		return "AS-ACTIVE"
	case params.AsStatePending:
		return "AS-PENDING"
	case params.InsufficientAspResources:
		return "Insufficient ASP Resources Active in AS"
	case params.AlternateAspActive:
		return "Alternate ASP Active"
	case params.AspFailure:
		return "ASP Failure"
	default:
		return "unassigned"
	}
}

// overriddenByAlternateAsp reports whether a Notify tells this ASP or IPSP that
// another ASP/IPSP has taken over its traffic in an Override mode AS, which RFC
// 4666 Section 4.3.4.3 requires the receiver to treat as ASP-INACTIVE.
//
// An SGP is the sender of this notification, never its subject. Section
// 4.3.4.5.1 extends the same Notify procedure between IPSPs.
func (c *Association) overriddenByAlternateAsp(n *messages.Notify) bool {
	if (c.role != RoleASP && c.role != RoleIPSP) || n.Status == nil {
		return false
	}

	return n.Status.Status() == params.AlternateAspActive
}

// overrideScope decides how far an "Alternate ASP Active" Notify reaches, and
// records a partial override.
//
// It reports whether the whole association must go to ASP-INACTIVE. RFC 4666
// Errata ID 2065 is precisely about this: its report argues that a Notify
// naming one Routing Context out of several should make the first ASP inactive
// for that Application Server alone, because "without this AS1 Routing Context
// ASP1 will become INACTIVE for both AS1 and AS2, which is not desired here".
// The erratum is Held for Document Update rather than Verified, so following it
// is an interoperability decision, not a correction to the published text.
// Standing the association down for a context nobody overrode takes traffic off
// Application Servers this ASP is still the active one for.
//
// A Notify naming every numbered context covers the whole association
// only if no contextless AS coexists (RFC 4666 §§4.3.4.3, 4.4.1).
// An omitted parameter covers all configured memberships (§4.3.4.5).
// Anything narrower is recorded per context; see noteRoutingContextsOverridden
// for what that does and does not implement.
func (c *Association) overrideScope(n *messages.Notify) bool {
	named := n.RoutingContext.RoutingContexts()
	configured := c.configuredLocalRoutingContexts()
	wholeAssociation := len(named) == 0
	if !wholeAssociation && !c.hasConfiguredLocalContextlessAS() {
		overridden := make(map[uint32]struct{}, len(named))
		for _, rc := range named {
			overridden[rc] = struct{}{}
		}
		wholeAssociation = true
		for _, rc := range configured {
			if _, ok := overridden[rc]; !ok {
				wholeAssociation = false
				break
			}
		}
	}

	if c.role != RoleIPSP {
		if wholeAssociation {
			// RFC 4666 §4.3.4.3. A later scoped Ack restores only its own ASes.
			c.noteNoRoutingContextsAcked()
			return true
		}
		// RFC 4666 §4.3.4.3. Separate notifications can displace the last
		// acknowledged membership without naming every configured RC.
		c.noteRoutingContextsOverridden(named)
		return c.stateForAcknowledgedRoutingContexts() == StateASPInactive
	}
	if c.isIPSPDoubleExchange() {
		if wholeAssociation {
			c.noteNoRoutingContextsAcked()
			c.commitLocalIPSPState(StateASPInactive)
			c.quiesceLocalIPSPSSNMTraffic()
			return true
		}
		c.noteRoutingContextsOverridden(named)
		if c.stateForAcknowledgedRoutingContexts() == StateASPInactive {
			c.commitLocalIPSPState(StateASPInactive)
			c.quiesceLocalIPSPSSNMTraffic()
			return true
		}
		c.quiesceLocalIPSPSSNMTraffic()
		return false
	}

	// RFC 4666 Section 4.3.4.5.1 applies the same Notify procedure between
	// IPSPs. Single Exchange uses one per-AS state for both directions, so the
	// shared registry must become inactive in the notified scopes as well as the
	// association's outbound gate. Apply that state before draining traffic so
	// no new DATA can select the displaced IPSP while admitted writes finish.
	affected := named
	if wholeAssociation {
		c.commitState(StateASPInactive)
		c.noteRoutingContextsInactive(nil)
		affected = configured
	} else {
		c.noteRoutingContextsOverridden(named)
	}
	postTransitionNotify := func() {}
	if c.as != nil {
		postTransitionNotify = c.as.quiesceASPFor(c, affected)
	}
	c.quiesceUnscopedTraffic()
	postTransitionNotify()

	// Separate scoped notifications can cumulatively displace every AS even
	// when no single Notify names the complete configured set.
	return wholeAssociation || c.stateForActiveRoutingContexts() == StateASPInactive
}
