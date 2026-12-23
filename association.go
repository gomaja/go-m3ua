// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package m3ua

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gomaja/go-ctxsync"
	"github.com/gomaja/go-m3ua/messages"
	"github.com/gomaja/go-m3ua/messages/params"
	"github.com/gomaja/go-sctp"
)

// M3UAPPID is the SCTP Payload Protocol Identifier IANA assigned to M3UA.
//
// RFC 4666 Section 7.1 says value 3 SHOULD be included in each SCTP DATA chunk.
// The value is in host order here, as expected by sctp.SendMsg; that method
// performs the conversion required for the SCTP ancillary data on the wire.
const M3UAPPID uint32 = 3

// Association is one M3UA association.
//
// It is not a net.Conn and deliberately not a byte stream: M3UA is
// message-oriented, and every DATA message carries its own MTP3 routing label,
// Application Server scope and stream selection (RFC 4666 Section 3.3.1). The
// I/O surface is WriteData, WriteDataContext and ReadData, which carry those
// per-message values. The address, close and deadline operations describe the
// transport rather than the message.
//
// An association ends once, whatever ends it -- Close, Abort, ShutdownContext,
// a cancelled context or a failure -- and in two steps. Done closes as the
// teardown begins, publishing ASP-DOWN through State and IPSPState.
// StateChanges and ManagementIndications report the end and close once the
// SCTP association has been released, which for a SHUTDOWN can take up to
// three seconds.
type Association struct {
	profileDiagnostics congestionProfileDiagnostics
	// sctpConn is the SCTP association this Association owns.
	//
	// It belongs to the Association and not to AssociationConfig, because one
	// AssociationConfig can be shared by every Association a Listener accepts:
	// while it lived on the configuration,
	// each Accept overwrote it, so the second accepted association rebound the
	// first Association's socket. That Association then reported the wrong peer, read the
	// other ASP's traffic, wrote to the other ASP, and closed the other ASP's
	// socket on Close. See multi_asp_test.go.
	sctpConn *sctp.Conn
	// sctpInfo is the SndInfo template for sends on this association. It is
	// per-Association for the same reason as sctpConn, and is copied by value at each
	// send so the stream ID can vary per message.
	//
	// SendMsg carries this as SCTP_SNDINFO (RFC 6458 Section 5.3.4):
	// stream 0 for M3UA management (RFC 4666 Section 1.4.7) and PPID 3
	// in host order (RFC 4666 Section 7.1). go-sctp converts PPID at the
	// ancillary-data boundary. The receive path gets SCTP_RCVINFO by value
	// from ReadMsg (RFC 6458 Section 5.3.5).
	//
	// The waiting control send carries the same SndInfo explicitly, so no
	// SCTP_DEFAULT_SNDINFO socket setting is needed (RFC 6458 Section 8.1.31).
	sctpInfo *sctp.SndInfo
	// lastRecv is when the last successfully parsed M3UA message with PPID 0 or
	// M3UAPPID was received from the peer, in Unix nanoseconds. RFC 4666 Section
	// 4.3.4.6 counts "any other M3UA message" as evidence the peer is alive, so
	// T(beat) consults this rather than treating a missing BEAT Ack as proof of
	// death.
	lastRecv atomic.Int64
	// recvStream is the SCTP stream the message being handled arrived on.
	//
	// It is not sctpInfo.Stream: that is the *send* template, fixed at 0 for
	// this Association's lifetime because every send copies it by value before setting
	// a stream. The receive-side checks in aspsm.go read this instead — they
	// used to read the send template, so they compared 0 against 0 and could
	// never fire. Written by the dispatcher before each handler runs, and read
	// by the handlers on that same goroutine; atomic so a reader elsewhere
	// cannot race the write.
	recvStream atomic.Uint32
	// recvReceived is the socket reader's timestamp for the current message.
	// Only the dispatcher and its inline handlers access it.
	recvReceived time.Time
	// hb is this Association's resolved M3UA BEAT settings, copied by value from
	// AssociationConfig at construction. It is not SCTP HEARTBEAT configuration.
	//
	// Resolving it per Association keeps Accept from writing Enabled back onto
	// shared AssociationConfig, and makes a configuration built by
	// NewAssociationConfig — which leaves
	// HeartbeatInfo nil — usable instead of a nil dereference.
	hb HeartbeatInfo
	// maxMessageStreamID is the maximum negotiated sctp stream ID used,
	// must not be zero, must vary from 1 to maxMessageStreamID
	maxMessageStreamID uint16
	// muState is to Lock when updating state
	muState *sync.RWMutex
	// role is the immutable RFC 4666 endpoint role on this association.
	role Role
	// aspTransferMu keeps direct and endpoint-selected ASP DATA ordered before a
	// concurrent loss of the Association or its active Application Server scope.
	aspTransferMu ctxsync.RWMutex
	// state is to see the current state
	state State
	// localIPSPState is the local IPSP's state for traffic directed to this
	// IPSP in the RFC 4666 Double Exchange model. state retains the remote
	// IPSP's state for traffic directed to the peer.
	localIPSPState State
	// A peer ASP Down ends its ASPSM exchange under RFC 4666 §4.3, §5.6.1
	// and §5.6.2, including the shared Single Exchange communication.
	// The resulting ASP-DOWN publication must not initiate another ASP Up.
	// Guarded by muState and consumed by that publication's entry action.
	peerDownAwaitingEntry bool
	// appliedState is the state the entry-action pass last ran for.
	//
	// It exists because state is now committed by sendState, on the dispatch
	// goroutine, before the transition is published for its entry actions. That
	// ordering is what stops a peer's next message being judged against a state
	// this end has already decided to leave but not yet recorded. It does mean
	// applyStateUpdate can no longer read the state it is moving away from out
	// of state itself -- by then state holds the new value -- so the previous
	// one is kept here. Guarded by muState, like state.
	appliedState State
	// stateEntered records that at least one state has been published, so the
	// first update is treated as an entry rather than a restatement of the
	// zero value. Guarded by muState, like state itself.
	stateEntered bool
	// stateChan is to update the state and handle it
	stateChan chan State
	// restartStateChan lets the dispatcher wait until the monitor has applied
	// ASP-DOWN before it handles messages from the restarted peer.
	restartStateChan chan restartStateUpdate
	// inboundChan serialises SCTP notifications with M3UA messages in the exact
	// order the association reader observed them. It is deliberately
	// unbuffered in a live Association: the reader cannot move past a restart and hand
	// the dispatcher a later M3UA message before the restart marker has entered
	// the same queue. The inbound value is extensible for further per-message
	// SCTP metadata.
	inboundChan chan inbound
	// established closes when the M3UA association is established.
	established chan struct{}
	// beatAckChan notifies the M3UA BEAT loop that a valid BEAT Ack arrived.
	beatAckChan chan struct{}
	// dataChan passes received DATA (payload plus its network and traffic flow)
	// to the user. Its bounded capacity is resolved from AssociationConfig.DataQueueSize.
	dataChan chan *DataMessage
	// errChan is to pass errors to a goroutine that monitors status
	errChan chan error
	// done is closed once on Close() to signal all goroutines to stop sending on channels
	done chan struct{}
	// closeOnce ensures Close() channel cleanup runs exactly once
	closeOnce sync.Once
	// closeErr records why the association ended, reported by Err(). Written
	// once, inside closeOnce, so a later Close cannot replace the committed
	// terminal cause.
	closeErr atomic.Value
	// orderlyRelease records ShutdownContext's own successful release claim.
	// Only the closeOnce winner stores it, before Done or stopAllTAck.
	// Atomic readers never take a teardown lock. Err keeps the terminal cause.
	orderlyRelease atomic.Bool
	// peerRelease arbitrates a failed control send against the receive-side
	// SCTP end indication before closeOnce makes Err immutable.
	peerRelease peerRelease
	// cfg is a configuration required to communicate between M3UA endpoints
	cfg *AssociationConfig
	// trafficModes is the immutable Traffic Mode policy copied from cfg at
	// construction. Keeping the public AssociationConfig pointer is necessary for the
	// remaining settings, but ASPTM runs concurrently with caller code and must
	// never read a mutable Param or map from it.
	trafficModes          trafficModeSnapshot
	localIPSPTrafficModes trafficModeSnapshot
	peerIPSPTrafficModes  trafficModeSnapshot
	// Dynamic Routing Keys are keyed by Routing Context because one
	// Association may coordinate keys in several Network Appearances.
	muDynamicASKeys sync.RWMutex
	// sconSubmissions guards only short binding admission/change bookkeeping.
	// A binding change cancels matching submissions before waiting for their
	// completion; neither this mutex nor a short state lock spans that join.
	sconSubmissions            sconSubmissionTracker
	dataOverflowEpisode        *localQueueEpisode // guarded by muDataOverflow; live flag is atomic.
	localQueueLifetimes        atomic.Pointer[localQueueLifetimeIndex]
	localQueueLifetimeRevision atomic.Uint64
	localInputGeneration       atomic.Uint64
	localInputChanges          atomic.Int64
	localQueueLifetimeMu       sync.Mutex
	dynamicPeerASKeys          map[uint32]ASKey
	dynamicLocalASKeys         map[uint32]ASKey
	dynamicPeerASKeyVersions   map[uint32]uint64
	dynamicLocalASKeyVersions  map[uint32]uint64
	dynamicASKeyVersion        uint64
	dynamicPeerTrafficModes    map[uint32]uint32
	dynamicLocalTrafficModes   map[uint32]uint32
	// canonicalRemoteAS resolves a dynamically registered Routing Context back
	// to the canonical Application Server the registration named. A static
	// binding is answered from the provisioned inventory instead, which cannot
	// change; only the dynamic ones need recording per Association.
	muCanonicalAS     sync.RWMutex
	canonicalRemoteAS map[uint32]RemoteASID
	// peerASPIdentifier is the identifier an ASP supplied in ASP Up. It is
	// distinct from cfg.ASPIdentifier, which is this endpoint's own optional
	// identifier and is shared by every association a Listener accepts.
	muPeerASPIdentifier sync.RWMutex
	peerASPIdentifier   *params.Param
	// beatStart gates the M3UA BEAT loop until the ASP is ASP-ACTIVE. Closing a
	// channel records the transition permanently, unlike a condition-variable
	// broadcast that can be missed when a fast transition wins the scheduler.
	beatStart     chan struct{}
	beatStartOnce sync.Once
	// muBeat guards beatData and beatAckChan for one round. The dispatch
	// goroutine's handleHeartbeatAck compares the peer's echo against it.
	muBeat sync.RWMutex
	// beatData is the Heartbeat Data of the BEAT awaiting its Ack; empty
	// when no BEAT is outstanding.
	beatData []byte
	// terminating refuses new explicit ASP procedures and suppresses the
	// automatic ASP Up climb while Shutdown owns withdrawal (RFC 4666 §4.9).
	// Its CAS is ordered with request registration under tack.mu.
	terminating atomic.Bool

	// ackedRCs is the set of Routing Contexts the peer has acknowledged in an
	// ASP Active Ack.
	//
	// Activation is per Routing Context: Section 4.3.4.3 has the SGP answer
	// "For the Application Servers for which the ASP can be successfully
	// activated", so a partial Ack leaves the rest inactive. Tracking one state
	// for the whole association sent DATA for contexts the SGP had never agreed
	// to carry.
	//
	// muAckedRCs rather than muState: the entry actions that reset this run
	// inside handleStateUpdate, which already holds muState, and sync.RWMutex
	// is not reentrant.
	muAckedRCs sync.RWMutex
	ackedRCs   map[uint32]struct{}
	// ackedRCsScoped distinguishes "no ASP Active Ack scope recorded" from
	// "no Routing Context is active". Both have an empty map, but the former is
	// the compatibility fallback for an association placed directly into
	// ASP-ACTIVE while the latter follows an ASP Inactive Ack covering every AS.
	ackedRCsScoped bool
	// ackedContextlessAS records whether an ASP Active Ack covered the
	// statically configured AS whose traffic has no Routing Context. RFC 4666
	// Sections 4.3.1 and 4.3.4.3 keep ASP state per AS, so it is independent of
	// ackedRCs: a later dynamically registered AS can be activated without
	// activating that original contextless AS.
	ackedContextlessAS bool
	// overriddenRCs are the Routing Contexts an alternate ASP has taken over.
	// For IPSP Double Exchange they belong only to TrafficToLocal, alongside
	// ackedRCs; the independent TrafficToPeer inventory remains in activeRCs.
	// Guarded by muAckedRCs, which covers both inventories.
	overriddenRCs map[uint32]struct{}

	// activeRCs are the Routing Contexts this peer has activated, at an SGP.
	//
	// RFC 4666 Section 4.3.1 keeps ASP state per Application Server -- "The
	// state of each remote ASP/IPSP, in each AS that it is configured to
	// operate, is maintained in the peer M3UA layer", and Figure 3 is titled
	// "ASP State Transition Diagram, per AS". An ASP Active naming a subset of
	// the association's Routing Contexts activates the ASP in those Application
	// Servers alone; in the rest it stays ASP-INACTIVE, which the same section
	// says "SHOULD NOT be sent any DATA or SSNM messages for the AS for which
	// the ASP/IPSP is inactive".
	//
	// nil means the whole configured set, which is what an ASP Active naming no
	// context asks for. Guarded by muAckedRCs.
	activeRCs map[uint32]struct{}
	// activeRCsScoped distinguishes "activated for everything" from "activated
	// for nothing", since both leave activeRCs empty.
	activeRCsScoped bool
	// activeScopeInitialized distinguishes the initial compatibility fallback
	// from an ASP Active that explicitly activated every configured AS.
	activeScopeInitialized bool
	// contextlessASActive preserves an active contextless AS when a later
	// scoped procedure changes only Routing-Context-qualified AS state.
	contextlessASActive bool
	// inactiveDynamicRCs excludes Routing Contexts registered after an unscoped
	// ASP Active. RFC 4666 Section 4.3.4.3 requires a subsequent ASP Active
	// procedure before the new Application Server becomes active.
	inactiveDynamicRCs map[uint32]struct{}

	// nif is the SGP's view of its nodal interworking function. It is nil for
	// an ASP role.
	nif *nifAvailability

	// as is the Application Server registry this Association belongs to. It is
	// nil for an ASP and shared by all Associations owned by an SGP or IPSP
	// Endpoint. RFC 4666 Sections 4.3.1 and 4.3.2 maintain remote ASP/IPSP state
	// per AS, so an Association reports its peer state changes into the shared
	// registry rather than deciding aggregate AS state itself.
	as *applicationServers
	// asReservation keeps an accepted SGP or IPSP association's configured AS
	// scopes provisional until M3UA establishment succeeds. A failed handshake
	// rolls them back after Endpoint membership has been removed, so a listener
	// whose selector returns distinct scopes cannot grow the shared registry
	// without bound.
	asReservation *applicationServerReservation
	// unscopedDeliveryMu covers peer-directed DATA on an IPSP and DATA/SSNM on
	// a dedicated association where no Routing Context was coordinated.
	unscopedDeliveryMu ctxsync.Mutex
	// localIPSPSSNMDeliveryMu is the independent Double Exchange barrier for
	// local-directed SCON. RFC 4666 Section 3.4.4 lets an M3UA layer send SCON
	// "indicating that the congestion level of the M3UA layer or the ASP has
	// changed", which travels against the DATA the Section 5.6.2 exchange
	// established, so withdrawing one direction must not wait for the other
	// while still draining messages already admitted in its own direction.
	localIPSPSSNMDeliveryMu sync.Mutex
	// authorizedRCs is the immutable per-peer subset of the listener's Routing
	// Context inventory resolved when ASP Up is received. Before resolution, an
	// SGP retains the all-configured policy; an ASP uses its own
	// AssociationConfig directly.
	muAuthorizedRCs            sync.RWMutex
	authorizedRCs              []uint32
	authorizationResolved      bool
	authorizationExplicit      bool
	authorizationIdentifier    uint32
	authorizationIdentifierSet bool

	// selectedRC is the Routing Context outbound DATA names, when the
	// association carries more than one.
	//
	// destinations tracks SS7 destination availability as reported by the peer
	// through SSNM (RFC 4666 Section 4.5).
	destinations *destinations
	// mtp3Restarts coordinates RFC 4666 Section 4.6 restart state for an SGP.
	// It exists for both accepted and initiated SCTP associations so protocol
	// behavior never depends on SCTP association orientation.
	mtp3Restarts *mtp3RestartRegistry
	// tack retransmits unacknowledged ASPSM/ASPTM requests (T(ack)).
	tack *tackRetransmitter
	// listener is present only when the SCTP association was accepted, so Close
	// can deregister it from the Listener that owns the listening socket.
	// Protocol behavior must not branch on this transport-lifecycle link.
	listener *Listener
	// endpoint owns node-wide state and the complete Listener/Association
	// lifecycle independently of SCTP association initiation.
	endpoint *Endpoint
	// readDeadline bounds ReadData, as Unix nanoseconds with
	// zero meaning none. See SetReadDeadline for why it is not pushed down to
	// the SCTP socket.
	readDeadline atomic.Int64
	// dataOverflow records an active inbound queue overflow episode.
	dataOverflow   atomic.Bool
	muDataOverflow sync.Mutex
	// muDataOverflowEvents orders onset/end reports without holding the tracker
	// mutex during management publication. Only active episodes use it.
	muDataOverflowEvents   sync.Mutex
	dataOverflowGeneration uint64
	// dataOverflowRefills is an atomic revision: odd while an episode is
	// active, even after end. Each send-side high-water observation adds two.
	dataOverflowRefills      atomic.Uint64
	dataOverflowSeenRefill   uint64
	dataOverflowScopes       map[dataOverflowKey]dataOverflowScope
	dataOverflowLowSince     time.Time
	dataOverflowWorker       bool
	dataOverflowTrackingLost bool
	dataScopeTrackingLosses  atomic.Uint64
	// dataDiscarded counts inbound DATA payloads dropped because the queue was
	// full. Cumulative for the life of the association, so an application can
	// see loss it did not observe as it happened.
	dataDiscarded atomic.Uint64
	// epoch counts SCTP association restarts. Association.Epoch reports it as
	// a one-based generation, so a hand-built Association still reports its
	// first epoch rather than a zero that means nothing.
	epoch atomic.Uint64
	// peerRetentionMu serializes short peer-input admission snapshots, never
	// callbacks, traffic barriers or transport progress.
	peerRetentionMu       sync.Mutex
	peerRetentionBindings map[ASKey]peerRetentionBinding
	peerRetentionVersion  uint64
	// malformedLogs bounds peer-triggered diagnostic logging per association.
	malformedLogs malformedLogLimiter
	// stateEventChan delivers ASP state transitions after StateChanges subscribes.
	// An overflow closes the association so Layer Management cannot mistake a
	// partial event history for a complete one.
	stateEventChan chan State
	muStateEvent   sync.Mutex
	// stateEventClosed records that stateEventChan has been closed.
	stateEventClosed bool
	// stateEventSubscribed is protected by muStateEvent.
	stateEventSubscribed bool
	// stateEventPending retains committed edges until the monitor processes a
	// publication, including a stale one. It shares stateEventChan's capacity
	// and subscription boundary. Guarded by muStateEvent; commits and drains
	// also hold muState, preserving commit order (RFC 4666 Sections 4.2, 4.2.1).
	stateEventPending []State
	// mgmtChan delivers the M3UA-to-Layer-Management indications of RFC 4666
	// Section 1.6.3. An overflow closes the association rather than dropping an
	// unrecoverable indication.
	mgmtChan chan *ManagementIndication
	muMgmt   sync.Mutex
	// mgmtClosed records that mgmtChan has been closed.
	mgmtClosed bool
	// mgmtClosing and aspProcedureReports share muMgmt. Teardown requests closure
	// without waiting for admitted ASP callers; their deferred reports release
	// the channel after the last caller has published its failure.
	mgmtClosing         bool
	aspProcedureReports uint64
	// mgmtSubscribed is protected by muMgmt; indications are not queued until
	// ManagementIndications subscribes.
	mgmtSubscribed bool
	// indicationOverflow ensures one state or management queue overflow starts
	// one asynchronous association teardown.
	indicationOverflow atomic.Bool
	// managementID is the Endpoint-local stable identity used by Layer
	// Management status and indication APIs. It is separate from assocID,
	// which is the kernel SCTP association identifier and can change after an
	// SCTP restart.
	managementID atomic.Uint64
	// assocID is the kernel's ID for this association, recorded at setup so a
	// notification handler shared across a Listener's associations can route an
	// event to the Association it concerns. Atomic: written on the goroutine that set
	// the socket up, read on whichever reader receives a notification.
	assocID atomic.Int32
	// signalWriter, when non-nil, replaces the SCTP write performed by
	// WriteSignal. It is only set in tests, where the M3UA state machine is
	// exercised without an SCTP association.
	signalWriter func(m3 messages.M3UA) (int, error)
	// beforeASPProcedureRegistration is a test seam; production leaves it nil.
	beforeASPProcedureRegistration func()
	// beforeTAckWait pauses a caller before selecting its completed result in tests.
	beforeTAckWait func(*pendingRequest)
	// dataWriter is the raw DATA write test seam. Production leaves it nil and
	// writes through sctpConn.
	dataWriter func([]byte, *sctp.SndInfo) (int, error)
	// sendMu orders DATA and control submissions, including both attempts of a
	// control write that waits for space. A context send can abandon this gate.
	sendMu ctxsync.Mutex
	// applicationWriteDeadline is nil or an immutable copy of the write deadline.
	// Keeping time.Time preserves its monotonic clock and dates outside UnixNano's
	// range. Its presence selects whether application sends wait for space;
	// the transport enforces the deadline, including changes during a send.
	applicationWriteDeadline atomic.Pointer[time.Time]
	// writeDeadlineMu keeps concurrent setters' socket update and local copy in
	// the same order. It is never acquired by the DATA hot path.
	writeDeadlineMu sync.Mutex
	// Abort can interrupt a graceful transport close after the M3UA teardown
	// has started. These channels separate the start and end of that release.
	gracefulReleaseStarted chan struct{}
	releaseCompleted       chan struct{}
	closingAbortive        atomic.Bool
	abortOvertakeStarted   atomic.Bool
	abortOvertakeOnce      sync.Once
	// controlTransport is the test seam for writeControlFrame's two sends.
	// Production leaves it nil and writes through sctpConn.
	controlTransport controlSender
	// controlWriteWaits counts library writes that met a full send buffer and
	// had to wait; controlWritesWaiting is how many are waiting now.
	optionalPublicationNext time.Time // SSNM store mutex guards scheduler cadence.
	controlWritesPending    atomic.Int32
	controlWriteWaits       atomic.Uint64
	controlWritesWaiting    atomic.Int32
	// transportCloser and transportAborter are the test seams for the two
	// SCTP releases, SHUTDOWN and ABORT. Production leaves them nil and
	// releases sctpConn.
	transportCloser  func() error
	transportAborter func() error
	// notificationQueue keeps peer-controlled socket backpressure out of the AS
	// state machine and proactive SSNM paths. A full queue closes the association
	// rather than silently dropping mandatory ordered control traffic.
	notificationQueue    chan mandatoryControl
	notificationOnce     sync.Once
	notificationOverflow atomic.Bool
	// asStateNotifyMu keeps AS membership intact during a Notify submission.
	// Removal takes the write side; queued AS notifications take the read side
	// only at the actual writer, so a blocked peer cannot hold another peer's
	// membership retirement or the shared AS state mutex.
	asStateNotifyMu sync.RWMutex
	// notificationWriter is the asynchronous control-worker test seam. Production
	// leaves it nil and writes through WriteSignal.
	notificationWriter func(messages.M3UA) (int, error)
	// rkmRequestGate serializes local RFC 4666 Registration and Deregistration
	// procedures; RKM responses have no association-wide transaction identifier.
	// A channel gate lets a queued caller stop on context cancellation or
	// Association closure instead of blocking indefinitely behind another peer.
	rkmRequestGate chan struct{}
	// aspProcedureGate serializes explicit Layer Management ASP procedures.
	// ASPSM and ASPTM acknowledgements have no transaction identifier, so a
	// second caller must not supersede a request whose first caller still owns
	// the result. A channel gate keeps the wait context-aware.
	aspProcedureGateOnce sync.Once
	aspProcedureGate     chan struct{}
	// rkmLifecycleMu serializes responder-side RKM state publication with
	// association teardown so an in-flight REG RSP cannot recreate membership
	// after the Endpoint has forgotten the association.
	rkmLifecycleMu sync.Mutex
	// rkmCorrelationMu guards Registration response correlation state shared by
	// the requesting goroutine and the association monitor.
	rkmCorrelationMu                 sync.Mutex
	rkmPendingLocalIDs               map[uint32]struct{}
	rkmRegistrationRequests          map[uint32]RoutingKeyRegistrationRequest
	rkmRegistrationRemoteAS          map[uint32]SGASKey
	rkmDeliveredRegistrationResults  map[uint32]RoutingKeyRegistrationResult
	rkmUnresolvedRegistrations       map[uint32]RoutingKeyRegistrationRequest
	rkmPendingDeregistrationRCs      map[uint32]struct{}
	rkmPendingDeregistrationVersions map[uint32]uint64
	rkmDeliveredDeregistrationStatus map[uint32]DeregistrationStatus
	rkmUnresolvedDeregistrationRCs   map[uint32]uint64
	rkmAwaiting                      uint32
	rkmNextLocalID                   uint32
	rkmResponseChan                  chan messages.M3UA
	transportMu                      sync.Mutex
	transportDetector                *transportCongestionDetector
	transportSnapshot                atomic.Pointer[TransportCongestionState]
	transportBusy                    atomic.Bool
	transportProjectionPending       atomic.Bool
	// Active mirror avoids acquiring muState from a scope commit under muAckedRCs.
	mtpStatusActive                 atomic.Bool
	transportStatusResetPending     atomic.Bool
	transportStatusCommitting       atomic.Bool
	transportStatusForcedCommitting atomic.Bool
	transportStatusForcedPending    atomic.Bool
	transportReady                  atomic.Bool
}

var netMap = map[string]string{
	"m3ua":  "sctp",
	"m3ua4": "sctp4",
	"m3ua6": "sctp6",
}

const defaultNotificationQueueSize = 64

type mandatoryControl struct {
	pendingCounted      bool
	applicationServer   *applicationServer
	messages            []messages.M3UA
	enforceTrafficScope bool
	result              chan error
	congestionBindings  [][]queueCongestionBinding
}

// newAssociation builds an unconnected Association for the given endpoint role.
//
// Dial and Accept previously each constructed an Association inline, so every
// field added to one had to be remembered in the other; the shared
// AssociationConfig write that
// broke multi-ASP serving lived in exactly that duplicated code. Both now go
// through here, and nothing in this function writes to cfg.
func newAssociation(role Role, cfg *AssociationConfig) *Association {
	return newAssociationWithTrafficModePolicy(role, cfg, newTrafficModePolicy(cfg))
}

// subscribeBeforeHandshake runs without association or Endpoint locks held.
// A panic must unwind transport and ownership before reaching Dial or Accept's
// caller, including when the callback has already started channel readers.
func (c *Association) subscribeBeforeHandshake() {
	if c.cfg.Subscribe == nil {
		c.enableTransportSampling()
		return
	}
	returned := false
	defer func() {
		if !returned {
			_ = c.closeWith(ErrFailedToEstablish)
		}
	}()
	c.cfg.Subscribe(c)
	returned = true
	c.enableTransportSampling()
}

func newAssociationWithTrafficModePolicy(role Role, cfg *AssociationConfig, trafficModes trafficModePolicy) *Association {
	dataQueueSize := cfg.DataQueueSize
	if dataQueueSize <= 0 {
		dataQueueSize = DefaultDataQueueSize
	}

	c := &Association{
		muState:                new(sync.RWMutex),
		role:                   role,
		stateChan:              make(chan State),
		restartStateChan:       make(chan restartStateUpdate),
		inboundChan:            make(chan inbound),
		peerRelease:            peerRelease{drain: make(chan struct{})},
		established:            make(chan struct{}, 1),
		done:                   make(chan struct{}),
		gracefulReleaseStarted: make(chan struct{}),
		releaseCompleted:       make(chan struct{}),
		errChan:                make(chan error),
		dataChan:               make(chan *DataMessage, dataQueueSize),
		beatAckChan:            make(chan struct{}, 1), // replaced for each BEAT under muBeat
		beatStart:              make(chan struct{}),
		destinations:           newDestinations(),
		tack:                   newTAckRetransmitter(),
		// Sized for the handful of transitions an association makes in its
		// lifetime rather than for an unbounded stream.
		stateEventChan:            make(chan State, 16),
		mgmtChan:                  make(chan *ManagementIndication, 64),
		notificationQueue:         make(chan mandatoryControl, defaultNotificationQueueSize),
		cfg:                       cfg,
		sctpInfo:                  &sctp.SndInfo{PPID: M3UAPPID, Stream: 0},
		dynamicPeerASKeys:         make(map[uint32]ASKey),
		dynamicLocalASKeys:        make(map[uint32]ASKey),
		dynamicPeerASKeyVersions:  make(map[uint32]uint64),
		dynamicLocalASKeyVersions: make(map[uint32]uint64),
		dynamicPeerTrafficModes:   make(map[uint32]uint32),
		dynamicLocalTrafficModes:  make(map[uint32]uint32),
		rkmRequestGate:            make(chan struct{}, 1),
	}
	c.trafficModes.freeze(trafficModes)
	c.freezeTrafficModePolicies()

	// A nil HeartbeatInfo means the caller never asked for M3UA BEATs —
	// NewAssociationConfig leaves it nil — so it resolves to disabled rather
	// than dereferencing.
	if cfg.HeartbeatInfo != nil {
		c.hb = *cfg.HeartbeatInfo
	}
	// An interval of zero would make heartbeat() spin, so it disables BEATs
	// however the AssociationConfig was built.
	if c.hb.Interval == 0 {
		c.hb.Enabled = false
	}
	// RFC 4666 Section 4.3.4.6 derives the deadline from the interval —
	// "within 2*T(beat)" — so an unset Timer means that, not zero. time.After(0)
	// fires immediately, so enabling BEATs without a Timer used to tear the
	// association down on the first round.
	if c.hb.Timer <= 0 {
		c.hb.Timer = 2 * c.hb.Interval
	}

	return c
}

// Role returns this association's immutable M3UA protocol role.
func (c *Association) Role() Role {
	if c == nil {
		return 0
	}
	return c.role
}

// ApplicationServerState returns the state of the unambiguous Application
// Server identified by routingContext. RFC 4666 Section 4.3.2 requires an SGP
// to maintain AS state; a Routing Context shared by multiple Network
// Appearances is ambiguous and therefore reports AS-DOWN rather than guessing.
func (c *Association) ApplicationServerState(routingContext uint32) ASState {
	if c == nil || c.as == nil {
		return ASDown
	}
	_, applicationServer, ok, ambiguous := c.as.lookupRoutingContext(routingContext)
	if !ok || ambiguous {
		return ASDown
	}
	return applicationServer.State()
}

// ApplicationServerStateForAS returns the RFC 4666 Section 4.3.2 state for an
// exact ASKey, including its Network Appearance and contextless-AS identity.
func (c *Association) ApplicationServerStateForAS(key ASKey) ASState {
	if c == nil || c.as == nil {
		return ASDown
	}
	applicationServer, ok := c.as.lookup(key)
	if !ok {
		return ASDown
	}
	return applicationServer.State()
}

func (c *Association) trafficModePolicy() trafficModePolicy {
	if c == nil {
		return trafficModePolicy{}
	}
	if c.isIPSPDoubleExchange() {
		return c.withDynamicTrafficModes(c.peerIPSPTrafficModes.get(nil), false)
	}
	return c.withDynamicTrafficModes(c.trafficModes.get(c.cfg), false)
}

func (c *Association) localTrafficModePolicy() trafficModePolicy {
	if c == nil {
		return trafficModePolicy{}
	}
	if c.isIPSPDoubleExchange() {
		return c.withDynamicTrafficModes(c.localIPSPTrafficModes.get(nil), true)
	}
	return c.withDynamicTrafficModes(c.trafficModes.get(c.cfg), true)
}

func (c *Association) withDynamicTrafficModes(policy trafficModePolicy, local bool) trafficModePolicy {
	c.muDynamicASKeys.RLock()
	dynamic := c.dynamicPeerTrafficModes
	if local {
		dynamic = c.dynamicLocalTrafficModes
	}
	if len(dynamic) == 0 {
		c.muDynamicASKeys.RUnlock()
		return policy
	}
	modes := make(map[uint32]uint32, len(policy.modes)+len(dynamic))
	for routingContext, mode := range policy.modes {
		modes[routingContext] = mode
	}
	for routingContext, mode := range dynamic {
		modes[routingContext] = mode
	}
	c.muDynamicASKeys.RUnlock()
	policy.modes = modes
	return policy
}

func (c *Association) freezeTrafficModePolicies() {
	if c == nil || c.cfg == nil || c.cfg.IPSP == nil || c.cfg.IPSP.ExchangeModel != IPSPExchangeDouble {
		return
	}
	c.localIPSPTrafficModes.freeze(newIPSPTrafficModePolicy(c.cfg.IPSP.TrafficToLocal))
	c.peerIPSPTrafficModes.freeze(newIPSPTrafficModePolicy(c.cfg.IPSP.TrafficToPeer))
}

func (c *Association) isIPSPDoubleExchange() bool {
	return c != nil && c.role == RoleIPSP && c.cfg != nil && c.cfg.IPSP != nil &&
		c.cfg.IPSP.ExchangeModel == IPSPExchangeDouble
}

func (c *Association) usesSingleASPSMExchange() bool {
	return c.isIPSPDoubleExchange() && c.cfg.IPSP.ASPSMExchange == IPSPASPSMExchangeSingle
}

func (c *Association) hasLocalIPSPTrafficDirection() bool {
	return c.isIPSPDoubleExchange() && c.cfg.IPSP.TrafficToLocal != nil
}

func (c *Association) hasPeerIPSPTrafficDirection() bool {
	return c.isIPSPDoubleExchange() && c.cfg.IPSP.TrafficToPeer != nil
}

// IPSPState returns the two independent traffic-direction states of an IPSP
// Double Exchange Association. For Single Exchange both fields contain State().
func (c *Association) IPSPState() IPSPState {
	if c == nil {
		return IPSPState{}
	}
	select {
	case <-c.done:
		return IPSPState{TrafficToLocal: StateASPDown, TrafficToPeer: StateASPDown}
	default:
	}
	c.muState.RLock()
	defer c.muState.RUnlock()
	select {
	case <-c.done:
		return IPSPState{TrafficToLocal: StateASPDown, TrafficToPeer: StateASPDown}
	default:
	}
	if !c.isIPSPDoubleExchange() {
		return IPSPState{TrafficToLocal: c.state, TrafficToPeer: c.state}
	}
	return IPSPState{TrafficToLocal: c.localIPSPState, TrafficToPeer: c.state}
}

func (c *Association) localIPSPStateValue() State {
	c.muState.RLock()
	defer c.muState.RUnlock()
	return c.localIPSPState
}

func (c *Association) commitLocalIPSPState(state State) bool {
	unlockTransfer := c.lockASPTransferMutation()
	c.muState.Lock()
	select {
	case <-c.done:
		c.muState.Unlock()
		unlockTransfer()
		return false
	default:
	}
	changed := c.localIPSPState != state
	if state != StateASPActive {
		c.retireLocalCongestionScopes(nil)
	}
	if changed && state == StateASPActive {
		c.localQueueLifetimeRevision.Add(1)
	}
	c.localIPSPState = state
	c.muState.Unlock()
	unlockTransfer()
	if changed {
		c.notifyASPRouteStateChanged()
	}
	c.notifyReady()
	if state == StateASPActive {
		c.allowHeartbeat()
	}
	return true
}

func (c *Association) enterLocalIPSPState(state State) error {
	previous := c.localIPSPStateValue()
	if !c.commitLocalIPSPState(state) {
		return nil
	}
	if state == StateASPInactive && previous == StateASPDown &&
		c.aspProcedureMode(aspProcedureActive) == ASPProcedureAutomatic &&
		!c.terminating.Load() {
		return c.initiateASPTM()
	}
	return nil
}

// setUpSocket applies the configured SCTP options to the SCTP association this
// Association
// has just been given and records the negotiated stream count. On any failure
// the association is closed, since the Association is not usable without it.
func (c *Association) setUpSocket() error {
	if sack := c.cfg.SCTPSACKInfo; sack != nil && sack.Enabled {
		if err := validateSackDelay(sack.SackDelay); err != nil {
			_ = c.sctpConn.Close()
			return err
		}
		if err := c.sctpConn.SetDelayedSACK(&sctp.DelayedSACK{
			Delay:     time.Duration(sack.SackDelay) * time.Millisecond,
			Frequency: uint32(sack.SackFrequency),
		}); err != nil {
			_ = c.sctpConn.Close()
			return fmt.Errorf("failed to set sack timer: %w", err)
		}
	}

	// RFC 6458 §8.1.5: disable the Nagle-like delay unless explicitly enabled.
	// Apply per association, including accepted sockets with a selected config.
	if err := c.sctpConn.SetNoDelay(!c.cfg.Nagle); err != nil {
		_ = c.sctpConn.Close()
		return fmt.Errorf("failed to set no delay: %w", err)
	}

	if err := c.setUpPaths(); err != nil {
		_ = c.sctpConn.Close()
		return err
	}

	// RFC 9260 §8.2 Note; RFC 6458 §8.1.2: Linux checks the live paths'
	// limits here, so apply their settings before Association.Max.Retrans.
	if n := c.cfg.AssociationMaxRetrans; n != 0 {
		if err := c.SetSCTPAssociationMaxRetrans(n); err != nil {
			_ = c.sctpConn.Close()
			return fmt.Errorf("failed to set SCTP association retransmission limit: %w", err)
		}
	}

	// ReadMsg always returns SCTP_RCVINFO with stream and PPID in host order
	// (RFC 6458 Section 5.3.5); go-sctp enables it before association setup.
	r, err := c.sctpConn.Status()
	if err != nil {
		_ = c.sctpConn.Close()
		return fmt.Errorf("failed to get SCTP association status: %w", err)
	}
	// One less than the peer's outbound stream count, since stream 0 carries no
	// DATA (RFC 4666 Section 1.4.7 rule 1). Guarded: RFC 9260 Section 3.3.2
	// forbids advertising zero streams, but the count comes back from a
	// getsockopt and an unsigned 0-1 would wrap to 65535 — every DATA would
	// then go out on a stream the peer never opened and be discarded by it,
	// silently and completely.
	if r.OutStreams == 0 {
		_ = c.sctpConn.Close()
		return fmt.Errorf("peer negotiated %d outbound streams", r.OutStreams)
	}
	c.maxMessageStreamID = r.OutStreams - 1
	// Recorded so a shared notification handler can tell which association an
	// event belongs to: a Listener installs one handler for every association
	// it accepts, and the kernel names the association only by this ID.
	c.assocID.Store(int32(c.sctpConn.AssocID()))
	// Association and peer-address events are already subscribed: Dial and
	// Listen subscribe before the association exists; see associationEvents.

	return nil
}

// writeSCTPData requires sendMu and preserves the legacy deadline behavior.
func (c *Association) writeSCTPData(data []byte, info *sctp.SndInfo) (int, error) {
	if c.dataWriter != nil {
		return c.dataWriter(data, info)
	}
	return c.controlSender().SendMsg(data, sctp.SendOptions{Info: info, NoWait: c.applicationWriteDeadline.Load() == nil})
}

func (c *Association) inboundDataActive() bool {
	if c.isIPSPDoubleExchange() {
		return c.localIPSPStateValue() == StateASPActive
	}
	return c.State() == StateASPActive
}

// contextlessASKey is the contextless Application Server of RFC 4666 Section
// 3.6.1 as this Association's inventory declares it. An inventory that declares
// only Routing-Context-scoped Application Servers still answers, with the
// Network Appearance they share, because a message may name that scope before
// registration has assigned a Routing Context.
func (c *Association) contextlessASKey(local bool) ASKey {
	servers := c.applicationServerInventory(local)
	if key, declared := asConfigContextlessASKey(servers); declared {
		return key
	}
	var key ASKey
	key.NetworkAppearance, key.NetworkAppearanceSet = asConfigNetworkAppearance(servers)
	return key
}

// staticASKeyForRoutingContext is the Application Server one Routing Context
// belongs to by configuration: the declaring entry's exact ASKey, or that
// context in the Network Appearance the inventory shares when no entry declares
// it.
func (c *Association) staticASKeyForRoutingContext(rtCtx uint32, local bool) ASKey {
	servers := c.applicationServerInventory(local)
	if key, declared := asConfigASKeyFor(servers, rtCtx); declared {
		return key
	}
	key := routingContextASKey(rtCtx)
	key.NetworkAppearance, key.NetworkAppearanceSet = asConfigNetworkAppearance(servers)
	return key
}

// outboundNetworkAppearance is the Network Appearance this Association's
// peer-directed Application Servers share, for the messages that carry one for
// the whole Association. It returns a value rather than a parameter because
// every outbound DATA asks it and building one per message would allocate.
func (c *Association) outboundNetworkAppearance() (uint32, bool) {
	return asConfigNetworkAppearance(c.applicationServerInventory(false))
}

// localNetworkAppearance is outboundNetworkAppearance for the inventory
// governing traffic towards this node, which an IPSP Double Exchange keeps
// separate under RFC 4666 Section 5.6.2.
func (c *Association) localNetworkAppearance() (uint32, bool) {
	return asConfigNetworkAppearance(c.applicationServerInventory(true))
}

// WriteSignal writes a non-procedure M3UA message on the SCTP association.
// ASPUP, ASPDN, ASPAC, ASPIA and their Acks, REG REQ/RSP and DEREG REQ/RSP
// return (0, ErrProcedureMessage) in every role and state, including shutdown.
// The encoded class and type are checked after marshalling, before scope locks
// or transport submission, including for generic messages and custom encoders.
// Refusal starts no T(ack), publishes no ManagementError and leaves the
// association usable. BEAT, BEAT Ack, ERR, NTFY, DATA and SSNM retain their
// existing admission and write behaviour.
//
// Use ASPUp, ASPDown, ASPActive or ASPInactive; scoped activation uses
// ActivateRoutingContexts or DeactivateRoutingContexts. Use RegisterRoutingKeys
// and DeregisterApplicationServers for RKM. The library owns replies and Acks;
// SGP unsolicited withdrawal uses SetNIFAvailable, SetASAvailable or
// SetASAvailableForAS (RFC 4666 §4.7). RFC 4666 §4.3.4.1–§4.3.4.4 assign
// T(ack) to the request sender. Raw per-call INFO String and Traffic Mode Type
// are no longer available for these messages: typed ASP procedures omit INFO
// String and derive traffic mode from Application Server configuration.
// RegisterRoutingKeys also uses its RoutingKey traffic-mode configuration.
//
// DATA with SI 0 is refused with a *DataWriteError whose Outcome is
// DataNotSent and whose cause matches ErrMTPManagementData, including messages
// supplied by built-in and custom encoders (RFC 4666 §1.4.3.2).
//
// It takes a message rather than a buffer, so a successful call reports the
// encoded length of that message.
//
// Like WriteData it is the application's write, and the application owns its
// backpressure: without a write deadline, a full SCTP send buffer is reported
// to the caller at once and the association stays up. Messages the library
// sends on its own behalf wait for buffer space instead, bounded by
// AssociationConfig.ControlWriteTimeout or, while a write deadline is in
// force, by that deadline (see SetWriteDeadline). While one is waiting, a
// WriteSignal or WriteData on the same association waits behind it for the
// socket.
func (c *Association) WriteSignal(m3 messages.M3UA) (n int, err error) {
	buf, err := marshalSignal(m3)
	if err != nil {
		return 0, err
	}
	// RFC 4666 §4.3.4.1–§4.3.4.4 assign T(ack) to the request sender;
	// §4.7 unsolicited Acks also need the library's state changes. Classify
	// the encoded header so generic messages and custom encoders cannot
	// bypass procedure ownership. No scope or transport lock is taken here.
	if isProcedureMessage(buf) {
		return 0, ErrProcedureMessage
	}
	return c.writeSignalFrame(m3, buf, true, applicationWrite, nil, nil, nil)
}

// writeControl writes a message the library sends on its own behalf. It waits
// for send-buffer space rather than failing on it; see writeControlFrame.
func (c *Association) writeControl(m3 messages.M3UA) (n int, err error) {
	return c.writeControlUntilStopped(context.Background(), m3, nil, nil)
}

// writeControlUntilStopped carries a pending procedure's stop signal to the
// serialized transport boundary (RFC 4666 §4.3.4.1–§4.3.4.4).
func (c *Association) writeControlUntilStopped(ctx context.Context, m3 messages.M3UA, stopped <-chan struct{}, request *pendingRequest, observation ...*aspRequestContext) (n int, err error) {
	var tracking *aspRequestContext
	if len(observation) != 0 {
		tracking = observation[0]
	}
	if _, isASPDown := m3.(*messages.AspDown); !isASPDown || c.tack == nil || !c.isIPSPDoubleExchange() {
		return c.writeSignalFrameObserved(ctx, m3, nil, true, libraryWrite, stopped, request, nil, tracking)
	}
	if err := c.tack.aspDownDeliveryMu.LockContext(ctx); err != nil {
		return 0, err
	}
	defer c.tack.aspDownDeliveryMu.Unlock()
	n, err = c.writeSignalFrameObserved(ctx, m3, nil, true, libraryWrite, stopped, request, nil, tracking)
	if err == nil && n > 0 {
		c.tack.mu.Lock()
		c.tack.aspDownAcksOutstanding++
		c.tack.mu.Unlock()
	}
	return n, err
}

// writeDistributedSignal writes a message whose Application Server has already
// been selected and whose deliveryMu is already held by the distribution
// engine. Re-entering the public scope barrier there would deadlock.
func (c *Association) writeDistributedSignal(m3 messages.M3UA, resolvedAS ASKey, decisions ...*sgpCongestionDecision) (n int, err error) {
	if len(decisions) != 0 && decisions[0] != nil {
		frame, err := m3.MarshalBinary()
		if err != nil {
			return 0, err
		}
		return c.writeRawData(m3, frame, len(frame), false, &resolvedAS, decisions[0])
	}
	return c.writeSignal(m3, false, applicationWrite, nil, nil, &resolvedAS)
}

// writeOrigin records who decided a message should be sent, because that
// decides what a full SCTP send buffer means for it.
type writeOrigin uint8

const (
	// applicationWrite is a message the application asked for. A full send
	// buffer is reported to it and the association stays up: the application
	// can wait, retry or send elsewhere, and only it knows which.
	applicationWrite writeOrigin = iota
	// libraryWrite is a message the library sends on its own behalf: an
	// acknowledgement, BEAT or BEAT Ack, Error, Notify, destination state
	// reply or publication, registration response, or an ASP procedure request
	// and its retransmissions. Nobody else can resend it, so a full send
	// buffer is waited out rather than reported.
	libraryWrite
)

// controlSender sends control messages with explicit per-message SCTP options.
type controlSender interface {
	SendMsg(b []byte, opts sctp.SendOptions) (int, error)
	SendMsgContext(ctx context.Context, b []byte, opts sctp.SendOptions) (int, error)
}

func (c *Association) controlSender() controlSender {
	if c.controlTransport != nil {
		return c.controlTransport
	}
	return c.sctpConn
}

// controlWriteTimeout resolves AssociationConfig.ControlWriteTimeout.
func (c *Association) controlWriteTimeout() time.Duration {
	if c.cfg != nil && c.cfg.ControlWriteTimeout > 0 {
		return c.cfg.ControlWriteTimeout
	}
	return DefaultControlWriteTimeout
}

// sendBufferFull identifies a NoWait send refused for lack of buffer space.
func sendBufferFull(err error) bool {
	return errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK)
}

// The states of one writeControlFrame wait, shared with its watchdog.
const (
	controlWriteWaiting uint32 = iota
	controlWriteFinished
	controlWriteExpired
)

// writeControlFrame hands the transport a message the library writes on its
// own behalf, waiting for send-buffer space rather than failing on it.
//
// SendMsg first tries NoWait with the control SndInfo. A full buffer returns
// EAGAIN with no message queued; only that refusal is retried through a
// blocking SendMsg carrying the same stream 0 and M3UA PPID (RFC 6458
// Sections 5.3.4 and 8.1.31; Errata 6111; RFC 4666 Sections 1.4.7 and 7.1). Because
// both sends carry SndInfo, SCTP_DEFAULT_SNDINFO is unnecessary. A pending
// procedure uses SendMsgContext for both attempts so stopping it also ends
// a transport-lock or buffer wait. Accepted messages cannot be retracted.
//
// The wait is bounded by ControlWriteTimeout. A waiting write holds the
// socket's write lock, and whatever ordering barrier its caller holds, so an
// unbounded wait on a peer that never reads again would hold both for good.
// When the bound expires the association is closed, and that also ends the
// wait: closing the SCTP association releases any write parked in the poller
// before the descriptor goes.
func (c *Association) writeControlFrame(frame []byte, info *sctp.SndInfo, stopped <-chan struct{}, request *pendingRequest, bindings ...queueCongestionBinding) (bool, error) {
	return c.writeControlFrameObserved(context.Background(), frame, info, stopped, request, nil, bindings...)
}

func (c *Association) writeControlFrameObserved(parent context.Context, frame []byte, info *sctp.SndInfo, stopped <-chan struct{}, request *pendingRequest, tracking *aspRequestContext, bindings ...queueCongestionBinding) (submitted bool, resultErr error) {
	if err := c.sendMu.LockContext(parent); err != nil {
		return false, err
	}
	defer c.sendMu.Unlock()
	// Entry and cancellation share the request's short lock. The completion
	// signal belongs only to this call, before any other writer can run.
	if request != nil {
		call := request.beginControlWrite(c.managementASKeys(nil, requestRoutingContext(request.msg)))
		if call == nil {
			return false, nil
		}
		defer func() { call.complete(submitted && resultErr == nil, stopped) }()
	}
	// A stopped retry may have waited here behind a different control write.
	select {
	case <-stopped:
		return false, nil
	default:
	}
	if err := c.validateIPSPCongestionFrame(frame); err != nil {
		return false, err
	}
	submission, err := c.beginSCONSubmission(bindings)
	if err != nil {
		return false, err
	}
	defer c.finishSCONSubmission(submission)
	transport := c.controlSender()
	send := transport.SendMsg
	if submission != nil {
		parent = submission.ctx
	}
	if parent.Done() != nil {
		send = func(b []byte, opts sctp.SendOptions) (int, error) { return transport.SendMsgContext(parent, b, opts) }
	}
	if stopped != nil {
		ctx, cancel := context.WithCancel(parent)
		finished, joined := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(joined)
			select {
			case <-stopped:
				cancel()
			case <-finished:
			}
		}()
		defer func() { close(finished); <-joined; cancel() }()
		send = func(b []byte, opts sctp.SendOptions) (int, error) {
			if request != nil && request.awaitingActiveSubmission() {
				return request.sendInitialActive(ctx, transport, b, opts)
			}
			return transport.SendMsgContext(ctx, b, opts)
		}
	}
	cancelledSend := func(err error) bool {
		if !errors.Is(err, context.Canceled) {
			return false
		}
		select {
		case <-stopped:
			return true
		default:
			return false
		}
	}
	_, err = send(frame, sctp.SendOptions{Info: info, NoWait: true})
	if err != nil {
		tracking.observeRelease(c)
	}
	if sconSubmissionCancelled(submission, err) {
		return false, ErrRoutingContextNotActive
	}
	if cancelledSend(err) {
		return false, nil
	}
	if !sendBufferFull(err) {
		return true, err
	}

	select {
	case <-stopped:
		return false, nil
	default:
	}
	c.controlWriteWaits.Add(1)
	c.controlWritesWaiting.Add(1)
	defer c.controlWritesWaiting.Add(-1)
	timeout := c.controlWriteTimeout()
	expired := fmt.Errorf("%w (%s)", ErrControlWriteTimeout, timeout)
	var state atomic.Uint32
	watchdog := time.AfterFunc(timeout, func() {
		if state.CompareAndSwap(controlWriteWaiting, controlWriteExpired) {
			_ = c.closeWith(expired)
		}
	})
	_, err = send(frame, sctp.SendOptions{Info: info})
	if err != nil {
		tracking.observeRelease(c)
	}
	bindingCancelled := sconSubmissionCancelled(submission, err)
	cancelled := cancelledSend(err)
	if cancelled {
		err = nil
	}
	if !state.CompareAndSwap(controlWriteWaiting, controlWriteFinished) {
		// The watchdog decided first. The association is closing on its
		// account, whatever this attempt returned, so report the cause.
		return true, expired
	}
	watchdog.Stop()
	if bindingCancelled && !cancelled {
		return false, ErrRoutingContextNotActive
	}
	return !cancelled, err
}

// SendMsgContext reports success if SCTP accepted the entire frame, even
// when cancellation races sendmsg (RFC 6458 §3.1.4). If an Ack interrupted
// a buffer wait before acceptance, keep the same watchdog and request alive.
func (p *pendingRequest) sendInitialActive(ctx context.Context, transport controlSender, frame []byte, opts sctp.SendOptions) (int, error) {
	for {
		attemptCtx, cancel := context.WithCancel(ctx)
		attempt := &activeSendAttempt{cancel: cancel, done: make(chan struct{})}
		p.activeSubmission.Store(attempt)
		n, err := transport.SendMsgContext(attemptCtx, frame, opts)
		if err == nil && n != len(frame) {
			err = io.ErrShortWrite
		}
		attempt.accepted = err == nil
		if attempt.accepted {
			p.activeSubmission.Store(acceptedActive)
		}
		close(attempt.done)
		interrupted := errors.Is(err, context.Canceled) && attemptCtx.Err() != nil && ctx.Err() == nil
		cancel()
		if !interrupted {
			return n, err
		}
	}
}

// writeMandatoryControls writes one ordered control batch. The queue-backed
// implementation is shared by proactive SSNM and Notify; hand-built test Associations
// without that queue retain synchronous observability.
func (c *Association) writeMandatoryControls(control []messages.M3UA, enforceTrafficScope, wait bool) error {
	return c.writeMandatoryASControls(control, enforceTrafficScope, wait, nil)
}

func (c *Association) writeMandatoryASControls(control []messages.M3UA, enforceTrafficScope, wait bool, owner *applicationServer) error {
	if c == nil || len(control) == 0 {
		return nil
	}
	entry := mandatoryControl{
		messages:            append([]messages.M3UA(nil), control...),
		enforceTrafficScope: enforceTrafficScope,
		applicationServer:   owner,
	}
	for index, message := range entry.messages {
		if scon, ok := message.(*messages.SignallingCongestion); ok {
			if entry.congestionBindings == nil {
				entry.congestionBindings = make([][]queueCongestionBinding, len(entry.messages))
			}
			entry.congestionBindings[index] = c.sconPublicationBindings(scon)
		}
	}

	// Hand-built state-machine tests intentionally omit the production queue so
	// their signalWriter remains synchronous and directly observable.
	if c.notificationQueue == nil {
		return c.writeMandatoryControl(entry, false)
	}

	if wait {
		entry.result = make(chan error, 1)
	}
	c.notificationOnce.Do(func() { go c.writeNotifications() })
	// Count queued ownership before enqueue, so dequeue cannot expose a gap
	// while the writer waits for its AS/retirement barrier.
	entry.pendingCounted = true
	c.controlWritesPending.Add(1)
	queued := false
	defer func() {
		if !queued {
			c.controlWritesPending.Add(-1)
		}
	}()
	c.peerRelease.mu.Lock()
	select {
	case <-c.done:
		c.peerRelease.mu.Unlock()
		if err := c.Err(); err != nil {
			return err
		}
		return ErrAssociationClosed
	default:
	}
	if err := c.peerRelease.writeErr; err != nil {
		c.peerRelease.mu.Unlock()
		return err
	}
	select {
	case c.notificationQueue <- entry:
		queued = true
		c.peerRelease.mu.Unlock()
	case <-c.done:
		c.peerRelease.mu.Unlock()
		if err := c.Err(); err != nil {
			return err
		}
		return ErrAssociationClosed
	default:
		c.peerRelease.mu.Unlock()
		if c.notificationOverflow.CompareAndSwap(false, true) {
			go func() { _ = c.closeWith(ErrNotificationQueueFull) }()
		}
		return ErrNotificationQueueFull
	}
	if !wait {
		return nil
	}
	select {
	case err := <-entry.result:
		return err
	case <-c.peerRelease.drainSignal():
		return c.peerRelease.writeFailure()
	case <-c.done:
		if err := c.Err(); err != nil {
			return err
		}
		return ErrAssociationClosed
	}
}

// writeMandatoryControl is the final admission point for queued or direct
// control writes. RFC 4666 §4.3.4.5 permits AS-state Notify only to current AS
// members outside ASP-DOWN. Check here, after both notification queues, and
// hold the peer's retirement barrier until the transport submission returns.
func (c *Association) writeMandatoryControl(control mandatoryControl, queued bool) error {
	if !control.pendingCounted {
		c.controlWritesPending.Add(1)
	}
	defer c.controlWritesPending.Add(-1)
	if owner := control.applicationServer; owner != nil {
		c.asStateNotifyMu.RLock()
		defer c.asStateNotifyMu.RUnlock()
		owner.mu.Lock()
		state, member := owner.asps[c]
		closed := owner.closed
		owner.mu.Unlock()
		if closed || !member || state == StateASPDown || c.State() == StateASPDown {
			return nil
		}
	}
	var refused []error
	for index, message := range control.messages {
		var err error
		if queued && c.notificationWriter != nil {
			_, err = c.notificationWriter(message)
		} else {
			var bindings []queueCongestionBinding
			if index < len(control.congestionBindings) {
				bindings = control.congestionBindings[index]
			}
			_, err = c.writeSignal(message, control.enforceTrafficScope, libraryWrite, nil, nil, nil, bindings...)
		}
		if err != nil {
			if sconProfileRefusal(err) {
				refused = append(refused, err)
				continue
			}
			// Return a transport failure on its own. Joining it to a local
			// admission refusal would hide it from the queue's teardown rule.
			return err
		}
	}
	return errors.Join(refused...)
}

// Only a known-not-sent SCON method refusal permits independent replies to
// continue. State, framing and transport failures retain their existing paths.
func sconProfileRefusal(err error) bool {
	var refusal *controlAdmissionError
	return errors.As(err, &refusal) && refusal.sconProfile
}

// marshalSignal is shared by public admission and the internal writers. A
// public WriteSignal marshals once, before any procedure or transport admission.
func marshalSignal(m3 messages.M3UA) ([]byte, error) {
	if m3 == nil {
		return nil, errors.New("cannot write a nil M3UA signal")
	}
	if data, ok := m3.(*messages.Data); ok && (data.ProtocolData == nil || data.ProtocolData.Tag != params.ProtocolData) {
		return nil, ErrMissingProtocolData
	}
	n := m3.MarshalLen()
	if n < 0 {
		return nil, fmt.Errorf("invalid encoded length %d for %T", n, m3)
	}
	buf := make([]byte, n)
	if err := m3.MarshalTo(buf); err != nil {
		if _, ok := m3.(*messages.DestinationUserPartUnavailable); ok && errors.Is(err, params.ErrInvalidValue) {
			return nil, errors.Join(ErrInvalidParameterValue, err)
		}
		return nil, fmt.Errorf("failed to create %T: %w", m3, err)
	}
	return buf, nil
}

func isProcedureMessage(buf []byte) bool {
	if len(buf) < 4 {
		return false
	}
	switch buf[2] {
	case messages.MsgClassASPSM:
		switch buf[3] {
		case messages.MsgTypeAspUp, messages.MsgTypeAspDown, messages.MsgTypeAspUpAck, messages.MsgTypeAspDownAck:
			return true
		}
	case messages.MsgClassASPTM:
		switch buf[3] {
		case messages.MsgTypeAspActive, messages.MsgTypeAspInactive, messages.MsgTypeAspActiveAck, messages.MsgTypeAspInactiveAck:
			return true
		}
	case messages.MsgClassRKM:
		switch buf[3] {
		case messages.MsgTypeRegistrationRequest, messages.MsgTypeRegistrationResponse, messages.MsgTypeDeregistrationRequest, messages.MsgTypeDeregistrationResponse:
			return true
		}
	}
	return false
}

func (c *Association) writeSignal(m3 messages.M3UA, enforceTrafficScope bool, origin writeOrigin, stopped <-chan struct{}, request *pendingRequest, resolvedDataScope *ASKey, bindings ...queueCongestionBinding) (int, error) {
	return c.writeSignalFrame(m3, nil, enforceTrafficScope, origin, stopped, request, resolvedDataScope, bindings...)
}

func (c *Association) writeSignalFrame(m3 messages.M3UA, buf []byte, enforceTrafficScope bool, origin writeOrigin, stopped <-chan struct{}, request *pendingRequest, resolvedDataScope *ASKey, bindings ...queueCongestionBinding) (int, error) {
	return c.writeSignalFrameObserved(context.Background(), m3, buf, enforceTrafficScope, origin, stopped, request, resolvedDataScope, nil, bindings...)
}

func (c *Association) writeSignalFrameObserved(ctx context.Context, m3 messages.M3UA, buf []byte, enforceTrafficScope bool, origin writeOrigin, stopped <-chan struct{}, request *pendingRequest, resolvedDataScope *ASKey, tracking *aspRequestContext, bindings ...queueCongestionBinding) (n int, err error) {
	if origin == libraryWrite {
		c.controlWritesPending.Add(1)
		defer c.controlWritesPending.Add(-1)
	}
	transportAttempted := false
	profileRefused := false
	defer func() {
		if err != nil && origin == libraryWrite && !transportAttempted {
			err = &controlAdmissionError{error: err, sconProfile: profileRefused}
		}
	}()
	if buf == nil {
		buf, err = marshalSignal(m3)
		if err != nil {
			return 0, err
		}
	}
	n = len(buf)
	// A caller-built DATA is admitted and classified exactly as WriteData's
	// own messages are; only the reported count differs.
	if isPayloadData(buf) {
		transportAttempted = true // DATA carries its own submission outcome.
		return c.writeRawData(m3, buf, n, enforceTrafficScope, resolvedDataScope)
	}
	// RFC 4666 §3.4.4 maps Concerned Destination to a TFC using one
	// unmasked affected DPC, only ASP -> SGP. Inspect the encoded message so
	// typed operations and generic caller-built signals share admission.
	// Parse framing first; check the mapping after existing scope admission.
	var scon *messages.SignallingCongestion
	if isSSNM(buf) && buf[3] == messages.MsgTypeSignallingCongestion {
		decoded, parseErr := messages.Parse(buf)
		if parseErr != nil {
			return 0, parseErr
		}
		scon = decoded.(*messages.SignallingCongestion)
		if len(bindings) == 0 {
			bindings = c.sconPublicationBindings(scon)
		}
	}
	// RFC 4666 §3.4.5 permits exactly one unmasked DUPU destination.
	// Check the encoded message so caller-built headers and serializers use
	// the same send admission as the typed codec.
	if isSSNM(buf) && buf[3] == messages.MsgTypeDestinationUserPartUnavailable {
		decoded, parseErr := messages.Parse(buf)
		if errors.Is(parseErr, params.ErrInvalidValue) {
			return 0, errors.Join(ErrInvalidParameterValue, parseErr)
		}
		if parseErr != nil {
			return 0, parseErr
		}
		d := decoded.(*messages.DestinationUserPartUnavailable)
		if !validDUPUUserCause(d.UserCause.UserIdentity(), d.UserCause.UnavailabilityCause()) {
			return 0, ErrInvalidParameterValue
		}
	}
	trafficScoped := isSSNM(buf)
	if enforceTrafficScope && trafficScoped {
		release, err := c.lockOutboundTrafficScope(buf)
		if err != nil {
			return 0, err
		}
		defer release()
	}
	if scon != nil && scon.ConcernedDestination != nil && (c.role != RoleASP || !singleUnmaskedAffectedPointCode(scon.AffectedPointCode)) {
		return 0, ErrInvalidParameterValue
	}
	if scon != nil {
		if err := c.validateCongestionSCON(scon); err != nil {
			profileRefused = true
			return 0, err
		}
	}

	if c.signalWriter != nil {
		if err := c.validateRKMRegistrationFrame(buf); err != nil {
			return 0, err
		}
		select {
		case <-stopped:
			return 0, nil
		default:
		}
		submission, err := c.beginSCONSubmission(bindings)
		if err != nil {
			return 0, err
		}
		defer c.finishSCONSubmission(submission)
		transportAttempted = true
		if request != nil && request.kind == requestAspActive {
			// A synchronous signalWriter can deliver the peer Ack inline.
			request.activeSubmission.Store(acceptedActive)
		}
		n, err := c.signalWriter(m3)
		if err != nil {
			tracking.observeRelease(c)
		}
		return n, err
	}

	// taken by value to avoid race condition on the stream id. Stream 0 is the
	// template's, and every message that reaches here is a control message:
	// RFC 4666 Section 1.4.7 rule 2 puts the ASPSM, MGMT and RKM classes on
	// stream 0, and rule 3 permits the SSNM and ASPTM classes and BEAT, BEAT
	// Ack and NTFY on any stream. DATA, which rule 1 forbids on stream 0, has
	// already been handled above.
	sctpInfo := *c.sctpInfo

	if origin == libraryWrite {
		var submitted bool
		submitted, err = c.writeControlFrameObserved(ctx, buf, &sctpInfo, stopped, request, tracking, bindings...)
		transportAttempted = submitted
		if !submitted && err == nil {
			return 0, nil
		}
	} else {
		if ctx != nil && ctx.Done() != nil {
			if err = c.sendMu.LockContext(ctx); err != nil {
				if tracking != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					tracking.callerContextError = true
				}
				return 0, err
			}
		} else {
			c.sendMu.Lock()
		}
		// ShutdownContext claims terminating before its first sendMu acquisition.
		// RFC 4666 §4.9(a) withdraws ASPIA, optional DEREG, then ASPDN. A REG
		// that passed entry admission cannot follow a withdrawal on stream 0.
		err = c.validateRKMRegistrationFrame(buf)
		if err == nil {
			err = c.validateIPSPCongestionFrame(buf)
		}
		if err == nil {
			var submission *sconSubmission
			submission, err = c.beginSCONSubmission(bindings)
			if err == nil {
				transportAttempted = true
				options := sctp.SendOptions{Info: &sctpInfo, NoWait: c.applicationWriteDeadline.Load() == nil}
				switch {
				case submission != nil:
					_, err = c.controlSender().SendMsgContext(submission.ctx, buf, options)
					if err != nil {
						tracking.observeRelease(c)
					}
					err = sconSubmissionError(submission, err)
				case ctx != nil && ctx.Done() != nil:
					_, err = c.controlSender().SendMsgContext(ctx, buf, options)
					if err != nil {
						if tracking != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
							tracking.callerContextError = true
						} else {
							tracking.observeRelease(c)
						}
					}
				default:
					_, err = c.controlSender().SendMsg(buf, options)
					if err != nil {
						tracking.observeRelease(c)
					}
				}
				c.finishSCONSubmission(submission)
			}
		}
		c.sendMu.Unlock()
	}
	if err != nil {
		err = fmt.Errorf("failed to write M3UA: %w", err)
		if sctpAssociationFailure(err) {
			// The control writer cannot continue. Let the reader consume
			// SCTP_COMM_LOST/EOF before publishing the terminal cause.
			c.peerRelease.failedWrite(err)
		}
		return 0, err
	}

	// The encoded length, counted once. It used to have the transport write return
	// added to it, which is the same number again.
	return n, nil
}

func (c *Association) lockOutboundTrafficScope(raw []byte) (func(), error) {
	return c.lockOutboundSSNMScope(raw)
}

func (c *Association) lockResolvedOutboundDataScope(routingContext *params.Param) (func(), error) {
	if c.role != RoleSGP && c.role != RoleIPSP {
		return func() {}, nil
	}
	var routingContexts []uint32
	if routingContext != nil {
		routingContexts = routingContext.RoutingContexts()
	}
	releaseApplicationServers, err := c.lockOutboundApplicationServers(routingContexts)
	if err != nil {
		if c.State() != StateASPActive {
			return nil, ErrNotEstablished
		}
		return nil, err
	}
	if c.role == RoleSGP && routingContext != nil {
		return releaseApplicationServers, nil
	}

	c.unscopedDeliveryMu.Lock()
	release := func() {
		c.unscopedDeliveryMu.Unlock()
		releaseApplicationServers()
	}
	if c.State() != StateASPActive {
		release()
		return nil, ErrNotEstablished
	}
	if c.role == RoleIPSP && routingContext != nil {
		for _, rtCtx := range routingContexts {
			if !c.outboundRoutingContextActive(rtCtx) {
				release()
				return nil, ErrRoutingContextNotActive
			}
		}
	}
	return release, nil
}

func (c *Association) quiesceUnscopedTraffic() {
	if c == nil || (c.role != RoleSGP && c.role != RoleIPSP) {
		return
	}
	waitForTrafficBarrier(&c.unscopedDeliveryMu)
}

func (c *Association) quiesceLocalIPSPSSNMTraffic() {
	if c == nil || !c.isIPSPDoubleExchange() {
		return
	}
	waitForTrafficBarrier(&c.localIPSPSSNMDeliveryMu)
}

func (c *Association) lockOutboundSSNMScope(raw []byte) (func(), error) {
	decoded, err := messages.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid SSNM: %w", err)
	}
	if c.role == RoleIPSP {
		if _, ok := decoded.(*messages.SignallingCongestion); !ok {
			return nil, ErrUnsupportedRole
		}
	}
	routingContext, known := ssnmRoutingContext(decoded)
	if !known {
		return func() {}, nil
	}
	// A peer's SCON reports its own M3UA or ASP congestion (RFC 4666 Section
	// 3.4.4), so it travels against the DATA direction the Section 5.6.2
	// exchange established; Double Exchange validates it against the
	// local-directed flow.
	localScope := c.isIPSPDoubleExchange()
	configuredNetworkAppearance, allNetworkAppearances, err := c.resolveNetworkAppearanceScope(routingContext, localScope)
	if err != nil {
		return nil, err
	}
	if err := validateOutboundNetworkAppearanceAgainst(
		ssnmNetworkAppearance(decoded),
		configuredNetworkAppearance,
		allNetworkAppearances,
	); err != nil {
		return nil, err
	}
	return c.lockOutboundSSNMContexts(routingContext)
}

// lockOutboundSSNMContexts keeps the live-state and delivery barriers separate
// from configured Network Appearance validation. An overflow report echoes an
// already validated inbound NA rather than replacing it with an outbound NA.
func (c *Association) lockOutboundSSNMContexts(routingContext *params.Param) (func(), error) {
	if err := c.validateOutboundSSNMRoutingContext(routingContext); err != nil {
		return nil, err
	}

	var routingContexts []uint32
	if routingContext != nil {
		routingContexts = routingContext.RoutingContexts()
	} else {
		routingContexts = c.configuredLocalRoutingContexts()
	}
	if len(routingContexts) == 0 {
		state := c.State()
		if c.isIPSPDoubleExchange() {
			state = c.localIPSPStateValue()
		}
		if state != StateASPActive {
			return nil, ErrNotEstablished
		}
		if c.role == RoleSGP && c.cfg != nil &&
			len(asConfigRoutingContexts(c.cfg.ApplicationServers)) > 0 {
			return nil, ErrNoConfiguredAS
		}
		if c.role == RoleSGP {
			return c.lockResolvedOutboundDataScope(nil)
		}
		if c.role == RoleIPSP {
			if c.isIPSPDoubleExchange() {
				return c.lockResolvedOutboundIPSPSSNMScope(nil)
			}
			return c.lockResolvedOutboundDataScope(nil)
		}
		return func() {}, nil
	}
	if c.isIPSPDoubleExchange() {
		return c.lockResolvedOutboundIPSPSSNMScope(params.NewRoutingContext(routingContexts...))
	}
	for _, rtCtx := range routingContexts {
		if _, err := c.routingContextFor(rtCtx); err != nil {
			return nil, err
		}
	}
	if c.role == RoleIPSP {
		return c.lockResolvedOutboundDataScope(params.NewRoutingContext(routingContexts...))
	}
	return c.lockOutboundApplicationServers(routingContexts)
}

// validateIPSPCongestionFrame rechecks the local-directed scope after the
// writer wait. Typed, raw and overflow SCON use the same live admission rule
// (RFC 4666 Sections 4.3.1 and 5.6.2).
func (c *Association) validateIPSPCongestionFrame(raw []byte) error {
	if c.role != RoleIPSP || !isSSNM(raw) || raw[3] != messages.MsgTypeSignallingCongestion {
		return nil
	}
	message, err := messages.Parse(raw)
	if err != nil {
		return err
	}
	rc, _ := ssnmRoutingContext(message)
	return c.outboundSCONScopeActive(rc)
}

func (c *Association) outboundSCONScopeActive(routingContext *params.Param) error {
	// State entry can hold muState while waiting for sendMu. A writer must
	// decline optional SCON during that transition instead of reversing order.
	if !c.muState.TryRLock() {
		return ErrNotEstablished
	}
	state := c.state
	if c.isIPSPDoubleExchange() {
		state = c.localIPSPState
	}
	c.muState.RUnlock()
	if state != StateASPActive {
		return ErrNotEstablished
	}
	if err := c.validateOutboundSSNMRoutingContext(routingContext); err != nil {
		return err
	}
	contexts := c.configuredLocalRoutingContexts()
	if routingContext != nil {
		contexts = routingContext.RoutingContexts()
	}
	for _, rc := range contexts {
		active := c.outboundRoutingContextActive(rc)
		if c.isIPSPDoubleExchange() {
			active = c.routingContextAcked(rc) && !c.routingContextOverridden(rc)
		}
		if !active {
			return ErrRoutingContextNotActive
		}
	}
	return nil
}

func (c *Association) validateOutboundSSNMRoutingContext(routingContext *params.Param) error {
	configured := c.configuredRoutingContexts()
	if c.isIPSPDoubleExchange() {
		configured = c.configuredLocalRoutingContexts()
	}
	if err := validateRoutingContextAgainst(routingContext, configured); err != nil {
		return err
	}
	if routingContext == nil && len(configured) > 1 {
		return ErrMissingRoutingContext
	}
	return nil
}

func (c *Association) lockResolvedOutboundIPSPSSNMScope(routingContext *params.Param) (func(), error) {
	c.localIPSPSSNMDeliveryMu.Lock()
	if c.localIPSPStateValue() != StateASPActive {
		c.localIPSPSSNMDeliveryMu.Unlock()
		return nil, ErrNotEstablished
	}
	if routingContext != nil {
		for _, rtCtx := range routingContext.RoutingContexts() {
			if !c.routingContextAcked(rtCtx) || c.routingContextOverridden(rtCtx) {
				c.localIPSPSSNMDeliveryMu.Unlock()
				return nil, ErrRoutingContextNotActive
			}
		}
	}
	return c.localIPSPSSNMDeliveryMu.Unlock, nil
}

func ssnmNetworkAppearance(message messages.M3UA) *params.Param {
	switch message := message.(type) {
	case *messages.DestinationUnavailable:
		return message.NetworkAppearance
	case *messages.DestinationAvailable:
		return message.NetworkAppearance
	case *messages.DestinationStateAudit:
		return message.NetworkAppearance
	case *messages.SignallingCongestion:
		return message.NetworkAppearance
	case *messages.DestinationUserPartUnavailable:
		return message.NetworkAppearance
	case *messages.DestinationRestricted:
		return message.NetworkAppearance
	default:
		return nil
	}
}

func validateOutboundNetworkAppearanceAgainst(networkAppearance, configured *params.Param, allNetworkAppearances bool) error {
	if networkAppearance == nil {
		return nil
	}
	if networkAppearance.Tag != params.NetworkAppearance || len(networkAppearance.Data) != 4 {
		return ErrInvalidNetworkAppearance
	}
	if allNetworkAppearances {
		return nil
	}
	if configured == nil || configured.Tag != params.NetworkAppearance ||
		len(configured.Data) != 4 ||
		configured.NetworkAppearance() != networkAppearance.NetworkAppearance() {
		return NewInvalidNetworkAppearanceError(networkAppearance.NetworkAppearance())
	}
	return nil
}

func ssnmRoutingContext(message messages.M3UA) (*params.Param, bool) {
	switch message := message.(type) {
	case *messages.DestinationUnavailable:
		return message.RoutingContext, true
	case *messages.DestinationAvailable:
		return message.RoutingContext, true
	case *messages.DestinationStateAudit:
		return message.RoutingContext, true
	case *messages.SignallingCongestion:
		return message.RoutingContext, true
	case *messages.DestinationUserPartUnavailable:
		return message.RoutingContext, true
	case *messages.DestinationRestricted:
		return message.RoutingContext, true
	default:
		return nil, false
	}
}

// lockOutboundApplicationServers admits direct traffic only while every named
// Application Server is AS-ACTIVE. An AS "becomes AS-ACTIVE right after n ASPs
// reach the ASP-ACTIVE state during the startup phase" (RFC 4666 Section
// 4.3.2), and Association writes must honor that same aggregate state as
// Endpoint distribution does.
func (c *Association) lockOutboundApplicationServers(routingContexts []uint32) (func(), error) {
	if (c.role != RoleSGP && c.role != RoleIPSP) || c.as == nil {
		return func() {}, nil
	}

	ordered := c.asKeysForRoutingContexts(routingContexts)
	if len(routingContexts) == 0 {
		ordered = c.configuredASKeys()
	}
	if len(ordered) == 0 {
		return func() {}, nil
	}
	sort.Slice(ordered, func(i, j int) bool { return compareASKey(ordered[i], ordered[j]) < 0 })

	applicationServers := make([]*applicationServer, 0, len(ordered))
	for _, key := range ordered {
		applicationServer, ok := c.as.lookup(key)
		if !ok {
			return nil, ErrRoutingContextNotActive
		}
		applicationServers = append(applicationServers, applicationServer)
	}
	for _, applicationServer := range applicationServers {
		applicationServer.deliveryMu.Lock()
	}
	unlock := func() {
		for index := len(applicationServers) - 1; index >= 0; index-- {
			applicationServers[index].deliveryMu.Unlock()
		}
	}
	for index, applicationServer := range applicationServers {
		applicationServer.mu.Lock()
		closed := applicationServer.closed
		applicationServerActive := applicationServer.state == ASActive
		associationActive := applicationServer.asps[c] == StateASPActive
		applicationServer.mu.Unlock()
		if closed {
			unlock()
			return nil, ErrAssociationClosed
		}
		if !associationActive || !c.activeForASKey(ordered[index]) {
			unlock()
			return nil, ErrRoutingContextNotActive
		}
		if !applicationServerActive {
			unlock()
			return nil, ErrNoActiveASP
		}
	}
	return unlock, nil
}

// enqueueNotify preserves Notify order per association without letting one peer
// that stopped reading block another association's state transition or Close.
func (c *Association) enqueueNotify(notification *messages.Notify) {
	if c == nil || notification == nil {
		return
	}
	_ = c.writeMandatoryControls([]messages.M3UA{notification}, true, false)
}

func (c *Association) enqueueNotifyToAvailablePeer(notification *messages.Notify) {
	if c == nil || notification == nil {
		return
	}
	c.muState.RLock()
	if c.state == StateASPDown {
		c.muState.RUnlock()
		return
	}
	c.enqueueNotify(notification)
	c.muState.RUnlock()
}

func (c *Association) writeNotifications() {
	for {
		select {
		case <-c.done:
			return
		case control := <-c.notificationQueue:
			writeErr := c.writeMandatoryControl(control, true)
			if control.result != nil {
				control.result <- writeErr
			}
			if writeErr != nil {
				var refusal *controlAdmissionError
				if errors.As(writeErr, &refusal) {
					if control.result == nil {
						logf("m3ua: local control publication not sent: %v", writeErr)
					}
					continue
				}
				_ = c.closeWith(writeErr)
				return
			}
		}
	}
}

// controlAdmissionError distinguishes a local, known-not-sent control refusal
// from a transport failure. In particular, one target's congestion profile
// must not turn an Endpoint publication refusal into association teardown.
type controlAdmissionError struct {
	error
	sconProfile bool
}

func (e *controlAdmissionError) Unwrap() error { return e.error }

// isPayloadData classifies from the bytes that will actually be written, not
// from interface methods a custom M3UA value could make disagree with its
// encoded header. DATA follows the SLS in its own Protocol Data, so mixing
// WriteData and WriteSignal cannot split one sequenced traffic flow across SCTP
// streams.
func isPayloadData(raw []byte) bool {
	return len(raw) >= 4 && raw[2] == messages.MsgClassTransfer &&
		raw[3] == messages.MsgTypePayloadData
}

func isSSNM(raw []byte) bool {
	return len(raw) >= 4 && raw[2] == messages.MsgClassSSNM
}

// Close closes this one M3UA association and nothing else.
//
// It is the innermost of three ownership scopes. Close releases this
// association's SCTP association and its goroutines, and deregisters it from
// the Listener that accepted it and from the Endpoint that owns it; the
// Listener keeps listening, the Endpoint keeps running, and sibling
// associations keep carrying traffic. Listener.Close closes the associations
// that Listener accepted, and Endpoint.Close closes every Listener and
// Association the Endpoint owns.
//
// Closing one association is still visible to its peers through M3UA, because
// an ASP leaving an Application Server is an AS state change: the remaining
// ASPs may receive a Notify and the AS may change state. That is RFC 4666
// Section 4.3.2 behaviour, not teardown reaching sideways.
//
// Close releases SCTP without sending ASP Inactive or ASP Down, which is RFC
// 4666 Section 4.9 option (b). ShutdownContext is option (a). Abort releases
// SCTP with an ABORT rather than a SHUTDOWN.
//
// Err then reports ErrAssociationClosed, unless the association had already
// ended for some other reason, in which case that reason is kept. Close is
// idempotent; only the first call performs the teardown and reports its error,
// and later calls return nil.
func (c *Association) Close() error {
	return c.closeWith(ErrAssociationClosed)
}

// Abort ends this one association abortively, then releases it exactly as
// Close does.
//
// Close and ShutdownContext end in the SCTP SHUTDOWN procedure (RFC 9260
// Section 9.2), the one release both options of RFC 4666 Section 4.9 name:
// the peer acknowledges what is outstanding and its SCTP layer reports
// SHUTDOWN_COMPLETE. Abort invokes the SCTP ABORT primitive instead (RFC 9260
// Section 11.1.4), for an association that has to go at once -- a misbehaving
// peer, or one that is not completing the shutdown. A single ABORT chunk is
// sent, carrying the User-Initiated Abort error cause (RFC 9260 Section 9.1),
// and whatever either end still had queued is discarded rather than delivered
// (RFC 9260 Section 9). Abort does not wait for the peer. The peer's SCTP
// layer reports COMMUNICATION LOST (RFC 9260 Section 11.2.5; SCTP_COMM_LOST in
// RFC 6458 Section 6.1.1), never SHUTDOWN_COMPLETE, and a go-m3ua peer then
// ends with an Err matching ErrSCTPNotAlive on Linux 5.0 or later, where
// association events are required when Dial or Listen creates the socket.
//
// Like Close, Abort sends no ASP Inactive or ASP Down. It is neither of the
// Section 4.9 options but the transport loss every M3UA peer already handles,
// and the peer's M3UA treats it as it treats the end of a SHUTDOWN. RFC 4666
// Section 4.3.3 moves the ASP to ASP-DOWN on SCTP-COMMUNICATION_DOWN and, at
// an ASP, pauses the affected SS7 destinations with MTP-PAUSE; Section 4.3.1
// counts COMMUNICATION_LOST as SCTP CDI at an SGP exactly as it counts
// SHUTDOWN_COMPLETE; and Section 4.2 reports both releases to the peer's Layer
// Management as M-SCTP_RELEASE.
//
// Locally Abort is Close. The association's goroutines and pending operations
// end, its state goes to ASP-DOWN, StateChanges and ManagementIndications
// report the release and then close, and it is deregistered from its Listener
// and its Endpoint. Only the recorded cause differs: Err then reports
// ErrAssociationAborted, which matches ErrAssociationClosed, and the
// ManagementSCTPRelease indication carries it as Cause and in its Description,
// so Layer Management can tell an abortive release from a graceful one. An
// association that had already ended for some other reason keeps that reason.
//
// Abort and Close share one teardown with every other way the association can
// end, so only the first performs it and reports its error, and later calls
// return nil. An Abort during ShutdownContext's ASP Inactive or ASP Down
// exchange takes that teardown, and ShutdownContext stops waiting. An Abort
// that finds Close waiting for SHUTDOWN asks Conn.Abort to send ABORT at
// once; the waiting Close then finishes. The first teardown's recorded cause
// remains in Err and ManagementIndications (RFC 9260 Sections 9.1, 11.1.4).
//
// Neither Listener.Close nor Endpoint.Close calls it. An application that wants
// every association aborted calls Abort on each before closing their owner.
func (c *Association) Abort() error {
	// A concurrent Close may already own closeOnce and be waiting for SCTP's
	// SHUTDOWN. Its Conn.Abort must run concurrently to overtake that wait.
	// RFC 9260 Sections 9.1 and 11.1.4; RFC 6458 Section 4.1.7.
	if c.sctpConn != nil {
		go c.abortGracefulRelease()
	}
	_, err := c.endWith(ErrAssociationAborted, true)
	return err
}

// abortGracefulRelease interrupts the SCTP handshake without replacing
// the cause already selected by closeOnce (RFC 9260 §§9.1, 9.2, 11.1.4).
func (c *Association) abortGracefulRelease() {
	<-c.done
	if c.closingAbortive.Load() {
		return
	}
	select {
	case <-c.gracefulReleaseStarted:
	case <-c.releaseCompleted:
		return
	}
	select {
	case <-c.releaseCompleted:
		return
	default:
	}
	c.abortOvertakeOnce.Do(func() {
		c.abortOvertakeStarted.Store(true)
		_ = c.abortTransport()
	})
}

// Done returns a channel closed when the association ends, for whatever reason.
//
// It follows context.Context's shape: select on Done, then ask Err what
// happened. Without it the only way to notice an association had gone was to
// poll State until it read ASP-DOWN, or to wait for a Read or Write to start
// failing — neither of which says why.
//
// Done marks the start of the teardown, not its end. When it closes, Err
// already records the cause and State and IPSPState report ASP-DOWN. Every
// operation waiting on the association stops at once, and no message still
// being handled can move the state. The SCTP release follows, then StateChanges
// reports the final transition. Both indication channels close only after the
// affected destinations have been paused; ManagementIndications reports the
// release before closing. Admitted ASP callers retain management delivery until
// their deferred failure reports finish; teardown does not wait for them.
// A failed control send can await the receive-side SCTP end before this
// publication; Err describes how the terminal cause is selected.
func (c *Association) Done() <-chan struct{} {
	return c.done
}

// Err reports why the association ended, or nil while it is still up.
//
// It distinguishes the cases an application has to tell apart:
// ErrAssociationClosed for its own shutdown (ErrAssociationAborted, which
// matches it, when that was Abort), ErrHeartbeatExpired for an expired M3UA
// T(beat), a context error for a cancelled owner, and the underlying read or
// protocol error otherwise. Read and Write report ErrNotEstablished for all of
// them.
//
// A received peer ABORT matches ErrSCTPNotAlive and retains the cause the kernel
// supplies; a graceful peer release matches io.EOF. If a control write notices
// transport loss first, its write error is returned to that caller. The
// association consumes the reader's SCTP end indication before publishing the
// terminal cause. Err remains nonblocking. The cause is final when Done closes,
// including in the SCTP release indication (RFC 6458 §6.1.1;
// RFC 9260 §§9.1, 11.2.5). An explicit local close or owner cancellation can
// still end the association before that indication arrives.
func (c *Association) Err() error {
	if v := c.closeErr.Load(); v != nil {
		if err, ok := v.(error); ok {
			return err
		}
	}
	return nil
}

// closeWith closes the association, recording cause as the reason.
func (c *Association) closeWith(cause error) error {
	_, err := c.endWith(cause, false)
	return err
}

// endWith is the one teardown every end of the association runs, recording
// cause as the reason. abortive releases SCTP with ABORT rather than SHUTDOWN
// and changes nothing else; see Abort. ended reports whether this call
// performed the teardown, rather than finding it already done or waiting out
// another's, and err is the transport release's error if it did.
func (c *Association) endWith(cause error, abortive bool) (ended bool, err error) {
	return c.endWithRequestCause(cause, abortive, false)
}

// endWithRequestCause records the request cause only inside the winning teardown.
// The caller reaches orderly release only after the baseline checks succeed;
// this function receives values and never calls a context method under closeOnce.
func (c *Association) endWithRequestCause(cause error, abortive bool, orderly bool) (ended bool, err error) {
	if !localEndCause(cause) {
		var waitForReader bool
		cause, waitForReader = c.peerRelease.endCause(cause)
		if waitForReader {
			select {
			case <-c.done:
				// An earlier teardown already committed its cause. Join it
				// even if a later write also noticed transport loss.
				cause = c.Err()
			default:
				return false, nil
			}
		}
	}
	c.closeOnce.Do(func() {
		ended = true
		if orderly {
			c.orderlyRelease.Store(true)
		}
		c.closingAbortive.Store(abortive)
		if cause != nil {
			c.closeErr.Store(cause)
		}
		// Publish the terminal state through State and IPSPState without taking
		// muState or aspTransferMu. A control entry action can hold muState
		// while a writer waits for Done or transport release, so acquiring it
		// here would deadlock teardown. The locked bookkeeping and final
		// indications remain after release (RFC 4666 Sections 4.3.1 and 4.3.3).
		// Serialize the start of teardown with state-history delivery. Neither
		// path waits for a subscriber; muStateEvent never acquires muState.
		c.muStateEvent.Lock()
		c.closeMTPStatusDone()
		c.retireQueueCongestionLifetimes(nil)
		c.muStateEvent.Unlock()
		// Retransmitters check done before each resend, and are cancelled here
		// as well so none starts another. stopAllTAck does not take the retry
		// lock. A retry waiting for sendMu rechecks its stop signal there;
		// a transport call already entered can finish or be interrupted by
		// the release below.
		c.stopAllTAck()
		if abortive {
			err = c.abortTransport()
		} else {
			close(c.gracefulReleaseStarted)
			err = c.closeTransport()
		}
		close(c.releaseCompleted)
		unlockTransfer := c.lockASPTransferMutation()
		c.muState.Lock()
		previousState := c.state
		c.state = StateASPDown
		c.mtpStatusActive.Store(false)
		c.localIPSPState = StateASPDown
		c.appliedState = StateASPDown
		c.muState.Unlock()
		unlockTransfer()
		if c.isIPSPDoubleExchange() {
			c.muAckedRCs.Lock()
			c.ackedRCs = nil
			c.ackedRCsScoped = true
			c.ackedContextlessAS = false
			c.activeRCs = nil
			c.activeRCsScoped = true
			c.activeScopeInitialized = true
			c.contextlessASActive = false
			c.inactiveDynamicRCs = nil
			c.overriddenRCs = nil
			c.muAckedRCs.Unlock()
		}
		c.notifyASPRouteStateChanged()
		c.muState.Lock()
		if previousState != StateASPDown {
			c.recordStateChange(StateASPDown)
		}
		// Preserve every earlier commit before the final DOWN, even if the
		// monitor exited without processing its publication. Release and route
		// reconciliation precede these indications, as on the ordinary path.
		c.flushStateChanges(true)
		c.muState.Unlock()
		c.pauseDestinations()
		// Ends any range over StateChanges(); see closeStateChanges.
		c.closeStateChanges()
		c.notifyManagement(&ManagementIndication{
			Kind:        ManagementSCTPRelease,
			ASKeys:      endpointASPStatusKeys(c),
			Cause:       cause,
			Description: causeDescription(cause),
		})
		// Ends any range over ManagementIndications().
		c.closeManagement()
		if c.listener != nil {
			c.listener.forget(c)
		}
		if c.endpoint != nil {
			c.endpoint.forgetAssociation(c)
		}
		if c.asReservation != nil {
			c.asReservation.rollback()
		}
	})
	return ended, err
}

func (c *Association) closeTransport() error {
	// Release bypasses sendMu: a parked send owns that gate, and closing the
	// transport must be able to wake it. go-sctp's release and SCTP shutdown
	// paths do not acquire its send mutex. Abort must bypass the gate too.
	if c.transportCloser != nil {
		return c.transportCloser()
	}
	if c.sctpConn != nil {
		err := c.sctpConn.Close()
		// An Abort may win the narrow interval between this teardown's
		// release signal and Conn.Close. Conn.Close then sees an already
		// released descriptor, although that release was our own Abort.
		if errors.Is(err, net.ErrClosed) && c.abortOvertakeStarted.Load() {
			return nil
		}
		return err
	}
	return nil
}

// abortTransport is closeTransport through the SCTP ABORT primitive. The
// dependency sets SO_LINGER to zero before close(2), which RFC 6458 Section
// 8.1.4 defines as that primitive. It also wakes a reader parked in recvmsg
// first, which matters here because this package's reader always is: a parked
// reader holds the file open, and the close, and with it the ABORT, would wait
// for that reader.
func (c *Association) abortTransport() error {
	if c.transportAborter != nil {
		return c.transportAborter()
	}
	if c.sctpConn != nil {
		return c.sctpConn.Abort()
	}
	return nil
}

// LocalAddr returns a snapshot of all local SCTP addresses as an *sctp.Addr.
// AssociationStatus.LocalAddrs queries the live address list.
func (c *Association) LocalAddr() net.Addr {
	return c.sctpConn.LocalAddr()
}

// RemoteAddr returns a snapshot of all peer SCTP addresses as an *sctp.Addr.
// It does not follow peer ASCONF changes; AssociationStatus.Paths queries live paths.
func (c *Association) RemoteAddr() net.Addr {
	return c.sctpConn.RemoteAddr()
}

// SetDeadline sets the read and write deadlines associated. The write half has
// the consequences documented on SetWriteDeadline.
func (c *Association) SetDeadline(t time.Time) error {
	c.setReadDeadline(t)
	return c.SetWriteDeadline(t)
}

// SetReadDeadline sets the deadline for future ReadData calls.
// A zero time removes it. An expired deadline makes those calls return
// os.ErrDeadlineExceeded, which reports Timeout() true, and leaves the
// association usable so the caller can read again.
//
// The deadline is kept here rather than pushed down to the SCTP socket. The only
// reader of that socket is this package's own receive loop, which is meant to
// wait indefinitely for the peer; a deadline reaching it did not bound the
// caller's read at all and instead expired the receive loop, whose error path
// closes the association. Setting a read deadline on an idle, healthy,
// ASP-ACTIVE association therefore tore it down, took the state to ASP-DOWN,
// and turned every subsequent read and write into ErrNotEstablished. A read
// timeout is recoverable; losing the association is not.
func (c *Association) SetReadDeadline(t time.Time) error {
	c.setReadDeadline(t)
	return nil
}

// setReadDeadline stores the deadline as Unix nanoseconds, with zero meaning
// none. time.Time has no atomic form, and a mutex here would be taken on every
// read of an association carrying traffic.
func (c *Association) setReadDeadline(t time.Time) {
	if t.IsZero() {
		c.readDeadline.Store(0)
		return
	}
	c.readDeadline.Store(t.UnixNano())
}

// readTimeout returns a channel that fires when the read deadline expires, and
// whether the deadline has already passed. A nil channel blocks forever, which
// is what "no deadline" means to a select.
func (c *Association) readTimeout() (<-chan time.Time, func(), bool) {
	d := c.readDeadline.Load()
	if d == 0 {
		return nil, func() {}, false
	}
	remaining := time.Until(time.Unix(0, d))
	if remaining <= 0 {
		return nil, func() {}, true
	}
	timer := time.NewTimer(remaining)
	return timer.C, func() { timer.Stop() }, false
}

// SetWriteDeadline sets the deadline for future WriteData, WriteDataContext
// and WriteSignal calls.
// A zero time removes it.
//
// The deadline belongs to the SCTP socket, so it also governs the messages the
// library sends on its own behalf. While one is in force, such a message waits
// for send-buffer space only until the deadline, not for
// AssociationConfig.ControlWriteTimeout, and if the deadline passes while it is
// waiting the association is closed with an error matching
// os.ErrDeadlineExceeded rather than ErrControlWriteTimeout: the message could
// not be sent, and nothing can wait beyond a deadline the socket enforces.
func (c *Association) SetWriteDeadline(t time.Time) error {
	c.writeDeadlineMu.Lock()
	defer c.writeDeadlineMu.Unlock()
	if err := c.sctpConn.SetWriteDeadline(t); err != nil {
		return err
	}
	var deadline *time.Time
	if !t.IsZero() {
		deadline = &t
	}
	c.applicationWriteDeadline.Store(deadline)
	return nil
}

// State returns the current RFC 4666 ASP/IPSP state of the Association. For
// IPSP Double Exchange it is the remote IPSP state governing TrafficToPeer;
// IPSPState returns both independent directions. Once Done closes it reports
// ASP-DOWN, including while the transport is being released (RFC 4666
// Sections 4.3.1 and 4.3.3).
func (c *Association) State() State {
	select {
	case <-c.done:
		return StateASPDown
	default:
	}
	c.muState.RLock()
	defer c.muState.RUnlock()
	select {
	case <-c.done:
		return StateASPDown
	default:
	}
	return c.state
}

// ID returns the immutable identity assigned by the owning Endpoint.
//
// Zero means the Association has not been admitted to an Endpoint. The value
// is local to one Endpoint lifetime and is unrelated to the kernel SCTP
// association identifier.
func (c *Association) ID() AssociationID {
	if c == nil {
		return 0
	}
	return AssociationID(c.managementID.Load())
}

// StreamID returns the outbound SCTP stream template. Association writes copy
// this template before selecting a message-specific stream; received stream
// identifiers are validated internally and are not exposed by this method.
func (c *Association) StreamID() uint16 {
	return c.sctpInfo.Stream
}

// PeerASPIdentifier returns the ASP Identifier the peer supplied in ASP Up.
// The boolean is false when the peer omitted the optional parameter.
func (c *Association) PeerASPIdentifier() (uint32, bool) {
	c.muPeerASPIdentifier.RLock()
	defer c.muPeerASPIdentifier.RUnlock()
	if c.peerASPIdentifier == nil {
		return 0, false
	}
	return c.peerASPIdentifier.AspIdentifier(), true
}

// configuredRoutingContexts returns the traffic flows this association is
// configured to carry. At an SGP that is the immutable per-peer authorization
// resolved at ASP Up, not the Listener's aggregate inventory.
func (c *Association) configuredRoutingContexts() []uint32 {
	return appendRoutingContexts(c.staticallyConfiguredRoutingContexts(), c.dynamicRoutingContexts(false))
}

// dataRoutingContextScope answers DATA's membership and dedicated-flow
// questions without materializing a management list. RFC 4666 Section 3.3.1
// needs only zero, one, or multiple distinct Routing Contexts, so count is
// capped at two. Comparing against the first value also handles overlapping
// static/dynamic scopes and repeated declarations without a deduplication map.
// Authorization is read under its publication lock; no internal slice escapes.
// RFC 4666 Section 5.6.2 keeps IPSP Double Exchange's local scope independent.
func (c *Association) dataRoutingContextScope(rtCtx uint32) (count int, single uint32, carries bool) {
	if c == nil {
		return
	}
	include := func(value uint32) {
		if value == rtCtx {
			carries = true
		}
		if count == 0 {
			single, count = value, 1
		} else if value != single {
			count = 2
		}
	}
	local := c.isIPSPDoubleExchange()
	authorized := false
	if c.role == RoleSGP {
		c.muAuthorizedRCs.RLock()
		if c.authorizationResolved {
			authorized = true
			for _, value := range c.authorizedRCs {
				include(value)
			}
		}
		c.muAuthorizedRCs.RUnlock()
	}
	if !authorized {
		servers := c.applicationServerInventory(local)
		for index := range servers {
			if servers[index].ASKey.RoutingContextSet {
				include(servers[index].ASKey.RoutingContext)
			}
		}
	}
	c.muDynamicASKeys.RLock()
	dynamic := c.dynamicPeerASKeys
	if local {
		dynamic = c.dynamicLocalASKeys
	}
	// The usual DATA path has no dynamically registered scopes. The static
	// snapshot already answered both questions; there is no list to combine.
	if len(dynamic) == 0 {
		c.muDynamicASKeys.RUnlock()
		return
	}
	for value := range dynamic {
		include(value)
	}
	c.muDynamicASKeys.RUnlock()
	return
}

func (c *Association) staticallyConfiguredRoutingContexts() []uint32 {
	if c == nil {
		return nil
	}
	if c.role == RoleSGP {
		c.muAuthorizedRCs.RLock()
		if c.authorizationResolved {
			configured := append([]uint32(nil), c.authorizedRCs...)
			c.muAuthorizedRCs.RUnlock()
			return configured
		}
		c.muAuthorizedRCs.RUnlock()
	}
	return asConfigRoutingContexts(c.applicationServerInventory(false))
}

func (c *Association) configuredLocalRoutingContexts() []uint32 {
	if c == nil {
		return nil
	}
	if c.isIPSPDoubleExchange() {
		return appendRoutingContexts(
			asConfigRoutingContexts(c.applicationServerInventory(true)),
			c.dynamicRoutingContexts(true),
		)
	}
	return c.configuredRoutingContexts()
}

func (c *Association) configuredRoutingContextParam() *params.Param {
	configured := c.configuredRoutingContexts()
	if len(configured) == 0 {
		return nil
	}
	return params.NewRoutingContext(configured...)
}

func (c *Association) configuredLocalRoutingContextParam() *params.Param {
	configured := c.configuredLocalRoutingContexts()
	if len(configured) == 0 {
		return nil
	}
	return params.NewRoutingContext(configured...)
}

func (c *Association) configuredASKeys() []ASKey {
	if c == nil {
		return nil
	}
	if c.hasExplicitlyEmptyASPAuthorization() && len(c.dynamicRoutingContexts(false)) == 0 {
		return nil
	}
	if c.isIPSPDoubleExchange() && !c.hasPeerIPSPTrafficDirection() {
		return nil
	}
	routingContexts := c.configuredRoutingContexts()
	keys := c.asKeysForRoutingContexts(routingContexts)
	if len(routingContexts) > 0 && c.hasStaticallyConfiguredContextlessAS() {
		// RFC 4666 Sections 4.4.1 and 4.3.4.3 add the dynamically registered
		// AS to this Association; they do not replace its configured AS.
		keys = append([]ASKey{c.contextlessASKey(false)}, keys...)
	}
	return uniqueASKeys(keys)
}

// configuredASKeysContain reports whether key is one of configuredASKeys()
// without building that slice. Route selection and status projection ask it
// for every candidate Association of every lookup, so it must not allocate.
//
// It mirrors configuredASKeys: every dynamically registered scope is carried;
// a statically configured Routing Context is carried under its dynamic scope
// when one was registered for it and under its configured scope otherwise;
// and the contextless Application Server is carried when no Routing Context is
// configured at all, or when only dynamic ones are and the static
// configuration is contextless.
func (c *Association) configuredASKeysContain(key ASKey) bool {
	if c == nil || c.isIPSPDoubleExchange() && !c.hasPeerIPSPTrafficDirection() {
		return false
	}
	c.muDynamicASKeys.RLock()
	dynamicCount := len(c.dynamicPeerASKeys)
	dynamicMatch := false
	for _, dynamic := range c.dynamicPeerASKeys {
		if dynamic == key {
			dynamicMatch = true
			break
		}
	}
	staticOverridden := false
	if key.RoutingContextSet {
		_, staticOverridden = c.dynamicPeerASKeys[key.RoutingContext]
	}
	c.muDynamicASKeys.RUnlock()
	if dynamicMatch {
		return true
	}

	explicitlyEmpty, staticCount, staticCarries := c.staticRoutingContextMembership(key)
	if explicitlyEmpty && dynamicCount == 0 {
		return false
	}
	if staticCarries && !staticOverridden && c.staticASKeyForRoutingContext(key.RoutingContext, false) == key {
		return true
	}
	if staticCount != 0 || explicitlyEmpty {
		return false
	}
	return key == c.contextlessASKey(false)
}

// staticRoutingContextMembership reports, without allocating, what
// staticallyConfiguredRoutingContexts and hasExplicitlyEmptyASPAuthorization
// would: whether the resolved authorization is explicitly empty, how many
// static Routing Contexts there are, and whether key's Routing Context is one
// of them.
func (c *Association) staticRoutingContextMembership(key ASKey) (explicitlyEmpty bool, count int, carries bool) {
	c.muAuthorizedRCs.RLock()
	explicitlyEmpty = c.authorizationResolved && c.authorizationExplicit && len(c.authorizedRCs) == 0
	if c.role == RoleSGP && c.authorizationResolved {
		count = len(c.authorizedRCs)
		if key.RoutingContextSet {
			for _, routingContext := range c.authorizedRCs {
				if routingContext == key.RoutingContext {
					carries = true
					break
				}
			}
		}
		c.muAuthorizedRCs.RUnlock()
		return explicitlyEmpty, count, carries
	}
	c.muAuthorizedRCs.RUnlock()
	servers := c.applicationServerInventory(false)
	for index := range servers {
		if servers[index].ASKey.RoutingContextSet {
			count++
			if key.RoutingContextSet && servers[index].ASKey.RoutingContext == key.RoutingContext {
				carries = true
			}
		}
	}
	return explicitlyEmpty, count, carries
}

func (c *Association) staticallyConfiguredASKeys() []ASKey {
	if c == nil {
		return nil
	}
	routingContexts := c.staticallyConfiguredRoutingContexts()
	if len(routingContexts) == 0 {
		return nil
	}
	keys := make([]ASKey, 0, len(routingContexts))
	seen := make(map[uint32]struct{}, len(routingContexts))
	for _, routingContext := range routingContexts {
		if _, duplicate := seen[routingContext]; duplicate {
			continue
		}
		seen[routingContext] = struct{}{}
		keys = append(keys, c.staticASKeyForRoutingContext(routingContext, false))
	}
	return keys
}

func (c *Association) hasStaticallyConfiguredASKey(candidate ASKey) bool {
	return containsASKey(c.staticallyConfiguredASKeys(), candidate)
}

func (c *Association) hasStaticApplicationServerMembership(candidate ASKey) bool {
	if c == nil || c.as == nil || !c.hasStaticallyConfiguredASKey(candidate) {
		return false
	}
	applicationServer, ok := c.as.lookup(candidate)
	if !ok {
		return false
	}
	applicationServer.mu.Lock()
	_, member := applicationServer.asps[c]
	applicationServer.mu.Unlock()
	return member
}

func (c *Association) asKeysForRoutingContexts(routingContexts []uint32) []ASKey {
	if c == nil {
		return nil
	}
	if len(routingContexts) == 0 {
		return []ASKey{c.contextlessASKey(false)}
	}
	keys := make([]ASKey, 0, len(routingContexts))
	seen := make(map[ASKey]struct{}, len(routingContexts))
	for _, routingContext := range routingContexts {
		if dynamic, ok := c.dynamicASKey(routingContext, false); ok {
			if _, duplicate := seen[dynamic]; duplicate {
				continue
			}
			seen[dynamic] = struct{}{}
			keys = append(keys, dynamic)
			continue
		}
		key := c.staticASKeyForRoutingContext(routingContext, false)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys
}

func appendRoutingContexts(configured, dynamic []uint32) []uint32 {
	combined := make([]uint32, 0, len(configured)+len(dynamic))
	seen := make(map[uint32]struct{}, len(configured)+len(dynamic))
	for _, routingContext := range configured {
		if _, duplicate := seen[routingContext]; duplicate {
			continue
		}
		seen[routingContext] = struct{}{}
		combined = append(combined, routingContext)
	}
	for _, routingContext := range dynamic {
		if _, duplicate := seen[routingContext]; duplicate {
			continue
		}
		seen[routingContext] = struct{}{}
		combined = append(combined, routingContext)
	}
	return combined
}

func (c *Association) addDynamicASKey(key ASKey, routingKey RoutingKey, local bool) {
	if c == nil || !key.RoutingContextSet {
		return
	}
	releaseChange, _ := c.beginSCONBindingChange(key.RoutingContext, local, false, nil)
	defer releaseChange()
	c.addDynamicASKeyChanged(key, routingKey, local)
}

func (c *Association) addDynamicASKeyChanged(key ASKey, routingKey RoutingKey, local bool) {
	if !local && (c.role == RoleSGP || c.role == RoleIPSP) {
		c.muAckedRCs.Lock()
		c.muDynamicASKeys.Lock()
		_, existed := c.dynamicPeerASKeys[key.RoutingContext]
		if !existed && !c.activeRCsScoped {
			if c.inactiveDynamicRCs == nil {
				c.inactiveDynamicRCs = make(map[uint32]struct{})
			}
			c.inactiveDynamicRCs[key.RoutingContext] = struct{}{}
		}
		c.dynamicPeerASKeys[key.RoutingContext] = key
		c.dynamicPeerASKeyVersions[key.RoutingContext] = c.nextDynamicASKeyVersionLocked()
		if routingKey.TrafficModeSet {
			c.dynamicPeerTrafficModes[key.RoutingContext] = routingKey.TrafficMode
		}
		c.muDynamicASKeys.Unlock()
		c.muAckedRCs.Unlock()
		return
	}
	c.muDynamicASKeys.Lock()
	finishStatus := c.beginMTPStatusDynamicChangeLocked(key.RoutingContext, local)
	if local {
		c.dynamicLocalASKeys[key.RoutingContext] = key
		c.dynamicLocalASKeyVersions[key.RoutingContext] = c.nextDynamicASKeyVersionLocked()
		if routingKey.TrafficModeSet {
			c.dynamicLocalTrafficModes[key.RoutingContext] = routingKey.TrafficMode
		}
	} else {
		c.dynamicPeerASKeys[key.RoutingContext] = key
		c.dynamicPeerASKeyVersions[key.RoutingContext] = c.nextDynamicASKeyVersionLocked()
		if routingKey.TrafficModeSet {
			c.dynamicPeerTrafficModes[key.RoutingContext] = routingKey.TrafficMode
		}
	}
	finishStatus()
	c.muDynamicASKeys.Unlock()
}

func (c *Association) removeDynamicASKey(routingContext uint32, local bool) {
	if c == nil {
		return
	}
	releaseChange, changing := c.beginSCONBindingChange(routingContext, local, true, nil)
	if !changing {
		return
	}
	defer releaseChange()
	c.removeDynamicASKeyChanged(routingContext, local)
}

func (c *Association) removeDynamicASKeyChanged(routingContext uint32, local bool) {
	if !local && (c.role == RoleSGP || c.role == RoleIPSP) {
		c.muAckedRCs.Lock()
		c.muDynamicASKeys.Lock()
		delete(c.dynamicPeerASKeys, routingContext)
		delete(c.dynamicPeerASKeyVersions, routingContext)
		delete(c.dynamicPeerTrafficModes, routingContext)
		delete(c.inactiveDynamicRCs, routingContext)
		c.muDynamicASKeys.Unlock()
		c.muAckedRCs.Unlock()
		return
	}
	c.muDynamicASKeys.Lock()
	finishStatus := func() {}
	if _, held := c.dynamicPeerASKeys[routingContext]; held {
		finishStatus = c.beginMTPStatusDynamicChangeLocked(routingContext, local)
	}
	if local {
		delete(c.dynamicLocalASKeys, routingContext)
		delete(c.dynamicLocalASKeyVersions, routingContext)
		delete(c.dynamicLocalTrafficModes, routingContext)
	} else {
		delete(c.dynamicPeerASKeys, routingContext)
		delete(c.dynamicPeerASKeyVersions, routingContext)
		delete(c.dynamicPeerTrafficModes, routingContext)
	}
	finishStatus()
	c.muDynamicASKeys.Unlock()
}

func (c *Association) nextDynamicASKeyVersionLocked() uint64 {
	c.dynamicASKeyVersion++
	if c.dynamicASKeyVersion == 0 {
		c.dynamicASKeyVersion++
	}
	return c.dynamicASKeyVersion
}

func (c *Association) dynamicASKeyVersionFor(routingContext uint32, local bool) uint64 {
	if c == nil {
		return 0
	}
	c.muDynamicASKeys.RLock()
	versions := c.dynamicPeerASKeyVersions
	if local {
		versions = c.dynamicLocalASKeyVersions
	}
	version := versions[routingContext]
	c.muDynamicASKeys.RUnlock()
	return version
}

func (c *Association) removeDynamicASKeyVersion(
	routingContext uint32,
	local bool,
	expectedVersion uint64,
) (ASKey, bool) {
	if c == nil {
		return ASKey{}, false
	}
	releaseChange, changing := c.beginSCONBindingChange(routingContext, local, true, &expectedVersion)
	if !changing {
		return ASKey{}, false
	}
	defer releaseChange()
	return c.removeDynamicASKeyVersionChanged(routingContext, local, expectedVersion)
}

func (c *Association) removeDynamicASKeyVersionChanged(routingContext uint32, local bool, expectedVersion uint64) (ASKey, bool) {
	if !local && (c.role == RoleSGP || c.role == RoleIPSP) {
		c.muAckedRCs.Lock()
		defer c.muAckedRCs.Unlock()
	}
	c.muDynamicASKeys.Lock()
	defer c.muDynamicASKeys.Unlock()
	keys := c.dynamicPeerASKeys
	versions := c.dynamicPeerASKeyVersions
	trafficModes := c.dynamicPeerTrafficModes
	if local {
		keys = c.dynamicLocalASKeys
		versions = c.dynamicLocalASKeyVersions
		trafficModes = c.dynamicLocalTrafficModes
	}
	if versions[routingContext] != expectedVersion {
		return ASKey{}, false
	}
	key, exists := keys[routingContext]
	if !exists {
		return ASKey{}, false
	}
	finishStatus := c.beginMTPStatusDynamicChangeLocked(routingContext, local)
	defer finishStatus()
	delete(keys, routingContext)
	delete(versions, routingContext)
	delete(trafficModes, routingContext)
	if !local && (c.role == RoleSGP || c.role == RoleIPSP) {
		delete(c.inactiveDynamicRCs, routingContext)
	}
	return key, true
}

func (c *Association) dynamicASKey(routingContext uint32, local bool) (ASKey, bool) {
	if c == nil {
		return ASKey{}, false
	}
	c.muDynamicASKeys.RLock()
	var key ASKey
	var ok bool
	if local {
		key, ok = c.dynamicLocalASKeys[routingContext]
	} else {
		key, ok = c.dynamicPeerASKeys[routingContext]
	}
	c.muDynamicASKeys.RUnlock()
	return key, ok
}

func (c *Association) dynamicRoutingContexts(local bool) []uint32 {
	if c == nil {
		return nil
	}
	c.muDynamicASKeys.RLock()
	target := c.dynamicPeerASKeys
	if local {
		target = c.dynamicLocalASKeys
	}
	routingContexts := make([]uint32, 0, len(target))
	for routingContext := range target {
		routingContexts = append(routingContexts, routingContext)
	}
	c.muDynamicASKeys.RUnlock()
	slices.Sort(routingContexts)
	return routingContexts
}

// resolveNetworkAppearanceScope returns a caller-owned parameter for message
// construction and management callers. DATA validation reads only its scalar
// scope, avoiding an ownership transfer (RFC 4666 Section 3.3.1).
func (c *Association) resolveNetworkAppearanceScope(
	routingContext *params.Param,
	local bool,
) (*params.Param, bool, error) {
	value, set, all, err := c.resolveNetworkAppearanceValue(routingContext, local)
	if err != nil {
		return nil, false, err
	}
	return networkAppearanceParam(value, set), all, nil
}

func (c *Association) resolveNetworkAppearanceValue(
	routingContext *params.Param,
	local bool,
) (uint32, bool, bool, error) {
	var contexts []uint32
	if routingContext != nil {
		contexts = routingContext.RoutingContexts()
	} else {
		contexts = c.configuredRoutingContexts()
		if local && c.isIPSPDoubleExchange() {
			contexts = c.configuredLocalRoutingContexts()
		}
	}
	if len(contexts) == 0 {
		contextless := c.contextlessASKey(local)
		if !contextless.NetworkAppearanceSet {
			return 0, false, false, nil
		}
		return contextless.NetworkAppearance, true, false, nil
	}

	var resolvedValue uint32
	var resolvedSet bool
	var allNetworkAppearances bool
	resolved := false
	for _, routingContextValue := range contexts {
		configured := c.staticASKeyForRoutingContext(routingContextValue, local)
		value := configured.NetworkAppearance
		valueSet := configured.NetworkAppearanceSet
		all := false
		if key, ok := c.dynamicASKey(routingContextValue, local); ok {
			value = key.NetworkAppearance
			valueSet = key.NetworkAppearanceSet
			all = !key.NetworkAppearanceSet
		}
		if !resolved {
			resolvedValue = value
			resolvedSet = valueSet
			allNetworkAppearances = all
			resolved = true
			continue
		}
		if allNetworkAppearances != all || resolvedSet != valueSet || resolvedSet && resolvedValue != value {
			// RFC 4666 Section 3.4 gives one Network Appearance parameter to
			// an SSNM message. Every Routing Context named by that message must
			// therefore resolve to the same appearance scope.
			return 0, false, false, ErrInvalidNetworkAppearance
		}
	}
	if allNetworkAppearances {
		return 0, false, true, nil
	}
	if !resolvedSet {
		return 0, false, false, nil
	}
	return resolvedValue, true, false, nil
}

func (c *Association) resolveASPAuthorization(identifier *params.Param) error {
	identifierSet := identifier != nil
	identifierValue := uint32(0)
	if identifierSet {
		identifierValue = identifier.AspIdentifier()
	}

	c.muAuthorizedRCs.RLock()
	if c.authorizationResolved {
		sameIdentity := c.authorizationIdentifierSet == identifierSet &&
			(!identifierSet || c.authorizationIdentifier == identifierValue)
		c.muAuthorizedRCs.RUnlock()
		if !sameIdentity {
			return ErrInvalidASPIdentifier
		}
		return nil
	}
	c.muAuthorizedRCs.RUnlock()

	configured := []uint32(nil)
	if c.cfg != nil {
		configured = asConfigRoutingContexts(c.cfg.ApplicationServers)
	}
	authorized := append([]uint32(nil), configured...)
	explicitAuthorization := c.cfg != nil && c.cfg.AuthorizeASP != nil
	if explicitAuthorization {
		var remoteAddress net.Addr
		if c.sctpConn != nil {
			remoteAddress = c.sctpConn.RemoteAddr()
		}
		authorized = append([]uint32(nil), c.cfg.AuthorizeASP(ASPIdentity{
			ASPIdentifier:    identifierValue,
			ASPIdentifierSet: identifierSet,
			RemoteAddr:       remoteAddress,
		})...)
	}

	configuredSet := make(map[uint32]struct{}, len(configured))
	for _, rtCtx := range configured {
		configuredSet[rtCtx] = struct{}{}
	}
	authorizedSet := make(map[uint32]struct{}, len(authorized))
	for _, rtCtx := range authorized {
		if _, exists := configuredSet[rtCtx]; !exists {
			return ErrInvalidASPIdentifier
		}
		authorizedSet[rtCtx] = struct{}{}
	}
	owned := make([]uint32, 0, len(authorizedSet))
	for _, rtCtx := range configured {
		if _, allowed := authorizedSet[rtCtx]; allowed {
			owned = append(owned, rtCtx)
			// Distinct ASKeys can share an RC under different appearances.
			// RFC 4666 Section 3.3.1 counts distinct RCs for DATA omission;
			// publish each once while retaining declaration order and ownership.
			delete(authorizedSet, rtCtx)
		}
	}
	keys := c.asKeysForRoutingContexts(owned)
	if explicitAuthorization && len(owned) == 0 {
		keys = nil
	}
	// RFC 4666 Section 4.3.4.3 applies Traffic Mode agreement to the ASes the
	// ASP actually serves. AuthorizeASP cannot be evaluated until ASP Up supplies
	// the peer identity, so reject an incompatible authorized subset before
	// committing it rather than validating unrelated listener-wide ASes.
	if err := validateActivationPolicyTrafficModes(c.as, keys, c.trafficModePolicy()); err != nil {
		return err
	}

	c.muAuthorizedRCs.Lock()
	if c.authorizationResolved {
		sameIdentity := c.authorizationIdentifierSet == identifierSet &&
			(!identifierSet || c.authorizationIdentifier == identifierValue)
		c.muAuthorizedRCs.Unlock()
		if !sameIdentity {
			return ErrInvalidASPIdentifier
		}
		return nil
	}
	c.authorizedRCs = owned
	c.authorizationResolved = true
	c.authorizationExplicit = explicitAuthorization
	c.authorizationIdentifier = identifierValue
	c.authorizationIdentifierSet = identifierSet
	c.muAuthorizedRCs.Unlock()
	return nil
}

func (c *Association) hasExplicitlyEmptyASPAuthorization() bool {
	c.muAuthorizedRCs.RLock()
	defer c.muAuthorizedRCs.RUnlock()
	return c.authorizationResolved && c.authorizationExplicit && len(c.authorizedRCs) == 0
}

func (c *Association) savePeerASPIdentifier(identifier *params.Param) {
	c.muPeerASPIdentifier.Lock()
	c.peerASPIdentifier = identifier.Copy()
	c.muPeerASPIdentifier.Unlock()
}

func (c *Association) peerASPIdentifierParam() *params.Param {
	c.muPeerASPIdentifier.RLock()
	defer c.muPeerASPIdentifier.RUnlock()
	return c.peerASPIdentifier.Copy()
}

// notePeerActivity records an M3UA message accepted for processing with PPID 0
// or M3UAPPID. RFC 4666 Section 4.3.4.6 includes "any other M3UA message";
// framed version/capability refusals count without interpreting their bodies.
func (c *Association) notePeerActivity() {
	c.lastRecv.Store(time.Now().UnixNano())
}

// heardFromPeerSince reports whether any M3UA message arrived from the peer
// after t.
//
// Measured against a point in time rather than a rolling window: the message
// that proves the peer is alive typically arrives right at the start of the
// window, where "within the last T(beat)" lands on the boundary and decides the
// association's fate on a scheduling margin.
func (c *Association) heardFromPeerSince(t time.Time) bool {
	last := c.lastRecv.Load()
	if last == 0 {
		return false
	}
	return last > t.UnixNano()
}

// receivedStreamID reports the SCTP stream the message currently being handled
// arrived on.
func (c *Association) receivedStreamID() uint16 {
	return uint16(c.recvStream.Load())
}

// MaxMessageStreamID returns the highest negotiated SCTP stream ID DATA may use.
// Valid explicit DATA stream IDs run from 1 through this value; stream 0 is
// reserved for management, and a zero result means no DATA stream is available.
func (c *Association) MaxMessageStreamID() uint16 {
	return c.maxMessageStreamID
}

// maxSackDelayMillis is the ceiling RFC 9260 Section 6.2 puts on 'SACK.Delay'.
const maxSackDelayMillis = 500

// validateSackDelay refuses a delayed-SACK timer the current SCTP specification
// does not allow to be configured.
//
// RFC 9260 Section 6.2: "An implementation MUST NOT allow the maximum delay
// (protocol parameter 'SACK.Delay') to be configured to be more than 500 ms."
// There is no lower bound to enforce — the 200 ms in the same section is the
// target for generating an acknowledgement, not a floor, and zero is the
// documented way to disable the delay.
func validateSackDelay(sackDelay uint32) error {
	if sackDelay > maxSackDelayMillis {
		return fmt.Errorf("%w: %d ms requested", ErrSackDelayTooLarge, sackDelay)
	}
	return nil
}

// SetSCTPSACK sets the SCTP SACK timer configuration on an active association.
//
// sackDelay is the number of milliseconds for the delayed SACK timer. RFC 9260
// Section 6.2 allows any value up to 500 ms and forbids more; anything above
// that is refused with ErrSackDelayTooLarge rather than passed to the kernel.
//
// sackFrequency is the number of packets to receive before sending a SACK
// without waiting for the delay timer. Setting to 1 disables the delayed
// SACK algorithm.
//
// Note: sackDelay=0, sackFrequency=1 (disables delayed SACK)
func (c *Association) SetSCTPSACK(sackDelay, sackFrequency uint32) error {
	if err := validateSackDelay(sackDelay); err != nil {
		return err
	}
	return c.sctpConn.SetDelayedSACK(&sctp.DelayedSACK{
		Delay:     time.Duration(sackDelay) * time.Millisecond,
		Frequency: sackFrequency,
	})
}

// SetSCTPNoDelay sets the SCTP_NODELAY option on an active association.
//
// When noDelay is true, the Nagle-like bundling delay is disabled
// (RFC 6458 §8.1.5) and user messages are sent as soon as possible, at the
// cost of potentially more packets. Associations start with no delay unless
// SCTPConfig.Nagle is set. Passing false enables the delay on this association.
func (c *Association) SetSCTPNoDelay(noDelay bool) error {
	return c.sctpConn.SetNoDelay(noDelay)
}

// streamFor maps a Signalling Link Selection value onto a data stream.
//
// RFC 4666 Section 1.4.7 (SCTP Stream Mapping): "Traffic that requires
// sequencing SHOULD be assigned to the same stream. To accomplish this,
// MTP3-User traffic may be assigned to individual streams based on, for
// example, the SLS value in the MTP3 Routing Label, subject of course to the
// maximum number of streams supported by the underlying SCTP association."
//
// SCTP guarantees ordering only within a stream, so every message sharing an
// SLS has to travel the same one. This used to pick a stream at random per
// message — from a math/rand source reseeded off the wall clock on every call —
// which spread a single SLS across streams and discarded the sequencing the
// same section asks for.
//
// maxMessageStreamID is the peer's outbound stream count less one, since
// stream 0 is not available to DATA (see writeStream). A peer that negotiates a
// single stream leaves it at 0, meaning there is no data stream at all; the
// zero returned here is refused by the write paths rather than put on the wire.
func (c *Association) streamFor(sls uint8) uint16 {
	if c.maxMessageStreamID <= 1 {
		return c.maxMessageStreamID
	}
	return uint16(sls)%c.maxMessageStreamID + 1
}

// checkDataStream refuses a stream DATA may not travel on.
//
// RFC 4666 Section 1.4.7 rule 1 is unconditional: "The DATA message MUST NOT be
// sent on stream 0." A peer that negotiates a single outbound stream therefore
// offers nowhere legal to send DATA, and the association is unusable for
// traffic; saying so is the only conformant answer, and beats quietly breaking
// the MUST. Section 1.4.7 also limits selection to the streams supported by the
// association, so an explicit stream above the negotiated maximum is reported
// as Invalid Stream Identifier rather than handed to the kernel.
func (c *Association) checkDataStream(streamID uint16) error {
	if streamID == 0 {
		return ErrNoDataStream
	}
	if streamID > c.maxMessageStreamID {
		return NewInvalidSCTPStreamIDError(streamID)
	}
	return nil
}

// routingContextFor returns the Routing Context parameter naming one traffic
// flow, for a caller that has said which flow this message belongs to.
//
// Nothing is read from the Association's own selection, which is what makes it safe to
// call concurrently for different flows on one association.
func (c *Association) routingContextFor(rtCtx uint32) (*params.Param, error) {
	if !c.routingContextConfigured(rtCtx) {
		// Including the case where no Routing Key was coordinated at all: naming a
		// flow the association never agreed to carry is not the same as omitting
		// the parameter, and must not be silently downgraded to it.
		return nil, NewInvalidRoutingContextError(rtCtx)
	}
	// Activation is per Routing Context (Section 4.3.4.3). At an ASP the SGP
	// must have acknowledged the context and no alternate may have taken it;
	// at an SGP this particular ASP must still be active in that AS.
	if !c.outboundRoutingContextActive(rtCtx) {
		return nil, ErrRoutingContextNotActive
	}
	return params.NewRoutingContext(rtCtx), nil
}

// routingContextConfigured reports whether rtCtx is one of the traffic flows
// this association is configured to carry — the membership question
// configuredRoutingContexts answers, asked without building the slice, since
// every outbound DATA asks it.
func (c *Association) routingContextConfigured(rtCtx uint32) bool {
	if c.staticRoutingContextConfigured(rtCtx) {
		return true
	}
	c.muDynamicASKeys.RLock()
	_, ok := c.dynamicPeerASKeys[rtCtx]
	c.muDynamicASKeys.RUnlock()
	return ok
}

// staticRoutingContextConfigured is the statically configured half of
// routingContextConfigured, mirroring staticallyConfiguredRoutingContexts.
func (c *Association) staticRoutingContextConfigured(rtCtx uint32) bool {
	if c.role == RoleSGP {
		c.muAuthorizedRCs.RLock()
		if c.authorizationResolved {
			authorized := false
			for _, rc := range c.authorizedRCs {
				if rc == rtCtx {
					authorized = true
					break
				}
			}
			c.muAuthorizedRCs.RUnlock()
			return authorized
		}
		c.muAuthorizedRCs.RUnlock()
	}
	return asConfigCarriesRoutingContext(c.applicationServerInventory(false), rtCtx)
}

func (c *Association) outboundRoutingContextActive(rtCtx uint32) bool {
	if c.role == RoleIPSP && c.isIPSPDoubleExchange() {
		return c.activeForRoutingContext(rtCtx)
	}
	if c.role == RoleSGP || c.role == RoleIPSP {
		return c.activeForRoutingContext(rtCtx) && !c.routingContextOverridden(rtCtx)
	}
	return c.routingContextAcked(rtCtx) && !c.routingContextOverridden(rtCtx)
}

// setState replaces the Association's state without going through the dispatcher.
// It exists for tests that need to place an Association in a given state directly.
func (c *Association) setState(s State) {
	unlockTransfer := c.lockASPTransferMutation()
	c.muState.Lock()
	wasActive := c.state == StateASPActive
	changed := c.state != s
	if s != StateASPActive && !c.isIPSPDoubleExchange() {
		c.retireLocalCongestionScopes(nil)
	}
	if s == StateASPActive && c.state != s && !c.isIPSPDoubleExchange() {
		c.localQueueLifetimeRevision.Add(1)
	}
	c.state = s
	if changed && (wasActive || s == StateASPActive) {
		c.invalidateMTPStatusState()
	}
	// Kept in step so a later transition measures itself against the state the
	// Association was actually placed in, not against a stale applied value.
	c.appliedState = s
	c.muState.Unlock()
	unlockTransfer()
	c.notifyASPRouteStateChanged()
}

// noteRoutingContextsAcked records the Routing Contexts an ASP Active Ack
// acknowledged. An Ack with no Routing Context parameter acknowledges whatever
// the association carries, so every configured context is marked.
func (c *Association) noteRoutingContextsAcked(acked *params.Param) {
	rcs := c.configuredLocalRoutingContexts()
	contextlessAcked := acked == nil && c.hasConfiguredLocalContextlessAS()
	if acked != nil {
		if named := acked.RoutingContexts(); len(named) > 0 {
			rcs = named
		}
	}

	unlockTransfer := c.lockASPTransferMutation()
	c.muAckedRCs.Lock()
	finishStatusChange := c.beginMTPStatusScopeChangeLocked()
	changed := !c.ackedRCsScoped
	if c.ackedRCs == nil {
		c.ackedRCs = make(map[uint32]struct{})
	}
	c.ackedRCsScoped = true
	if contextlessAcked && !c.ackedContextlessAS {
		changed = true
	}
	if contextlessAcked {
		c.ackedContextlessAS = true
	}
	for _, rc := range rcs {
		if _, exists := c.ackedRCs[rc]; !exists {
			changed = true
		}
		if _, exists := c.overriddenRCs[rc]; exists {
			changed = true
		}
		c.ackedRCs[rc] = struct{}{}
		delete(c.overriddenRCs, rc)
	}
	if changed {
		c.localQueueLifetimeRevision.Add(1)
	}
	finishStatusChange()
	c.muAckedRCs.Unlock()
	unlockTransfer()
	if changed {
		c.notifyASPRouteStateChanged()
	}
}

// routingContextAcked reports whether the peer has acknowledged this context,
// or whether no Ack has named any context yet, in which case there is nothing
// to withhold.
func (c *Association) routingContextAcked(rc uint32) bool {
	c.muAckedRCs.RLock()
	defer c.muAckedRCs.RUnlock()
	if !c.ackedRCsScoped {
		return true
	}
	_, ok := c.ackedRCs[rc]
	return ok
}

func (c *Association) contextlessASAcked() bool {
	c.muAckedRCs.RLock()
	defer c.muAckedRCs.RUnlock()
	return !c.ackedRCsScoped || c.ackedContextlessAS
}

// forgetAckedRoutingContexts drops the acknowledged set, so a new activation
// starts from nothing. An override recorded against the old activation goes with
// it: the next ASP Active decides afresh which contexts this ASP may carry.
func (c *Association) forgetAckedRoutingContexts() {
	unlockTransfer := c.lockASPTransferMutation()
	c.forgetAckedRoutingContextsWithoutTransferBarrier()
	unlockTransfer()
	c.notifyASPRouteStateChanged()
}

func (c *Association) forgetAckedRoutingContextsWithoutTransferBarrier() {
	c.muAckedRCs.Lock()
	// Retire before the mark span: receive commits acquire store before marks.
	// The ACK writer still spans retirement and the permission commit, so local
	// admission cannot validate the old scope between them. Previously admitted
	// attempts retain their existing lifetime/completion semantics.
	c.retireLocalCongestionScopes(nil)
	finishStatusChange := c.beginMTPStatusScopeChangeLocked()
	c.ackedRCs = nil
	c.ackedRCsScoped = false
	c.ackedContextlessAS = false
	c.overriddenRCs = nil
	finishStatusChange()
	c.muAckedRCs.Unlock()
}

// noteRoutingContextsOverridden records that an alternate ASP has taken over
// these Routing Contexts.
//
// RFC 4666 Section 4.3.4.3 makes the receiving ASP "consider itself now in the
// ASP-INACTIVE state" when overridden, and Errata ID 2065 is about the scope of
// that: its report argues that without the Routing Context an ASP serving
// several Application Servers would go inactive for all of them rather than
// for the one overridden. Errata 2065 is Held for Document Update, not
// Verified, so this is an interoperability decision rather than a correction to
// the published text. The ASP state
// machine here is per association rather than per Routing Context, so the
// association-wide move is kept only for an override that covers everything it
// carries; a partial override is recorded here instead, which stops traffic for
// those contexts and leaves the rest running.
//
// What this does not do is maintain a separate ASP state per Routing Context, as
// Section 4.3.1 describes. State() therefore still reports ASP-ACTIVE while some
// of the contexts are not sendable, and the per-context truth is what
// routingContextFor enforces on each write.
func (c *Association) noteRoutingContextsOverridden(rcs []uint32) {
	unlockTransfer := c.lockASPTransferMutation()
	c.muAckedRCs.Lock()
	// Keep store retirement outside the mark/dynamic/canonical span. The ACK
	// writer remains held through both retirement and override publication:
	// old local lifetimes end before the changed permission becomes visible,
	// and new local admission must recheck that permission after this writer.
	c.retireLocalCongestionContexts(rcs)
	finishStatusChange := c.beginMTPStatusScopeChangeLocked()
	if c.role == RoleIPSP && !c.isIPSPDoubleExchange() {
		// Single Exchange uses the same per-AS state in both directions. An
		// Alternate ASP Active Notify therefore makes each named context inactive,
		// not merely unsendable. Materialize an association-wide active set before
		// subtracting a partial override so later acknowledgements cannot count the
		// overridden context as the last active AS.
		if !c.activeRCsScoped {
			c.materializeUnscopedActiveRoutingContextsLocked()
		}
		for _, rc := range rcs {
			delete(c.activeRCs, rc)
		}
	}
	if c.overriddenRCs == nil {
		c.overriddenRCs = make(map[uint32]struct{})
	}
	for _, rc := range rcs {
		c.overriddenRCs[rc] = struct{}{}
	}
	finishStatusChange()
	c.muAckedRCs.Unlock()
	unlockTransfer()
	c.notifyASPRouteStateChanged()
}

func (c *Association) notifyASPRouteStateChanged() {
	// Every transition that changes which Application Servers this Association
	// may carry also changes which partitions it may contribute SSNM knowledge
	// to. Reconciling here keeps the two from drifting apart, and the
	// reconciliation is idempotent, so no caller has to know what changed.
	c.syncSSNMBindings()
	if c == nil || c.role != RoleASP || c.endpoint == nil || c.endpoint.aspRoutes == nil {
		return
	}
	c.endpoint.aspRoutes.associationStateChanged(c)
}

// noteRoutingContextsActive records which Application Servers the peer has just
// been activated in. At an SGP the peer is an ASP; in IPSP Single Exchange the
// same state controls traffic in both directions. An empty set means every
// configured one, which is what an ASP Active naming no Routing Context asks
// for.
func (c *Association) noteRoutingContextsActive(rcs []uint32) {
	c.muAckedRCs.Lock()
	c.localQueueLifetimeRevision.Add(1)
	c.noteRoutingContextsActiveLocked(rcs)
	c.muAckedRCs.Unlock()
	c.syncSSNMBindings()
}

func (c *Association) noteRoutingContextsActiveLocked(rcs []uint32) {
	if len(rcs) == 0 {
		c.activeRCs, c.activeRCsScoped = nil, false
		c.activeScopeInitialized = true
		c.contextlessASActive = false
		c.inactiveDynamicRCs = nil
		if !c.isIPSPDoubleExchange() {
			c.overriddenRCs = nil
		}
		return
	}
	if !c.activeRCsScoped && c.activeScopeInitialized {
		c.materializeUnscopedActiveRoutingContextsLocked()
	}
	if c.activeRCs == nil {
		c.activeRCs = make(map[uint32]struct{}, len(rcs))
	}
	c.activeRCsScoped = true
	c.activeScopeInitialized = true
	for _, rc := range rcs {
		c.activeRCs[rc] = struct{}{}
		delete(c.inactiveDynamicRCs, rc)
		if !c.isIPSPDoubleExchange() {
			delete(c.overriddenRCs, rc)
		}
	}
}

// commitPeerRoutingContextsActive records the peer's per-AS activation and
// the corresponding association-wide compatibility state as one decision.
// RFC 4666 Sections 4.3.1 and 4.3.4.3 require the successfully acknowledged
// Application Servers to be ASP-ACTIVE; an older queued ASP-INACTIVE entry
// action must not erase that newer scope before StateASPActive is committed.
func (c *Association) commitPeerRoutingContextsActive(rcs []uint32) bool {
	// Resolved before the state lock is taken. Reading the configured inventory
	// takes the association's own configuration locks, and the registry commit
	// below is the only thing that may reach out from under muState.
	keys := c.configuredASKeys()

	c.muState.Lock()
	select {
	case <-c.done:
		c.muState.Unlock()
		return false
	default:
	}
	c.muAckedRCs.Lock()
	c.localQueueLifetimeRevision.Add(1)
	c.noteRoutingContextsActiveLocked(rcs)
	c.muAckedRCs.Unlock()
	stateChanged := c.state != StateASPActive
	c.state = StateASPActive
	if stateChanged {
		c.invalidateMTPStatusState()
		c.recordStateChange(StateASPActive)
	}
	// The Application Server registry authorizes outbound traffic, and it is
	// committed here rather than left to the dispatcher's later
	// applicationServers.aspStateChanged. Publishing the state first made the
	// ASP observably ASP-ACTIVE while the AS that admits its DATA had not been
	// told, so an application writing on that observation was refused with
	// ErrRoutingContextNotActive for traffic the peer had already acknowledged.
	//
	// Only the recording happens under muState. The Notify emission it produces
	// can block on a socket write, so it is run once the lock is released, and
	// still after the acknowledgement the handler already wrote, which is the
	// ordering RFC 4666 Section 4.3.4.5 requires.
	notify := c.as.commitASPStates(c, keys, c.peerASPStateForKey)
	c.muState.Unlock()
	notify()
	if stateChanged {
		c.notifyASPRouteStateChanged()
		return true
	}
	// An already active peer that activates in a further Application Server
	// changes no state but does change its SSNM partitions.
	c.syncSSNMBindings()
	return true
}

// noteRoutingContextsInactive records that this ASP has stood down in these
// Application Servers. An empty set means all of them.
func (c *Association) noteRoutingContextsInactive(rcs []uint32) {
	// The bindings are reconciled once the lock is released: syncSSNMBindings
	// reads the very state this function is writing.
	defer c.syncSSNMBindings()
	c.muAckedRCs.Lock()
	c.retireLocalCongestionContexts(rcs)
	defer c.muAckedRCs.Unlock()

	if len(rcs) == 0 {
		c.activeRCs, c.activeRCsScoped = nil, true
		c.activeScopeInitialized = true
		c.contextlessASActive = false
		c.inactiveDynamicRCs = nil
		return
	}
	if !c.activeRCsScoped {
		// Was active everywhere; narrowing it needs the full set to subtract
		// from, so start from what the association carries.
		c.materializeUnscopedActiveRoutingContextsLocked()
	} else if c.activeRCs == nil {
		c.activeRCs = make(map[uint32]struct{})
	}
	c.activeRCsScoped = true
	c.activeScopeInitialized = true
	c.inactiveDynamicRCs = nil
	for _, rc := range rcs {
		delete(c.activeRCs, rc)
	}
}

// forgetActiveRoutingContexts drops the record, so a peer returning to
// ASP-INACTIVE or ASP-DOWN starts again from nothing.
func (c *Association) forgetActiveRoutingContexts() {
	c.muAckedRCs.Lock()
	if !c.isIPSPDoubleExchange() {
		c.retireLocalCongestionScopes(nil)
	}
	c.activeRCs, c.activeRCsScoped = nil, false
	c.activeScopeInitialized = false
	c.contextlessASActive = false
	c.inactiveDynamicRCs = nil
	c.muAckedRCs.Unlock()
}

func (c *Association) materializeUnscopedActiveRoutingContextsLocked() {
	c.activeRCs = make(map[uint32]struct{})
	for _, routingContext := range c.configuredRoutingContexts() {
		if _, inactive := c.inactiveDynamicRCs[routingContext]; inactive {
			continue
		}
		c.activeRCs[routingContext] = struct{}{}
	}
	c.activeRCsScoped = true
	c.activeScopeInitialized = true
	c.contextlessASActive = c.hasStaticallyConfiguredContextlessAS()
	c.inactiveDynamicRCs = nil
}

func (c *Association) hasStaticallyConfiguredContextlessAS() bool {
	if c == nil || c.hasExplicitlyEmptyASPAuthorization() {
		return false
	}
	if c.isIPSPDoubleExchange() && !c.hasPeerIPSPTrafficDirection() {
		return false
	}
	return len(c.staticallyConfiguredRoutingContexts()) == 0
}

func (c *Association) hasConfiguredLocalContextlessAS() bool {
	if c == nil {
		return false
	}
	if !c.isIPSPDoubleExchange() {
		return c.hasStaticallyConfiguredContextlessAS()
	}
	if !c.hasLocalIPSPTrafficDirection() {
		return false
	}
	return len(asConfigRoutingContexts(c.applicationServerInventory(true))) == 0
}

// activeForRoutingContext reports whether this ASP is ASP-ACTIVE in the
// Application Server serving rtCtx. With nothing recorded it is active in all of
// them, which is the answer for an ASP Active that named no context.
func (c *Association) activeForRoutingContext(rtCtx uint32) bool {
	c.muAckedRCs.RLock()
	defer c.muAckedRCs.RUnlock()

	if !c.activeRCsScoped {
		_, inactive := c.inactiveDynamicRCs[rtCtx]
		return !inactive
	}
	_, ok := c.activeRCs[rtCtx]
	return ok
}

func (c *Association) activeForASKey(key ASKey) bool {
	if !key.RoutingContextSet {
		c.muAckedRCs.RLock()
		defer c.muAckedRCs.RUnlock()
		return !c.activeRCsScoped || c.contextlessASActive
	}
	return c.activeForRoutingContext(key.RoutingContext)
}

// peerASPStateForKey is this peer ASP's state in one Application Server once
// the association itself is ASP-ACTIVE.
//
// RFC 4666 Section 4.3.1 keeps the state per AS: an ASP Active naming a subset
// of the Routing Contexts activates the ASP in those Application Servers only,
// and leaves it ASP-INACTIVE in the rest. It is the same narrowing
// applicationServers.aspStateChanged applies, so the state committed with the
// transition and the state restated after it agree.
func (c *Association) peerASPStateForKey(key ASKey) State {
	if c.activeForASKey(key) {
		return StateASPActive
	}
	return StateASPInactive
}

// routingContextOverridden reports whether an alternate ASP holds this context.
func (c *Association) routingContextOverridden(rc uint32) bool {
	c.muAckedRCs.RLock()
	defer c.muAckedRCs.RUnlock()
	_, ok := c.overriddenRCs[rc]
	return ok
}

func (c *Association) peerRoutingContextOverridden(rc uint32) bool {
	if c.isIPSPDoubleExchange() {
		return false
	}
	return c.routingContextOverridden(rc)
}

// Shutdown ends the association the orderly way, then closes it.
//
// RFC 4666 Section 4.9 offers a node two ways to stop communicating:
//
//	a) Send the sequence of ASP-INACTIVE, DEREG (optionally whenever
//	   dynamic registration is used), and ASP-DOWN messages and perform
//	   the SCTP Shutdown procedure after that.
//
//	b) Just do the SCTP Shutdown procedure.
//
// Close is (b), which is why it stays abrupt. Shutdown is (a): the peer is told
// traffic is stopping and that this ASP is going down before the association
// disappears underneath it, so it can move traffic rather than discover the
// loss from a vanished socket. DEREG is not sent: the RFC makes it optional,
// the SGP retires dynamic registrations on ASP Down (RFC 4666 §4.3.4.2)
// and on ASP Up while active (§4.3.4.1). Registration must be performed again
// before those dynamic Application Servers can be activated. An application
// can call DeregisterApplicationServers before shutting down for explicit
// per-Routing-Context results.
//
// Each request completes its T(ack) procedure before the next is sent. Use
// ShutdownContext to bound the operation more tightly than the configured
// retry budget.
func (c *Association) Shutdown() error {
	return c.ShutdownContext(context.Background())
}

// ShutdownContext is Shutdown with caller-controlled cancellation.
// Cancellation stops the outstanding T(ack) request and interrupts a pending
// SCTP shutdown with ABORT, which can discard queued data (RFC 9260 §11.1.4).
// If the association ends some other way before or while it runs -- Close,
// Abort, a failure, or its cancelled lifetime context -- ShutdownContext
// stops and returns what Err reports. A call made while another
// ShutdownContext is under way waits for the association to end, or for its
// own ctx, and returns nil in the first case.
//
// It performs only the procedures AssociationConfig.ASPProcedures configures as
// ASPProcedureAutomatic, because an explicitly managed application owns the
// order and the timing of its own withdrawal. With an all-explicit policy,
// ShutdownContext directly releases SCTP. An SGP Association has no withdrawal
// procedures to run and also releases immediately.
//
// From the moment this call claims shutdown, new ASPUp, ASPActive, ASPInactive,
// ASPDown, ActivateRoutingContexts, DeactivateRoutingContexts and
// RegisterRoutingKeys requests are refused before submission. Only this
// shutdown's withdrawal procedures can register new T(ack) requests; existing
// ones are cancelled before the first withdrawal. DeregisterApplicationServers
// remains allowed during live withdrawal (RFC 4666 §4.9).
//
// A call's errors.Is match set becomes its baseline set union
// {ErrASPProcedureSuperseded, ErrOrderlyShutdown} exactly when that call observed
// shutdown refusal/cancellation, or selected a release-affected outcome and this
// call won that release. Other outcomes retain exactly their baseline matches,
// including validation failures, independent sends and the caller's context
// error. Published ManagementError Causes follow the same rule. A request's
// recorded shutdown cancellation survives later teardown; the original terminal
// error retains its usual precedence. See ErrOrderlyShutdown for the contract.
//
// Context checks and withdrawal failures keep their baseline precedence. A
// cancellation after the last baseline check does not replace the final
// ErrAssociationClosed: that remains this call's orderly release and labels
// affected requests. No extra context check runs at release arbitration. The
// first release wins; Err still reports
// ErrAssociationClosed after an orderly release. The four waiting ASP methods
// retain their usual procedure-failure ManagementError; immediate routing-context
// refusals do not publish one.
//
// Neither Listener.Close nor Endpoint.Close calls it. An application that wants
// RFC 4666 Section 4.9 option (a) on every association calls ShutdownContext on
// each of them before closing their owner.
func (c *Association) ShutdownContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("nil shutdown context")
	}
	if !c.claimShutdown() {
		select {
		case <-c.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Only the shutdown owner can cut short the transport's grace period.
	// An unresponsive peer may have closed its receive window (RFC 9260 §9.2).
	if c.sctpConn != nil || c.transportAborter != nil {
		stopAbort := context.AfterFunc(ctx, c.abortGracefulRelease)
		defer stopAbort()
	}
	if err := ctx.Err(); err != nil {
		return c.finishTermination(ctx, err)
	}

	// ASP Inactive and ASP Down are initiated by an ASP or, under RFC 4666
	// Sections 4.3.4.1.2 and 4.3.4.4.1, by either IPSP. An SGP has no mirror
	// request to send; Section 4.9's orderly option for it is SCTP Shutdown.
	if c.role != RoleASP && c.role != RoleIPSP {
		return c.releaseAfterWithdrawal()
	}

	withdrawActive := c.aspProcedureMode(aspProcedureInactive) == ASPProcedureAutomatic
	withdrawUp := c.aspProcedureMode(aspProcedureDown) == ASPProcedureAutomatic
	if !withdrawActive && !withdrawUp {
		return c.releaseAfterWithdrawal()
	}

	// An automatic entry action can hold muState across a blocked send.
	// Interrupt it through normal teardown (RFC 4666 §4.9), which releases
	// SCTP before taking muState. Join only after dropping the read lock,
	// and disarm before withdrawal takes over cancellation and error ordering.
	cancelled := make(chan error, 1)
	stop := context.AfterFunc(ctx, func() {
		cancelled <- c.finishTermination(ctx, ctx.Err())
	})
	state := c.IPSPState().TrafficToLocal
	if !stop() {
		return <-cancelled
	}
	if withdrawActive && state == StateASPActive {
		routingContext := asConfigRoutingContextParam(c.cfg.ApplicationServers)
		if c.isIPSPDoubleExchange() {
			routingContext = c.configuredLocalRoutingContextParam()
		}
		request, err := c.beginASPInactiveRequest(ctx, routingContext, true)
		if err == nil {
			err = c.waitTAck(ctx, request)
		}
		if err != nil {
			return c.finishTermination(ctx, err)
		}
	}

	if withdrawUp && (state == StateASPActive || state == StateASPInactive) {
		request, err := c.beginASPDown(ctx, true)
		if err == nil {
			err = c.waitTAck(ctx, request)
		}
		if err != nil {
			return c.finishTermination(ctx, err)
		}
	}

	return c.releaseAfterWithdrawal()
}

// claimShutdown orders the terminating CAS with T(ack) registration. Do not
// acquire muState or retryMu while holding tack.mu: registration can already
// hold muState, and the existing withdrawal fence orders retryMu before tack.mu.
func (c *Association) claimShutdown() bool {
	if c.tack != nil {
		c.tack.mu.Lock()
		defer c.tack.mu.Unlock()
	}
	return c.terminating.CompareAndSwap(false, true)
}

// releaseAfterWithdrawal is ShutdownContext's release once nothing is left to
// withdraw. When another release ended the association first, that release is
// what ShutdownContext reports, as Err does, rather than the nil a Close of an
// association already closed returns.
func (c *Association) releaseAfterWithdrawal() error {
	ended, err := c.endWithRequestCause(ErrAssociationClosed, false, true)
	if !ended {
		if cause := c.Err(); cause != nil {
			return cause
		}
	}
	return err
}

// finishTermination releases the association after a withdrawal step failed.
// When another release ended it first, that release is why the step failed
// -- the write it could not make, or the T(ack) wait it cancelled -- so it is
// what ShutdownContext reports, through Err.
func (c *Association) finishTermination(ctx context.Context, cause error) error {
	ended, closeErr := c.endWith(cause, false)
	if !ended {
		select {
		case <-c.done:
		case <-ctx.Done():
			_, closeErr = c.endWith(ctx.Err(), false)
		}
		// Done publishes the cause before cleanup finishes. Join the actual
		// teardown as the original synchronous release did.
		_, _ = c.endWith(c.Err(), false)
	}
	if final := c.Err(); final != nil {
		cause = final
	}
	if closeErr != nil {
		return errors.Join(cause, closeErr)
	}
	return cause
}

// StateChanges subscribes to ASP state transitions, in order, and returns a
// channel closed when the association ends. For IPSP Double Exchange it
// reports the remote IPSP transitions governing TrafficToPeer; query IPSPState
// when both independent directions matter.
//
// RFC 4666 Section 4.2 specifies: "Upon successful completion, a corresponding
// confirm primitive is provided by the M3UA layer to Layer Management."
// Section 4.2.1 says the layer "MAY invoke" indication primitives upon
// successful state changes caused by received ASP Up, ASP Down, ASP Active,
// and ASP Inactive messages. State queries cannot retain a transition that
// starts and ends between calls.
//
// The first call starts delivery; earlier transitions are not queued or
// replayed, and no initial state is sent (RFC 4666 Section 4.3.1). Call this
// accessor from AssociationConfig.Subscribe to receive handshake transitions,
// including the M-ASP_UP and M-ASP_ACTIVE confirms of Sections 4.3.4.1 and
// 4.3.4.3. Use State for the current state.
// Repeated calls return the same channel. Until the first call, state
// indications cannot fill a queue or close the association. This subscription
// is independent of ManagementIndications.
// Committed transitions are delivered even if a newer decision supersedes
// their entry actions. State and ApplicationServerState report the current
// state when queried, which may already be newer than the delivered event.
//
// Delivery never stalls the dispatcher. Once subscribed, the application must
// drain this 16-slot queue: allowing it to overflow closes the association with
// ErrIndicationQueueFull, rather than receiving a partial transition history.
// Read it in a dedicated goroutine if every edge matters.
//
//	states := association.StateChanges()
//	go func() {
//		for st := range states {
//			log.Printf("ASP state: %v", st)
//		}
//		// the channel closes with the association
//	}()
func (c *Association) StateChanges() <-chan State {
	c.muStateEvent.Lock()
	defer c.muStateEvent.Unlock()
	c.stateEventSubscribed = true
	return c.stateEventChan
}

// notifyStateChange delivers a transition without blocking, and cannot send on
// a channel that Close has already closed.
func (c *Association) notifyStateChange(s State) {
	c.muStateEvent.Lock()
	defer c.muStateEvent.Unlock()
	c.notifyStateChangeLocked(s)
}

func (c *Association) notifyStateChangeLocked(s State) {
	if c.stateEventClosed || !c.stateEventSubscribed {
		return
	}

	select {
	case c.stateEventChan <- s:
	default:
		c.closeForIndicationOverflow()
	}
}

// recordStateChange is called under muState at each state commit. Recording
// here, rather than at entry, retains edges overtaken before monitor runs.
// muStateEvent never acquires muState, and overflow starts teardown on another
// goroutine, so neither recording nor delivery waits for a subscriber.
func (c *Association) recordStateChange(s State) {
	c.muStateEvent.Lock()
	defer c.muStateEvent.Unlock()
	if c.stateEventClosed || !c.stateEventSubscribed {
		return
	}
	if len(c.stateEventPending)+len(c.stateEventChan) >= cap(c.stateEventChan) {
		c.closeForIndicationOverflow()
		return
	}
	c.stateEventPending = append(c.stateEventPending, s)
}

// flushStateChanges runs under muState before entry actions, including for a
// stale publication. Only teardown passes final, after SCTP release. Checking
// done under muStateEvent orders delivery against its closure, so pending
// history cannot escape during release. The shared bound is at most 16 events.
func (c *Association) flushStateChanges(final bool) {
	c.muStateEvent.Lock()
	defer c.muStateEvent.Unlock()
	if !final {
		select {
		case <-c.done:
			return
		default:
		}
	}
	for _, state := range c.stateEventPending {
		c.notifyStateChangeLocked(state)
	}
	c.stateEventPending = c.stateEventPending[:0]
}

func (c *Association) closeForIndicationOverflow() {
	if c != nil && c.indicationOverflow.CompareAndSwap(false, true) {
		go func() { _ = c.closeWith(ErrIndicationQueueFull) }()
	}
}

// closeStateChanges closes stateEventChan exactly once, so a caller ranging
// over StateChanges() sees the association end rather than parking forever.
func (c *Association) closeStateChanges() {
	c.muStateEvent.Lock()
	defer c.muStateEvent.Unlock()

	if c.stateEventClosed {
		return
	}
	c.stateEventClosed = true
	close(c.stateEventChan)
}

// AssociationStatus is the SCTP-level status of the association underneath an
// M3UA Association.
//
// RFC 4666 Section 4.2 describes M-SCTP_STATUS as a Layer Management query that
// "supports a Layer Management query of the local status of a particular SCTP
// association", answered by mapping the SCTP layer's own status into a confirm
// primitive; no peer protocol is involved. The values below are that status,
// read from the association at the moment of the call.
//
// The send backlog, RTO parameters, retransmission limit, PR-SCTP result,
// primary path, address lists and individual paths are read separately; this
// is not an atomic snapshot. Paths retain kernel order, omitting a peer address
// removed during the query. If every peer path disappears, the query returns
// the PathInfo error. A Potentially Failed path hidden by PF exposure settings
// is included with its address and state, and zero metrics.
type AssociationStatus struct {
	// TransportCongestion is the most recent periodic local detector snapshot.
	TransportCongestion TransportCongestionState
	// State is the association's SCTP state, as a name (for example
	// "ESTABLISHED"). RFC 9260 Section 4 defines the state machine.
	State string
	// ReceiverWindow is the peer's receiver window as this end tracks it, in
	// octets (RFC 6458 Section 8.2.1, sstat_rwnd): the window the peer last
	// advertised, less the DATA still outstanding (RFC 9260 Section 6.2.1).
	// At zero this end sends no new DATA except zero window probes (RFC 9260
	// Section 6.1, rule A). SendBacklog separately reports the charged send
	// memory; SCTP_STATUS itself does not report the send backlog.
	ReceiverWindow uint32
	// UnackedDataChunks is how many DATA chunks this end has sent and not yet
	// had acknowledged (sstat_unackdata). A number that stays high is the peer,
	// or the path, not keeping up. A peer that has stopped reading shows
	// instead, once its receive buffer is full, as a ReceiverWindow of zero,
	// and this count can then stay as low as the one zero window probe however
	// much DATA waits to be sent. See SendBacklog for the charged send memory.
	UnackedDataChunks uint16
	// PendingDataChunks is how many DATA chunks are pending receipt (RFC 6458
	// Section 8.2.1, sstat_penddata): on Linux, the chunks missing from the
	// peer below the highest TSN received from it (net/sctp/tsnmap.c,
	// sctp_tsnmap_pending, Linux v5.14 and mainline). It is the gap in what
	// the peer has sent. This end's charged send memory is in SendBacklog.
	PendingDataChunks uint16
	// SendBacklog is the separately read send-buffer memory charge and limit
	// (SO_MEMINFO; net/core/sock.c: sk_get_meminfo). It includes overhead,
	// rather than counting payload bytes. Charged can exceed Limit, which
	// equals SocketSendBuffer. Zero means no charged DATA remains: delivered
	// DATA has been acknowledged, not necessarily read by the peer application.
	// See SCTPSendBacklog. Optional sock_diag counters are in SCTPAssocQueues.
	SendBacklog sctp.SendBacklog
	// InboundStreams and OutboundStreams are the stream counts negotiated at
	// association setup. OutboundStreams bounds the stream a message may be
	// sent on; see MaxMessageStreamID.
	InboundStreams  uint16
	OutboundStreams uint16
	// FragmentationPoint is the largest payload that will be sent without
	// being fragmented across DATA chunks, in octets.
	FragmentationPoint uint32
	// RTOInfo contains the association's current RTO parameters (RFC 6458
	// Section 8.1.1). Each path's current RTO is in Paths.
	RTOInfo sctp.RTOInfo
	// AssociationMaxRetrans is the association's current failure threshold,
	// Association.Max.Retrans (RFC 9260 Section 8.1; RFC 6458 Section 8.1.2).
	AssociationMaxRetrans uint16
	// PRSupported reports negotiated PR-SCTP support, rather than the local
	// offer (SCTP_PR_SUPPORTED, RFC 7496 §4.5). See SCTPPRSupported.
	PRSupported bool

	// Primary is the primary peer path from the same SCTP_STATUS read as the
	// association metrics (RFC 6458 Section 8.2.1, verified Erratum 6115).
	Primary sctp.PathInfo
	// Paths contains every live peer path (RFC 6458 Sections 9.3 and 8.2.2).
	// PathInfo.SRTTTicks is Linux's raw kernel-tick value, not milliseconds.
	// Paths[i].RTO is that path's current RTO and can lie outside RTOInfo's
	// bounds after a change. An RTT measurement applies both bounds; a timeout
	// doubles the current RTO and caps it at Max, without clamping to Min.
	// See SetSCTPRTOInfo for Linux's per-path and T5-shutdown-guard limits.
	Paths []sctp.PathInfo
	// LocalAddrs contains the live local addresses (RFC 6458 Section 9.5).
	LocalAddrs *sctp.Addr
}

// associationStateName renders an SCTP association state as the name the
// kernel's enum gives it.
//
// Written against the named constants rather than the numbers: the enum in
// linux/sctp.h begins at SCTP_EMPTY, not SCTP_CLOSED, so a table numbered from
// CLOSED = 0 is off by one throughout and reports an established association as
// COOKIE_ECHOED. The dependency documents that trap on the constant block.
func associationStateName(s sctp.AssocState) string {
	switch s {
	case sctp.StateEmpty:
		return "EMPTY"
	case sctp.StateClosed:
		return "CLOSED"
	case sctp.StateCookieWait:
		return "COOKIE-WAIT"
	case sctp.StateCookieEchoed:
		return "COOKIE-ECHOED"
	case sctp.StateEstablished:
		return "ESTABLISHED"
	case sctp.StateShutdownPending:
		return "SHUTDOWN-PENDING"
	case sctp.StateShutdownSent:
		return "SHUTDOWN-SENT"
	case sctp.StateShutdownReceived:
		return "SHUTDOWN-RECEIVED"
	case sctp.StateShutdownAckSent:
		return "SHUTDOWN-ACK-SENT"
	default:
		return fmt.Sprintf("unknown(%d)", int32(s))
	}
}

// AssociationStatus reports the SCTP association's own status, which is what
// RFC 4666 Section 4.2 calls an M-SCTP_STATUS request and its confirm. No M3UA
// peer protocol is invoked: the answer comes from the local SCTP layer.
//
// setUpSocket has always read this at construction and kept only the negotiated
// outbound stream count, discarding the rest, so an operator had no way to see
// the round-trip time, the retransmission timeout, or the queue depths of an
// association they were running. Those are exactly the numbers that distinguish
// a link that is slow from one that is failing.
//
// It returns an error once the association is gone.
func (c *Association) AssociationStatus() (*AssociationStatus, error) {
	if c.sctpConn == nil {
		return nil, ErrAssociationClosed
	}

	r, err := c.sctpConn.Status()
	if err != nil {
		return nil, err
	}

	local, err := c.sctpConn.LocalAddrs()
	if err != nil {
		return nil, err
	}
	peers, err := c.sctpConn.PeerAddrs()
	if err != nil {
		return nil, err
	}
	paths, err := peerPathInfos(peers, c.sctpConn.PathInfo)
	if err != nil {
		return nil, err
	}
	rto, err := c.SCTPRTOInfo()
	if err != nil {
		return nil, err
	}
	maxRetrans, err := c.SCTPAssociationMaxRetrans()
	if err != nil {
		return nil, err
	}

	prSupported, err := c.SCTPPRSupported()
	if err != nil {
		return nil, err
	}
	backlog, err := c.sctpConn.SendBacklog()
	if err != nil {
		return nil, err
	}

	return &AssociationStatus{
		State:                 associationStateName(r.State),
		ReceiverWindow:        r.PeerRwnd,
		UnackedDataChunks:     r.Unacked,
		PendingDataChunks:     r.Pending,
		SendBacklog:           *backlog,
		TransportCongestion:   c.TransportCongestion(),
		InboundStreams:        r.InStreams,
		OutboundStreams:       r.OutStreams,
		FragmentationPoint:    r.FragmentationPoint,
		RTOInfo:               *rto,
		AssociationMaxRetrans: maxRetrans,
		PRSupported:           prSupported,
		Primary:               r.Primary,
		Paths:                 paths,
		LocalAddrs:            local,
	}, nil
}

// SocketReceiveBuffer reports the association's socket receive buffer size, in
// bytes, as the kernel reads SO_RCVBUF back: the size that took effect, not the
// SCTPConfig.SocketReceiveBuffer that was requested.
//
// On Linux the two differ. socket(7): the kernel doubles a requested size "to
// allow space for bookkeeping overhead", and "this doubled value is returned by
// getsockopt(2)", after capping the request at net.core.rmem_max. A 1 MiB
// request therefore reads back as 2 MiB, and one above the cap as twice the
// cap, which is how an operator sees that the cap applied. A socket left at the
// default reports net.core.rmem_default undoubled, which can be more than a
// capped request gives, so compare the two before concluding that a request
// enlarged anything. The receive window the association announced at setup
// was half the size reported here, but never below the 1500 octets RFC 9260
// Sections 3.3.2 and 3.3.3 require.
//
// It returns an error once the association is gone.
func (c *Association) SocketReceiveBuffer() (int, error) {
	if c.sctpConn == nil {
		return 0, ErrAssociationClosed
	}
	return c.sctpConn.ReadBuffer()
}

// SocketSendBuffer reports the association's socket send buffer size, in bytes,
// as the kernel reads SO_SNDBUF back. As with SocketReceiveBuffer, Linux
// reports twice the requested SCTPConfig.SocketSendBuffer, capped at twice
// net.core.wmem_max, and net.core.wmem_default for a socket left at the
// default.
//
// It returns an error once the association is gone.
func (c *Association) SocketSendBuffer() (int, error) {
	if c.sctpConn == nil {
		return 0, ErrAssociationClosed
	}
	return c.sctpConn.WriteBuffer()
}

// ManagementIndicationKind identifies the Layer Management indication a
// ManagementIndication carries, including local implementation reports.
type ManagementIndicationKind uint8

const (
	// ManagementNotify is the M-NOTIFY indication of RFC 4666 Section 1.6.3:
	// "M3UA reports that it has received a Notify message from its peer."
	ManagementNotify ManagementIndicationKind = iota
	// ManagementError is the M-ERROR indication: "M3UA reports that it has
	// received an Error message from its peer or that a local operation has
	// been unsuccessful."
	ManagementError
	// ManagementSCTPRestart is the M-SCTP_RESTART indication: "M3UA informs LM
	// that an SCTP restart indication has been received."
	ManagementSCTPRestart
	// ManagementSCTPRelease is the M-SCTP_RELEASE indication/confirm emitted
	// when the association is released locally, remotely, or by failure.
	ManagementSCTPRelease
	// ManagementSCTPStatus reports an SCTP path change to Layer Management
	// (RFC 4666 Section 1.6.3; RFC 9260 Section 11.2.3).
	ManagementSCTPStatus
	// ManagementDataQueueCongestion is the implementation indication for local
	// inbound queue onset, end, or scope tracking loss (RFC 4666 Section 1.4.6).
	ManagementDataQueueCongestion
	// ManagementTransportCongestion is the implementation indication for local
	// outbound transport pressure (RFC 4666 §§1.4.6, 4.5.2.1).
	ManagementTransportCongestion
	// ManagementASPWithdrawal reports service withdrawn by an unsolicited
	// ASP Up, Down or Inactive Ack (RFC 4666 §§4.3.4.1, 4.3.4.1.2,
	// 4.3.4.2, 4.3.4.4 and 4.3.4.4.1). It is an implementation indication,
	// not a primitive defined by §1.6.3. ASKeys names only affected active
	// memberships; it may be empty when the prior state was inactive or down.
	// Local confirmations and owed duplicates do not produce this report.
	ManagementASPWithdrawal
	// ManagementASPActivation reports a validated ASP Active Ack accepted without
	// an outstanding activation request (RFC 4666 §§3.8.1, 4.3.4.3). The
	// application decides whether to retain the grant or request ASP Inactive.
	ManagementASPActivation
	// ManagementCongestionProfileMismatch reports the first accepted DATA profile mismatch.
	// Subsequent mismatches update CongestionProfileDiagnostics without another primitive.
	ManagementCongestionProfileMismatch
	// ManagementCongestionPublication reports automatic optional submission state.
	ManagementCongestionPublication
)

// String names the indication as RFC 4666 Section 1.6.3 does, or uses an
// implementation-specific name for local reports.
func (k ManagementIndicationKind) String() string {
	switch k {
	case ManagementCongestionPublication:
		return "CONGESTION-PUBLICATION"
	case ManagementNotify:
		return "M-NOTIFY"
	case ManagementError:
		return "M-ERROR"
	case ManagementSCTPRestart:
		return "M-SCTP_RESTART"
	case ManagementSCTPRelease:
		return "M-SCTP_RELEASE"
	case ManagementCongestionProfileMismatch:
		return "CONGESTION-PROFILE-MISMATCH"
	case ManagementTransportCongestion:
		return "TRANSPORT-CONGESTION"
	case ManagementSCTPStatus:
		return "M-SCTP_STATUS"
	case ManagementDataQueueCongestion:
		return "DATA-QUEUE-CONGESTION"
	case ManagementASPWithdrawal:
		return "ASP-WITHDRAWAL"
	case ManagementASPActivation:
		return "ASP-ACTIVATION"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(k))
	}
}

func causeDescription(cause error) string {
	if cause == nil {
		return "SCTP association released"
	}
	return cause.Error()
}

// ManagementIndication is one report from the M3UA layer to Layer Management.
//
// Which fields carry meaning depends on Kind; the rest are zero. Description is
// always set. Standard indications use RFC names; local congestion reports use
// implementation names, so an indication can be logged without a lookup table.
type ManagementIndication struct {
	// CongestionPublication is an owned automatic submission observation.
	CongestionPublication *CongestionPublicationState
	Kind                  ManagementIndicationKind
	// PreviousState is the local ASP procedure state before an unsolicited
	// ASP Up, Down, Active or Inactive acknowledgement report. For IPSP DE it
	// is the TrafficToLocal state, not the independently controlled peer state.
	// Set for ManagementASPWithdrawal and ManagementASPActivation.
	PreviousState State
	// PreviousIPSPState records both directions before those reports on an
	// IPSP. Shared ASPSM withdrawals may affect scopes in both directions.
	// Zero for an ASP.
	PreviousIPSPState IPSPState
	// CongestionProfileMismatch is set only on the first DATA mismatch indication.
	CongestionProfileMismatch *DataCongestionProfileMismatch
	// DataQueueCongestion is set only for ManagementDataQueueCongestion.
	// The indication owns this copy and its wire scope.
	DataQueueCongestion *DataQueueCongestionIndication
	// TransportCongestion is the local detector snapshot for ManagementTransportCongestion or ManagementSCTPRestart.
	TransportCongestion *TransportCongestionState
	// PeerAddrChange is set only for ManagementSCTPStatus. The indication owns
	// this copy of the SCTP notification (RFC 6458 Section 6.1.2).
	PeerAddrChange *sctp.PeerAddrChange
	// Association is the stable Endpoint-local identity of the Association that
	// produced this indication. Zero means the Association was not owned by an
	// Endpoint.
	Association AssociationID

	// ASKeys is the complete exact Application Server scope, including Network
	// Appearance and contextless-AS presence. The slice is owned by the
	// indication. For ManagementASPWithdrawal these are previously active scopes lost to the
	// unsolicited assertion, excluding local deactivation confirmations. For
	// ManagementASPActivation these are the accepted unsolicited grant scopes.
	ASKeys []ASKey

	// StatusType and StatusInfo are the two halves of the Status parameter of
	// a received Notify (RFC 4666 Section 3.8.2). Set for ManagementNotify.
	StatusType uint16
	StatusInfo uint16

	// ErrorCode is the Error Code of a received Error message (Section 3.8.1).
	// Set for ManagementError.
	ErrorCode uint32

	// DiagnosticInformation is the received ERR explanation (RFC 4666 §§3.8.1,
	// 4.2), set only for ManagementError. Nil means absent; a non-nil empty
	// slice means present and empty. The indication owns the bytes.
	DiagnosticInformation []byte

	// InfoString is the received NTFY explanation (RFC 4666 §§3.8.2, 4.2),
	// set only for ManagementNotify. Nil means absent; a non-nil empty slice
	// means present and empty. The indication owns the bytes.
	InfoString []byte

	// RoutingContexts is the complete Application Server scope of the
	// indication. For ManagementASPWithdrawal and ManagementASPActivation it contains only numeric labels
	// from ASKeys; a contextless AS is represented only in ASKeys. For
	// ManagementNotify it contains every explicitly named
	// Routing Context, or the configured AS memberships inferred under RFC 4666
	// Section 4.3.4.5 when NTFY omitted the parameter. For ManagementError it
	// contains every Routing Context the peer explicitly named, exactly as it
	// named them: Section 3.8.1 requires an "Invalid Routing Context" error to
	// carry "the invalid Routing Context(s)", which by definition resolve to no
	// configured Application Server, so this is the exact wire scope and never
	// the resolved membership reported in ASKeys.
	//
	// Every named context is reported, not the first one. RFC 4666 Errata ID
	// 2065 asks for the parameter to be Conditional rather than Optional in
	// Notify for the same reason: when a second ASP becomes active for one of
	// several Application Servers, the Notify names which one, "allow[ing] the
	// first ASP to become inactive only for that particular Application Server,
	// rather than all of them" — and a peer may name several at once.
	//
	// The slice is owned by the indication and may be retained or modified by
	// the caller.
	RoutingContexts []uint32

	// ASPIdentifier is the ASP the indication concerns, valid only when
	// ASPIdentifierSet is true. Set for ManagementNotify: Section 3.8.2 lists
	// it Conditional, and an "Alternate ASP Active" notification uses it to name
	// the ASP that took the traffic over.
	ASPIdentifier    uint32
	ASPIdentifierSet bool

	// NetworkAppearance is the network the indication concerns, valid only when
	// NetworkAppearanceSet is true. Section 3.8.1 makes it Mandatory for the
	// "Invalid Network Appearance" error, which "MUST be included in the
	// Network Appearance parameter".
	NetworkAppearance    uint32
	NetworkAppearanceSet bool

	// AffectedDestinations are the destinations an Error concerns, empty when it
	// named none. Each entry keeps one Affected Point Code together with its
	// Mask and the exact Network Appearance and Routing Context scope the peer
	// named it in. Section 3.8.1 on "Destination Status Unknown": "the invalid
	// or unauthorized Point Code(s) MUST be included along with the Network
	// Appearance and/or Routing Context associated with the Point Code(s)."
	//
	// The Mask is part of the destination rather than decoration: Section 3.4.1
	// gives the parameter a Mask octet per point code, and a non-zero Mask names
	// a contiguous range instead of the single code beside it. The slice is
	// owned by the indication.
	AffectedDestinations []AffectedDestination

	// Cause is the local failure reported by M-ERROR, M-SCTP_RELEASE or an
	// automatic publication attempt. A peer
	// Error message has ErrorCode instead and leaves Cause nil.
	Cause error

	// Description names the status or the error code in the RFC's own words.
	Description string
}

// routingContextsOf reports every Routing Context a management message named,
// as an owned copy.
//
// An empty result means the peer named none that decoded: a value that is not a
// whole number of 32-bit words yields nothing, and inferring anything from it
// would report Application Servers the peer never referred to.
func routingContextsOf(p *params.Param) []uint32 {
	if p == nil {
		return nil
	}
	return append([]uint32(nil), p.RoutingContexts()...)
}

// uint32ParamOf reports a single-word parameter's value, and whether it decoded.
// The accessors return zero for a mismatched tag, which is a real value for
// every one of these fields, so the tag is checked here instead.
func uint32ParamOf(p *params.Param, tag uint16, read func(*params.Param) uint32) (uint32, bool) {
	if p == nil || p.Tag != tag {
		return 0, false
	}
	return read(p), true
}

// ManagementIndications subscribes to the M3UA to Layer Management indications
// of RFC 4666 Section 1.6.3 and returns a channel closed when the association ends.
//
// Section 4.2: "M-NOTIFY indication and M-ERROR indication primitives indicate
// to Layer Management the notification or error information contained in a
// received M3UA Notify or Error message, respectively." Both messages were
// decoded correctly and then written to a log line and dropped, so the
// information reached an operator reading logs and nothing else: an application
// could not see that the peer had reported AS-INACTIVE, or Insufficient ASP
// Resources, or refused something with an error code.
//
// The first call starts delivery; earlier indications are not queued or
// replayed. Call this accessor from AssociationConfig.Subscribe to receive
// the peer's handshake-time NTFY and ERR indications. Use State for the current
// ASP/IPSP state. Repeated calls return the same channel. Until the first call,
// management indications cannot fill a queue or close the association. This
// subscription is independent of StateChanges. Admitted ASP callers retain
// delivery for their deferred failure reports after teardown; the last such
// caller closes the channel. Teardown does not wait for those callers.
//
// SCTP path indications keep the reader's order among M3UA messages and SCTP
// restarts. The reader may wait for the ordered dispatcher handoff; indication
// delivery never waits for the application. Once subscribed, the application
// must drain this 64-slot queue: allowing it to overflow closes the association
// with ErrIndicationQueueFull, rather than silently losing management
// indications.
//
//	indications := association.ManagementIndications()
//	go func() {
//		for ind := range indications {
//			log.Printf("%v: %s", ind.Kind, ind.Description)
//		}
//	}()
func (c *Association) ManagementIndications() <-chan *ManagementIndication {
	c.muMgmt.Lock()
	defer c.muMgmt.Unlock()
	c.mgmtSubscribed = true
	return c.mgmtChan
}

// notifyManagement delivers an indication without blocking, and cannot send on
// a channel that Close has already closed.
func (c *Association) notifyManagement(ind *ManagementIndication) {
	if ind == nil {
		return
	}
	c.muMgmt.Lock()
	defer c.muMgmt.Unlock()

	if c.mgmtClosed || !c.mgmtSubscribed {
		return
	}
	snapshot := *ind
	if ind.CongestionPublication != nil {
		p := clonePublicationState(*ind.CongestionPublication)
		snapshot.CongestionPublication = &p
	}
	snapshot.DiagnosticInformation = bytes.Clone(ind.DiagnosticInformation)
	snapshot.InfoString = bytes.Clone(ind.InfoString)
	if ind.CongestionProfileMismatch != nil {
		mismatch := *ind.CongestionProfileMismatch
		mismatch.Scope = mismatch.Scope.clone()
		snapshot.CongestionProfileMismatch = &mismatch
	}
	if ind.DataQueueCongestion != nil {
		congestion := *ind.DataQueueCongestion
		congestion.Scope = congestion.Scope.clone()
		snapshot.DataQueueCongestion = &congestion
	}
	if ind.TransportCongestion != nil {
		state := *ind.TransportCongestion
		snapshot.TransportCongestion = &state
	}
	if ind.PeerAddrChange != nil {
		change := *ind.PeerAddrChange
		snapshot.PeerAddrChange = &change
	}
	snapshot.Association = c.ID()
	snapshot.ASKeys = append([]ASKey(nil), ind.ASKeys...)
	snapshot.RoutingContexts = append([]uint32(nil), ind.RoutingContexts...)
	snapshot.AffectedDestinations = append(
		[]AffectedDestination(nil), ind.AffectedDestinations...,
	)

	select {
	case c.mgmtChan <- &snapshot:
	default:
		c.closeForIndicationOverflow()
	}
}

// closeManagement requests mgmtChan closure. Admitted ASP callers publish
// their deferred reports before the channel closes; teardown never waits on them.
func (c *Association) closeManagement() {
	c.muMgmt.Lock()
	defer c.muMgmt.Unlock()

	c.mgmtClosing = true
	c.closeManagementIfIdleLocked()
}

func (c *Association) closeManagementIfIdleLocked() {
	if c.mgmtClosed || !c.mgmtClosing || c.aspProcedureReports != 0 {
		return
	}
	c.mgmtClosed = true
	close(c.mgmtChan)
}
