// Copyright 2018-2024 go-m3ua authors. All rights reserved.
// Use of this source code is governed by a MIT-style license that can be
// found in the LICENSE file.

package m3ua

import (
	"cmp"
	"container/list"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/gomaja/go-ctxsync"
)

type aspRouteRangeKey struct {
	signallingGateway SignallingGatewayID
	mtpRoute          MTPRouteID
	pointCode         uint32
	mask              uint8
}

type aspRouteStateBudgetKey struct {
	signallingGateway SignallingGatewayID
	mtpRoute          MTPRouteID
}

type aspAvailabilityRecord struct {
	availability DestinationAvailability
	sequence     uint64
}

type aspCongestionRecord struct {
	congested bool
	level     uint8
	levelSet  bool
	sequence  uint64
}

type aspDestinationStatus struct {
	receivedUnknown    bool
	transportLevel     uint8
	transportUnknown   bool
	availability       DestinationAvailability
	congested          bool
	congestionLevel    uint8
	congestionLevelSet bool
}

type aspRouteUpdateKind uint8

const (
	aspRouteAvailabilityUpdate aspRouteUpdateKind = iota + 1
	aspRouteCongestionUpdate
)

type aspRouteUpdate struct {
	kind               aspRouteUpdateKind
	availability       DestinationAvailability
	congested          bool
	congestionLevel    uint8
	congestionLevelSet bool
}

type aspDerivedRangeKey struct {
	mtpRoute  MTPRouteID
	pointCode uint32
	mask      uint8
}

type aspDerivedStatusNode struct {
	children  [2]int
	status    aspDestinationStatus
	statusSet bool
}

type aspDerivedStatusTree struct {
	nodes []aspDerivedStatusNode
}

type aspRouteStateIndexNode struct {
	children     [2]*aspRouteStateIndexNode
	availability map[SignallingGatewayID]aspAvailabilityRecord
	congestion   map[SignallingGatewayID]aspCongestionRecord
}

type aspGatewayRouteSnapshot struct {
	id           SignallingGatewayID
	capable      bool
	hasTransport bool
	config       aspSignallingGatewayConfig
}

type aspTransferFlowLock struct {
	mu         ctxsync.Mutex
	references int
}

// maxIdleTransferFlowLocks bounds the released flow locks kept for reuse.
const maxIdleTransferFlowLocks = 64

// aspRoutes owns ASP-wide route state. RFC 4666 Section 4.5.2.2 scopes SSNM
// updates to the originating SG, while Section 1.3.2.5 requires the ASP to
// derive one destination state from all such routes.
type aspRoutes struct {
	statusProcedures            map[mtpStatusKey]*list.Element
	transportStatusResetPending atomic.Bool
	statusLRU                   *list.List
	methods                     *congestionMethodConfig
	mu                          sync.RWMutex

	config      aspRoutingConfig
	ssnm        *ssnmState
	statusMarks *mtpStatusMarks
	// applyResolved, when set, runs in apply between resolving a report's
	// route ranges and taking the routing write lock. Tests use it to detach
	// the Association in that window; it is nil otherwise.
	applyResolved func()

	associations              map[*Association]SGPIdentity
	associationsBySGP         map[SGPIdentity]map[*Association]struct{}
	associationEligibleRoutes map[*Association]map[MTPRouteID]struct{}
	associationCapabilities   map[*Association]map[MTPRouteID][]aspRouteCapability
	associationOrder          map[*Association]uint64
	nextAssociationOrder      uint64
	availability              map[aspRouteRangeKey]aspAvailabilityRecord
	congestion                map[aspRouteRangeKey]aspCongestionRecord
	// stateIndex mirrors the bounded records above in point-code prefix form,
	// avoiding a full record scan for every derived leaf on each SSNM update.
	stateIndex                       map[MTPRouteID]*aspRouteStateIndexNode
	stateRecordsPerRoute             map[aspRouteStateBudgetKey]int
	stateRecordsPerSignallingGateway map[SignallingGatewayID]int
	stateRecordCount                 int
	derived                          map[MTPRouteID]map[aspDerivedRangeKey]aspDestinationStatus
	sequence                         uint64
	transportRevision                uint64
	transferFlows                    map[aspTransferFlowKey]*list.Element
	transferFlowLRU                  *list.List
	// transferSequences serializes concurrent MTP-TRANSFER requests sharing
	// one RFC 4666 Section 3.3.1 traffic flow. In broadcast mode this ensures
	// every selected SGP observes the same order, as Appendix A.2.2 requires
	// when minimizing missequencing.
	transferSequenceMu sync.Mutex
	transferSequences  map[aspTransferFlowKey]*aspTransferFlowLock
	// idleTransferFlowLocks keeps released flow locks for reuse, so an
	// uncontended transfer does not allocate one per request.
	idleTransferFlowLocks []*aspTransferFlowLock

	indicationMu      sync.Mutex
	indications       chan *MTPIndication
	indicationsClosed bool
	resyncPending     bool
}

func newASPRoutes(config *ASPConfig) (*aspRoutes, error) {
	snapshot, err := snapshotASPConfig(config)
	if err != nil {
		return nil, err
	}
	queueSize := snapshot.mtpIndicationQueueSize
	if queueSize <= 0 {
		queueSize = DefaultMTPIndicationQueueSize
	}
	routes := &aspRoutes{
		config:                           snapshot,
		statusMarks:                      &mtpStatusMarks{config: snapshot},
		associations:                     make(map[*Association]SGPIdentity),
		associationsBySGP:                make(map[SGPIdentity]map[*Association]struct{}),
		associationEligibleRoutes:        make(map[*Association]map[MTPRouteID]struct{}),
		associationCapabilities:          make(map[*Association]map[MTPRouteID][]aspRouteCapability),
		associationOrder:                 make(map[*Association]uint64),
		availability:                     make(map[aspRouteRangeKey]aspAvailabilityRecord),
		congestion:                       make(map[aspRouteRangeKey]aspCongestionRecord),
		stateIndex:                       make(map[MTPRouteID]*aspRouteStateIndexNode, len(snapshot.mtpRoutes)),
		stateRecordsPerRoute:             make(map[aspRouteStateBudgetKey]int),
		stateRecordsPerSignallingGateway: make(map[SignallingGatewayID]int),
		derived:                          make(map[MTPRouteID]map[aspDerivedRangeKey]aspDestinationStatus, len(snapshot.mtpRoutes)),
		transferFlows:                    make(map[aspTransferFlowKey]*list.Element),
		transferFlowLRU:                  list.New(),
		transferSequences:                make(map[aspTransferFlowKey]*aspTransferFlowLock),
		idleTransferFlowLocks:            make([]*aspTransferFlowLock, 0, maxIdleTransferFlowLocks),
		indications:                      make(chan *MTPIndication, queueSize),
	}
	for _, mtpRoute := range snapshot.mtpRoutes {
		routes.stateIndex[mtpRoute.id] = &aspRouteStateIndexNode{}
		routes.derived[mtpRoute.id] = map[aspDerivedRangeKey]aspDestinationStatus{{
			mtpRoute:  mtpRoute.id,
			pointCode: mtpRoute.destinationPointCode,
			mask:      mtpRoute.mask,
		}: {availability: DestinationUnavailable}}
	}
	return routes, nil
}

// routingConfigured reports whether this ASP Endpoint owns an outbound route
// inventory. Without one the application selects its own outbound candidates
// and the Endpoint keeps only peer, Application Server and procedure state.
func (r *aspRoutes) routingConfigured() bool {
	return r != nil && r.config.routingConfigured
}

// peerInventoryConfigured reports whether this ASP Endpoint provisions peers.
// Without one its Associations are standalone and need no SGP identity.
func (r *aspRoutes) peerInventoryConfigured() bool {
	return r != nil && len(r.config.sgpByIdentity) > 0
}

func (r *aspRoutes) attach(association *Association) bool {
	if r == nil || association == nil {
		return false
	}
	// An ASP Endpoint that provisions no peer remains usable for the existing
	// standalone single-Association APIs. It owns no Endpoint-level state.
	if !r.peerInventoryConfigured() {
		return true
	}
	// A provisioned Endpoint authorizes only what it provisioned. A failed
	// lookup is a rejection, never a fall back to the permissive standalone
	// path above.
	if err := r.validateAssociationConfig(association.cfg); err != nil {
		return false
	}
	identity := *association.cfg.PeerSGP

	r.mu.Lock()
	r.associations[association] = identity
	r.statusMarks.mu.Lock()
	r.statusMarks.associationLocked(association, nil)
	r.statusMarks.mu.Unlock()
	r.nextAssociationOrder++
	r.associationOrder[association] = r.nextAssociationOrder
	if r.associationsBySGP[identity] == nil {
		r.associationsBySGP[identity] = make(map[*Association]struct{})
	}
	r.associationsBySGP[identity][association] = struct{}{}
	capabilities := r.eligibleAssociationCapabilitiesLocked(association, identity)
	r.associationCapabilities[association] = capabilities
	eligibleRoutes := aspCapabilityRouteSet(capabilities)
	r.associationEligibleRoutes[association] = eligibleRoutes
	r.retireRouteStatusProceduresLocked(eligibleRoutes)
	indications := r.recomputeLocked(eligibleRoutes)
	r.publish(indications)
	r.mu.Unlock()
	return true
}

func (r *aspRoutes) detach(association *Association) {
	if r == nil || association == nil {
		return
	}
	r.mu.Lock()
	identity, exists := r.associations[association]
	affectedMTPRoutes := r.associationEligibleRoutes[association]
	if exists {
		r.statusMarks.mu.Lock()
		r.statusMarks.associationLocked(association, nil)
		r.statusMarks.mu.Unlock()
		delete(r.associations, association)
		delete(r.associationEligibleRoutes, association)
		delete(r.associationCapabilities, association)
		delete(r.associationOrder, association)
		r.invalidateAssociationTransferFlowsLocked(association)
		delete(r.associationsBySGP[identity], association)
		if len(r.associationsBySGP[identity]) == 0 {
			delete(r.associationsBySGP, identity)
		}
		if !r.signallingGatewayAttachedLocked(identity.SignallingGateway) {
			if affectedMTPRoutes == nil {
				affectedMTPRoutes = make(map[MTPRouteID]struct{})
			}
			for _, gateway := range r.config.signallingGateways {
				if gateway.id != identity.SignallingGateway {
					continue
				}
				for _, sgp := range gateway.sgps {
					for _, mtpRoute := range sgp.routeOrder {
						affectedMTPRoutes[mtpRoute] = struct{}{}
					}
				}
				break
			}
			r.reclaimSignallingGatewayStateLocked(identity.SignallingGateway)
		}
	}
	r.retireRouteStatusProceduresLocked(affectedMTPRoutes)
	indications := r.recomputeLocked(affectedMTPRoutes)
	r.publish(indications)
	r.mu.Unlock()
}

type aspRouteCapability struct {
	candidate aspRouteCandidate
	as        ASKey
}

func (r *aspRoutes) eligibleAssociationCapabilitiesLocked(association *Association, identity SGPIdentity) map[MTPRouteID][]aspRouteCapability {
	eligible := make(map[MTPRouteID][]aspRouteCapability)
	sgp, exists := r.config.sgpByIdentity[identity]
	if !exists {
		return eligible
	}
	for _, route := range sgp.routeOrder {
		// Every candidate matters: a destination may be unavailable through
		// the first active AS and reachable only through a later one.
		for _, candidate := range sgp.candidatesFor(route) {
			r.config.visitASKeys(association, identity, candidate.applicationServer, func(key ASKey) bool {
				if !aspAssociationEligibleForAS(association, key) {
					return true
				}
				eligible[route] = append(eligible[route], aspRouteCapability{candidate, key})
				return false
			})
		}
	}
	return eligible
}

func aspCapabilityRouteSet(capabilities map[MTPRouteID][]aspRouteCapability) map[MTPRouteID]struct{} {
	routes := make(map[MTPRouteID]struct{}, len(capabilities))
	for route := range capabilities {
		routes[route] = struct{}{}
	}
	return routes
}

// eligibleCandidate reports the first candidate of one MTP Route that one
// Association can carry now, and the wire scope it carries it in.
//
// The order is the route's own: candidates come from the route's paths in
// reference order, and within a path from its Application Server preference
// order, so the first one that is bound and active is the one that SGP uses.
func (c aspRoutingConfig) eligibleCandidate(
	association *Association,
	identity SGPIdentity,
	mtpRoute MTPRouteID,
) (aspRouteCandidate, ASKey, bool) {
	sgp, provisioned := c.sgpByIdentity[identity]
	if !provisioned {
		return aspRouteCandidate{}, ASKey{}, false
	}
	for _, candidate := range sgp.candidatesFor(mtpRoute) {
		var eligible ASKey
		found := false
		c.visitASKeys(association, identity, candidate.applicationServer, func(key ASKey) bool {
			if aspAssociationEligibleForAS(association, key) {
				eligible, found = key, true
				return false
			}
			return true
		})
		if found {
			return candidate, eligible, true
		}
	}
	return aspRouteCandidate{}, ASKey{}, false
}

func changedASPAssociationRoutes(
	previous map[MTPRouteID]struct{},
	current map[MTPRouteID]struct{},
) map[MTPRouteID]struct{} {
	changed := make(map[MTPRouteID]struct{})
	for mtpRoute := range previous {
		if _, exists := current[mtpRoute]; !exists {
			changed[mtpRoute] = struct{}{}
		}
	}
	for mtpRoute := range current {
		if _, exists := previous[mtpRoute]; !exists {
			changed[mtpRoute] = struct{}{}
		}
	}
	return changed
}

func (r *aspRoutes) signallingGatewayAttachedLocked(signallingGateway SignallingGatewayID) bool {
	for identity, associations := range r.associationsBySGP {
		if identity.SignallingGateway == signallingGateway && len(associations) > 0 {
			return true
		}
	}
	return false
}

func (r *aspRoutes) reclaimSignallingGatewayStateLocked(signallingGateway SignallingGatewayID) {
	for key := range r.availability {
		if key.signallingGateway == signallingGateway {
			delete(r.availability, key)
		}
	}
	for key := range r.congestion {
		if key.signallingGateway == signallingGateway {
			delete(r.congestion, key)
		}
	}
	r.rebuildRouteStateAccountingLocked()
	r.rebuildRouteStateIndexLocked()
}

func (r *aspRoutes) rebuildRouteStateAccountingLocked() {
	r.stateRecordsPerRoute = make(map[aspRouteStateBudgetKey]int)
	r.stateRecordsPerSignallingGateway = make(map[SignallingGatewayID]int)
	r.stateRecordCount = 0
	for key := range r.availability {
		r.recordRouteStateAccountingLocked(key)
	}
	for key := range r.congestion {
		r.recordRouteStateAccountingLocked(key)
	}
}

func (r *aspRoutes) recordRouteStateAccountingLocked(key aspRouteRangeKey) {
	budgetKey := aspRouteStateBudgetKey{
		signallingGateway: key.signallingGateway,
		mtpRoute:          key.mtpRoute,
	}
	r.stateRecordsPerRoute[budgetKey]++
	r.stateRecordsPerSignallingGateway[key.signallingGateway]++
	r.stateRecordCount++
}

func (r *aspRoutes) rebuildRouteStateIndexLocked() {
	r.stateIndex = make(map[MTPRouteID]*aspRouteStateIndexNode, len(r.config.mtpRoutes))
	for _, mtpRoute := range r.config.mtpRoutes {
		r.stateIndex[mtpRoute.id] = &aspRouteStateIndexNode{}
	}
	for key, record := range r.availability {
		r.indexAvailabilityRecordLocked(key, record)
	}
	for key, record := range r.congestion {
		r.indexCongestionRecordLocked(key, record)
	}
}

func (r *aspRoutes) apply(
	association *Association,
	statuses []*destinationStatus,
	update aspRouteUpdate,
	fence ...receivedForgetFence,
) error {
	if r == nil || association == nil || len(statuses) == 0 {
		return nil
	}
	r.mu.RLock()
	identity, exists := r.associations[association]
	r.mu.RUnlock()
	if !exists {
		return nil
	}
	sgp, exists := r.config.sgpByIdentity[identity]
	if !exists {
		return nil
	}

	// Which route ranges the report names depends on the compiled inventory,
	// which never changes once an Association can reach it, on the report,
	// and on the Association's own configuration and registration bindings,
	// which its own locks guard and the routing lock never did. So it is
	// resolved before the routing write lock is taken, and the lock that
	// every MTPTransfer waits on covers only the budget checks, the writes and
	// the recompute. Reports from two SGPs of one SG are therefore written in
	// the order they reach the lock, which a large report resolving slowly can
	// change by its resolution time; RFC 4666 orders no messages across
	// Associations, and delivery to this point never guaranteed one.
	affectedMTPRoutes := make(map[MTPRouteID]struct{})
	pendingKeys := r.config.reportRanges(association, identity, sgp, statuses, affectedMTPRoutes)
	if r.applyResolved != nil {
		r.applyResolved()
	}

	r.mu.Lock()
	if len(fence) > 0 && !fence[0].current() {
		r.mu.Unlock()
		return errReceivedBeforeForget
	}
	// The Association may have detached, or reattached under another identity,
	// while the ranges were resolved; the report then belongs to no route of
	// this registry, exactly as when it arrives after detach.
	if current, attached := r.associations[association]; !attached || current != identity {
		r.mu.Unlock()
		return nil
	}
	// Refuse the whole report before writing any of it if it would take a
	// route, an SG or the Endpoint over its record budget.
	newRecordsPerRoute := make(map[aspRouteStateBudgetKey]int)
	newRecordsPerSignallingGateway := make(map[SignallingGatewayID]int)
	newRecordCount := 0
	for _, key := range pendingKeys {
		if r.hasRouteStateRecordLocked(key, update.kind) {
			continue
		}
		budgetKey := aspRouteStateBudgetKey{
			signallingGateway: key.signallingGateway,
			mtpRoute:          key.mtpRoute,
		}
		if r.stateRecordsPerRoute[budgetKey]+newRecordsPerRoute[budgetKey]+1 >
			r.config.maxSSNMStateRecordsPerRoute {
			r.mu.Unlock()
			return fmt.Errorf("%w: SG %q MTP Route %q would exceed the %d-record limit",
				ErrASPRouteStateLimit,
				budgetKey.signallingGateway,
				budgetKey.mtpRoute,
				r.config.maxSSNMStateRecordsPerRoute)
		}
		if r.stateRecordsPerSignallingGateway[budgetKey.signallingGateway]+
			newRecordsPerSignallingGateway[budgetKey.signallingGateway]+1 >
			r.config.maxSSNMStateRecordsPerSignallingGateway {
			r.mu.Unlock()
			return fmt.Errorf("%w: SG %q would exceed the %d-record limit",
				ErrASPRouteStateLimit,
				budgetKey.signallingGateway,
				r.config.maxSSNMStateRecordsPerSignallingGateway)
		}
		if r.stateRecordCount+newRecordCount+1 > r.config.maxSSNMStateRecords {
			r.mu.Unlock()
			return fmt.Errorf("%w: Endpoint would exceed the %d-record limit",
				ErrASPRouteStateLimit, r.config.maxSSNMStateRecords)
		}
		newRecordsPerRoute[budgetKey]++
		newRecordsPerSignallingGateway[budgetKey.signallingGateway]++
		newRecordCount++
	}

	for _, key := range pendingKeys {
		newRecord := !r.hasRouteStateRecordLocked(key, update.kind)
		r.sequence++
		if r.sequence == 0 {
			r.renumberLocked()
			r.sequence++
		}
		switch update.kind {
		case aspRouteAvailabilityUpdate:
			record := aspAvailabilityRecord{
				availability: update.availability,
				sequence:     r.sequence,
			}
			r.availability[key] = record
			r.indexAvailabilityRecordLocked(key, record)
		case aspRouteCongestionUpdate:
			record := aspCongestionRecord{
				congested: update.congested,
				level:     update.congestionLevel,
				levelSet:  update.congestionLevelSet,
				sequence:  r.sequence,
			}
			r.congestion[key] = record
			r.indexCongestionRecordLocked(key, record)
		}
		if newRecord {
			budgetKey := aspRouteStateBudgetKey{
				signallingGateway: key.signallingGateway,
				mtpRoute:          key.mtpRoute,
			}
			r.stateRecordsPerRoute[budgetKey]++
			r.stateRecordsPerSignallingGateway[budgetKey.signallingGateway]++
			r.stateRecordCount++
		}
	}
	indications := r.recomputeLocked(affectedMTPRoutes)
	r.publish(indications)
	r.mu.Unlock()
	return nil
}

func (r *aspRoutes) hasRouteStateRecordLocked(key aspRouteRangeKey, kind aspRouteUpdateKind) bool {
	switch kind {
	case aspRouteAvailabilityUpdate:
		_, exists := r.availability[key]
		return exists
	case aspRouteCongestionUpdate:
		_, exists := r.congestion[key]
		return exists
	default:
		return false
	}
}

func (r *aspRoutes) indexAvailabilityRecordLocked(key aspRouteRangeKey, record aspAvailabilityRecord) {
	node := r.stateIndexNodeForRangeLocked(key)
	if node == nil {
		return
	}
	if node.availability == nil {
		node.availability = make(map[SignallingGatewayID]aspAvailabilityRecord)
	}
	node.availability[key.signallingGateway] = record
}

func (r *aspRoutes) indexCongestionRecordLocked(key aspRouteRangeKey, record aspCongestionRecord) {
	node := r.stateIndexNodeForRangeLocked(key)
	if node == nil {
		return
	}
	if node.congestion == nil {
		node.congestion = make(map[SignallingGatewayID]aspCongestionRecord)
	}
	node.congestion[key.signallingGateway] = record
}

func (r *aspRoutes) stateIndexNodeForRangeLocked(key aspRouteRangeKey) *aspRouteStateIndexNode {
	mtpRoute, exists := r.mtpRoute(key.mtpRoute)
	if !exists {
		return nil
	}
	root := r.stateIndex[key.mtpRoute]
	if root == nil {
		root = &aspRouteStateIndexNode{}
		r.stateIndex[key.mtpRoute] = root
	}
	return aspRouteStateNodeForRange(root, mtpRoute.mask, key.pointCode, key.mask)
}

func (r *aspRoutes) associationStateChanged(association *Association) bool {
	if r == nil || association == nil {
		return false
	}
	r.mu.Lock()
	identity, exists := r.associations[association]
	if !exists {
		r.mu.Unlock()
		return false
	}
	currentCapabilities := r.eligibleAssociationCapabilitiesLocked(association, identity)
	previousCapabilities := r.associationCapabilities[association]
	affectedMTPRoutes := make(map[MTPRouteID]struct{})
	for route, capability := range previousCapabilities {
		if current, ok := currentCapabilities[route]; !ok || !slices.Equal(current, capability) {
			affectedMTPRoutes[route] = struct{}{}
		}
	}
	for route, capability := range currentCapabilities {
		if previous, ok := previousCapabilities[route]; !ok || !slices.Equal(previous, capability) {
			affectedMTPRoutes[route] = struct{}{}
		}
	}
	if len(affectedMTPRoutes) == 0 {
		r.mu.Unlock()
		return false
	}
	r.associationCapabilities[association] = currentCapabilities
	r.associationEligibleRoutes[association] = aspCapabilityRouteSet(currentCapabilities)
	r.transportRevision++
	r.retireRouteStatusProceduresLocked(affectedMTPRoutes)
	indications := r.recomputeLocked(affectedMTPRoutes)
	r.publish(indications)
	r.mu.Unlock()
	return true
}

func (r *aspRoutes) renumberLocked() {
	sequence := uint64(0)
	availabilityKeys := make([]aspRouteRangeKey, 0, len(r.availability))
	for key := range r.availability {
		availabilityKeys = append(availabilityKeys, key)
	}
	sort.Slice(availabilityKeys, func(first, second int) bool {
		firstRecord := r.availability[availabilityKeys[first]]
		secondRecord := r.availability[availabilityKeys[second]]
		if firstRecord.sequence != secondRecord.sequence {
			return firstRecord.sequence < secondRecord.sequence
		}
		return lessASPRouteRangeKey(availabilityKeys[first], availabilityKeys[second])
	})
	for _, key := range availabilityKeys {
		record := r.availability[key]
		sequence++
		record.sequence = sequence
		r.availability[key] = record
		r.indexAvailabilityRecordLocked(key, record)
	}
	congestionKeys := make([]aspRouteRangeKey, 0, len(r.congestion))
	for key := range r.congestion {
		congestionKeys = append(congestionKeys, key)
	}
	sort.Slice(congestionKeys, func(first, second int) bool {
		firstRecord := r.congestion[congestionKeys[first]]
		secondRecord := r.congestion[congestionKeys[second]]
		if firstRecord.sequence != secondRecord.sequence {
			return firstRecord.sequence < secondRecord.sequence
		}
		return lessASPRouteRangeKey(congestionKeys[first], congestionKeys[second])
	})
	for _, key := range congestionKeys {
		record := r.congestion[key]
		sequence++
		record.sequence = sequence
		r.congestion[key] = record
		r.indexCongestionRecordLocked(key, record)
	}
	r.sequence = sequence
}

func lessASPRouteRangeKey(first, second aspRouteRangeKey) bool {
	if first.signallingGateway != second.signallingGateway {
		return first.signallingGateway < second.signallingGateway
	}
	if first.mtpRoute != second.mtpRoute {
		return first.mtpRoute < second.mtpRoute
	}
	if first.pointCode != second.pointCode {
		return first.pointCode < second.pointCode
	}
	return first.mask < second.mask
}

func (r *aspRoutes) mtpRoute(id MTPRouteID) (aspMTPRoute, bool) {
	return r.config.mtpRoute(id)
}

func (r *aspRoutes) validateAssociationConfig(config *AssociationConfig) error {
	if !r.peerInventoryConfigured() {
		return nil
	}
	if config == nil || config.PeerSGP == nil {
		return ErrMissingSGPIdentity
	}
	sgp, exists := r.config.sgpByIdentity[*config.PeerSGP]
	if !exists {
		return ErrUnknownSGP
	}
	configuredKeys := associationConfigASKeys(config)
	if len(configuredKeys) == 0 {
		return ErrSGPRouteScopeMismatch
	}
	for _, configuredKey := range configuredKeys {
		if !sgp.servesASKey(configuredKey) {
			return ErrSGPRouteScopeMismatch
		}
	}
	return nil
}

// servesASKey reports whether one provisioned Application Server of this SGP
// answers to the wire scope an Association configures.
func (sgp aspSGPConfig) servesASKey(key ASKey) bool {
	for _, applicationServer := range sgp.applicationServers {
		if applicationServer.asKeyStatic && applicationServer.asKey == key {
			return true
		}
		// An Application Server bound by RFC 4666 Section 4.4.1 registration
		// carries no Routing Context until the SGP assigns one, so an
		// Association that has not registered yet configures none.
		if applicationServer.routingKeySet && !key.RoutingContextSet {
			return true
		}
	}
	return false
}

func associationConfigASKeys(config *AssociationConfig) []ASKey {
	if config == nil {
		return []ASKey{{}}
	}
	return inventoryASKeys(config.ApplicationServers)
}

// inventoryASKeys returns the Application Servers one inventory declares. An
// empty inventory declares the contextless Application Server of RFC 4666
// Section 3.6.1 with nothing configured for it.
func inventoryASKeys(servers []ASConfig) []ASKey {
	if len(servers) == 0 {
		return []ASKey{{}}
	}
	return asConfigASKeys(servers)
}

func (r *aspRoutes) destinationStatus(mtpRouteID MTPRouteID, pointCode uint32, mask uint8) (aspDestinationStatus, bool) {
	if r == nil {
		return aspDestinationStatus{}, false
	}
	mtpRoute, exists := r.mtpRoute(mtpRouteID)
	if !exists || !aspMTPRouteCoversRange(mtpRoute, pointCode, mask) {
		return aspDestinationStatus{}, false
	}

	r.mu.RLock()
	defer r.mu.RUnlock()
	var result aspDestinationStatus
	found := false
	for key, status := range r.derived[mtpRouteID] {
		if !aspRangesOverlap(key.pointCode, key.mask, pointCode, mask) {
			continue
		}
		if found && status != result {
			return aspDestinationStatus{}, false
		}
		result = status
		found = true
	}
	return result, found
}

func (r *aspRoutes) mtpDestinationStatus(destination MTPDestination) (MTPDestinationStatus, bool) {
	if destination.PointCode > 0xffffff || destination.Mask > 24 ||
		destination.PointCode&lowPointCodeBits(destination.Mask) != 0 {
		return MTPDestinationStatus{}, false
	}
	status, known := r.destinationStatus(destination.MTPRoute, destination.PointCode, destination.Mask)
	if !known {
		return MTPDestinationStatus{}, false
	}
	return newMTPDestinationStatus(destination, status), true
}

// mtpDestinationStatuses returns every derived destination in configuration
// order. r.derived already holds each MTP Route's destinations under that
// route, so this costs O(derived records x log(derived records)) for the sort
// rather than O(routes x derived records).
func (r *aspRoutes) mtpDestinationStatuses() []MTPDestinationStatus {
	if r == nil {
		return nil
	}
	// Copy only scalar values. No derived map may be consulted after unlock.
	type entry struct {
		pointCode uint32
		mask      uint8
		status    aspDestinationStatus
	}
	type routeSnapshot struct {
		id  MTPRouteID
		end int
	}
	r.mu.RLock()
	count := 0
	for _, destinations := range r.derived {
		count += len(destinations)
	}
	entries := make([]entry, 0, count)
	routes := make([]routeSnapshot, 0, len(r.config.mtpRoutes))
	for _, route := range r.config.mtpRoutes {
		for key, status := range r.derived[route.id] {
			entries = append(entries, entry{key.pointCode, key.mask, status})
		}
		routes = append(routes, routeSnapshot{route.id, len(entries)})
	}
	r.mu.RUnlock()

	statuses := make([]MTPDestinationStatus, 0, len(entries))
	for _, route := range routes {
		group := entries[len(statuses):route.end]
		slices.SortFunc(group, func(a, b entry) int {
			if a.pointCode != b.pointCode {
				return cmp.Compare(a.pointCode, b.pointCode)
			}
			return cmp.Compare(a.mask, b.mask)
		})
		for _, item := range group {
			statuses = append(statuses, newMTPDestinationStatus(MTPDestination{
				MTPRoute: route.id, PointCode: item.pointCode, Mask: item.mask,
			}, item.status))
		}
	}
	return statuses
}

// snapshotDestinationStatuses copies one route under aspRoutes.mu. The
// caller owns the values and sorts them after releasing the read lock.
func snapshotDestinationStatuses(derived map[aspDerivedRangeKey]aspDestinationStatus) []MTPDestinationStatus {
	statuses := make([]MTPDestinationStatus, 0, len(derived))
	for key, status := range derived {
		statuses = append(statuses, newMTPDestinationStatus(MTPDestination{
			MTPRoute:  key.mtpRoute,
			PointCode: key.pointCode,
			Mask:      key.mask,
		}, status))
	}
	return statuses
}

func (r *aspRoutes) recomputeLocked(only map[MTPRouteID]struct{}, reason ...MTPStatusReason) []*MTPIndication {
	var indications []*MTPIndication
	for _, mtpRoute := range r.config.mtpRoutes {
		if only != nil {
			if _, exists := only[mtpRoute.id]; !exists {
				continue
			}
		}
		updated := r.recomputeMTPRouteLocked(mtpRoute)
		routeIndications := r.derivedStatusIndicationsLocked(mtpRoute, updated, reason...)
		indications = append(indications, routeIndications...)
		// updated is built fresh for this route and nothing else retains it,
		// so it replaces the route's set whole. This runs under the routing
		// lock every MTP-TRANSFER takes, so it must cost this route's
		// destinations rather than every route's.
		r.derived[mtpRoute.id] = updated
	}
	return indications
}

func (r *aspRoutes) recomputeMTPRouteLocked(
	mtpRoute aspMTPRoute,
) map[aspDerivedRangeKey]aspDestinationStatus {
	gateways := r.gatewayRouteSnapshotsLocked(mtpRoute.id)
	updated := make(map[aspDerivedRangeKey]aspDestinationStatus)
	if len(gateways) == 0 {
		return updated
	}
	root := r.stateIndex[mtpRoute.id]
	if root == nil {
		root = &aspRouteStateIndexNode{}
	}

	r.appendIndexedDerivedLeavesLocked(
		mtpRoute,
		root,
		mtpRoute.destinationPointCode,
		mtpRoute.mask,
		gateways,
		make([]*aspRouteStateIndexNode, 0, int(mtpRoute.mask)+1),
		updated,
	)
	return updated
}

func (r *aspRoutes) gatewayRouteSnapshotsLocked(
	mtpRoute MTPRouteID,
) []aspGatewayRouteSnapshot {
	snapshots := make([]aspGatewayRouteSnapshot, 0, len(r.config.signallingGateways))
	for _, gateway := range r.config.signallingGateways {
		configured, capable := r.signallingGatewayRouteCapabilityLocked(gateway, mtpRoute)
		if !configured {
			continue
		}
		hasTransport := false
		for _, sgp := range gateway.sgps {
			identity := SGPIdentity{SignallingGateway: gateway.id, SignallingGatewayProcess: sgp.id}
			for a := range r.associationsBySGP[identity] {
				hasTransport = hasTransport || a.transportSnapshot.Load() != nil
			}
		}
		snapshots = append(snapshots, aspGatewayRouteSnapshot{id: gateway.id, capable: capable, hasTransport: hasTransport, config: gateway})
	}
	return snapshots
}

func aspRouteStateNodeForRange(
	root *aspRouteStateIndexNode,
	rootMask uint8,
	pointCode uint32,
	mask uint8,
) *aspRouteStateIndexNode {
	node := root
	for currentMask := rootMask; currentMask > mask; currentMask-- {
		branch := int(pointCode >> (currentMask - 1) & 1)
		if node.children[branch] == nil {
			node.children[branch] = &aspRouteStateIndexNode{}
		}
		node = node.children[branch]
	}
	return node
}

func (r *aspRoutes) appendIndexedDerivedLeavesLocked(
	mtpRoute aspMTPRoute,
	node *aspRouteStateIndexNode,
	pointCode uint32,
	mask uint8,
	gateways []aspGatewayRouteSnapshot,
	path []*aspRouteStateIndexNode,
	updated map[aspDerivedRangeKey]aspDestinationStatus,
) {
	path = append(path, node)

	if mask == 0 || node.children[0] == nil && node.children[1] == nil {
		r.appendIndexedDerivedLeafLocked(mtpRoute, pointCode, mask, gateways, path, updated)
		return
	}
	childMask := mask - 1
	for branch := 0; branch < 2; branch++ {
		childPointCode := pointCode | uint32(branch)<<childMask
		child := node.children[branch]
		if child == nil {
			r.appendIndexedDerivedLeafLocked(
				mtpRoute, childPointCode, childMask, gateways, path, updated,
			)
			continue
		}
		r.appendIndexedDerivedLeavesLocked(
			mtpRoute, child, childPointCode, childMask, gateways, path, updated,
		)
	}
}

func (r *aspRoutes) appendIndexedDerivedLeafLocked(
	mtpRoute aspMTPRoute,
	pointCode uint32,
	mask uint8,
	gateways []aspGatewayRouteSnapshot,
	path []*aspRouteStateIndexNode,
	updated map[aspDerivedRangeKey]aspDestinationStatus,
) {
	current := r.destinationStatusFromGatewayPath(mtpRoute.id, pointCode, gateways, path, r.config.signallingGatewaySelection == RouteSelectionBroadcast)
	key := aspDerivedRangeKey{mtpRoute: mtpRoute.id, pointCode: pointCode, mask: mask}
	updated[key] = current
}

func (r *aspRoutes) destinationStatusFromGatewayPath(
	mtpRoute MTPRouteID,
	pointCode uint32,
	gateways []aspGatewayRouteSnapshot,
	path []*aspRouteStateIndexNode,
	broadcast bool,
) aspDestinationStatus {
	bestSet := false
	required := aspDestinationStatus{}
	best := aspDestinationStatus{availability: DestinationUnavailable}
	hasTransport := r.ssnm != nil && r.ssnm.validity > 0
	for _, gateway := range gateways {
		hasTransport = hasTransport || gateway.hasTransport
	}
	pressureSet := false
	pressureRank := 0
	pressureBest, pressureRequired := aspDestinationStatus{}, aspDestinationStatus{}
	for _, gateway := range gateways {
		status := aspDestinationStatus{availability: DestinationUnavailable}
		if gateway.capable {
			status.availability = DestinationAvailable
			var availability aspAvailabilityRecord
			availabilitySet := false
			var congestion aspCongestionRecord
			congestionSet := false
			for _, node := range path {
				if record, exists := node.availability[gateway.id]; exists &&
					(!availabilitySet || record.sequence > availability.sequence) {
					availability = record
					availabilitySet = true
				}
				if record, exists := node.congestion[gateway.id]; exists &&
					(!congestionSet || record.sequence > congestion.sequence) {
					congestion = record
					congestionSet = true
				}
			}
			if availabilitySet {
				status.availability = availability.availability
			}
			if congestionSet {
				status.congested = congestion.congested
				status.congestionLevel = congestion.level
				status.congestionLevelSet = congestion.levelSet
			}
		}
		if hasTransport && gateway.capable {
			transport := r.gatewayTransportLocked(gateway.config, mtpRoute, pointCode)
			if transport.usable {
				// The selected AS's canonical received congestion and each
				// member's transport pressure are already paired. Keep that
				// pairing across gateways; legacy availability is independent.
				combined := transport.pressure
				if !pressureSet {
					pressureBest, pressureRequired, pressureRank = combined, combined, transport.availabilityRank
				} else {
					pressureRequired = mostCongestedASPStatus(pressureRequired, combined)
					if transport.availabilityRank < pressureRank {
						pressureBest, pressureRank = combined, transport.availabilityRank
					} else if transport.availabilityRank == pressureRank {
						pressureBest = leastCongestedASPStatus(pressureBest, combined)
					}
				}
				pressureSet = true
			}
		}
		if broadcast && gateway.capable && status.availability != DestinationUnavailable {
			required = mostCongestedASPStatus(required, status)
		}
		if !bestSet || aspAvailabilityRank(status.availability) < aspAvailabilityRank(best.availability) {
			best = status
			bestSet = true
			continue
		}
		if status.availability == best.availability {
			best = leastCongestedASPStatus(best, status)
		}
	}
	if broadcast {
		required.availability = best.availability
		best = required
	}
	if hasTransport && pressureSet {
		if broadcast {
			pressureBest = pressureRequired
		}
		pressureBest.availability = best.availability
		return adaptMethodDestination(r.routeCongestionProfile(mtpRoute), pressureBest)
	}
	if hasTransport && best.availability != DestinationUnavailable {
		// Retained legacy DAVA cannot turn missing canonical eligibility into
		// a measured transport clear when there is no usable candidate.
		best.transportUnknown = true
	}
	return adaptMethodDestination(r.routeCongestionProfile(mtpRoute), best)
}

func (r *aspRoutes) derivedStatusIndicationsLocked(
	mtpRoute aspMTPRoute,
	updated map[aspDerivedRangeKey]aspDestinationStatus,
	reason ...MTPStatusReason,
) []*MTPIndication {
	r.retireEndedStatusProceduresLocked(mtpRoute, updated, reason...)
	previousTree := derivedStatusTree(mtpRoute, r.derived[mtpRoute.id])
	currentTree := derivedStatusTree(mtpRoute, updated)
	indications := make([]*MTPIndication, 0)
	appendDerivedStatusIndications(
		mtpRoute.id,
		mtpRoute.destinationPointCode,
		mtpRoute.mask,
		&previousTree,
		1,
		&currentTree,
		1,
		aspDestinationStatus{},
		false,
		aspDestinationStatus{},
		false,
		&indications,
	)
	// Expiry is an event origin, not just the first appearance of uncertainty.
	// A fresh alternative may keep the aggregate known, or a later source can
	// expire while receivedUnknown was already true. Preserve
	// Kind and current aggregate flags; expiry never claims measured abatement.
	if len(reason) > 0 && reason[0] == MTPStatusValidityExpired {
		for _, indication := range indications {
			indication.Cause = MTPStatusCauseNone
			indication.Reason = MTPStatusValidityExpired
		}
	}
	return indications
}

func derivedStatusTree(
	mtpRoute aspMTPRoute,
	statuses map[aspDerivedRangeKey]aspDestinationStatus,
) aspDerivedStatusTree {
	entryCount := 0
	for key := range statuses {
		if key.mtpRoute == mtpRoute.id && aspMTPRouteCoversRange(mtpRoute, key.pointCode, key.mask) {
			entryCount++
		}
	}
	tree := aspDerivedStatusTree{
		nodes: make([]aspDerivedStatusNode, 1, 1+entryCount*2),
	}
	for key, status := range statuses {
		if key.mtpRoute != mtpRoute.id || !aspMTPRouteCoversRange(mtpRoute, key.pointCode, key.mask) {
			continue
		}
		node := tree.nodeForRange(mtpRoute.mask, key.pointCode, key.mask)
		tree.nodes[node-1].status = status
		tree.nodes[node-1].statusSet = true
	}
	return tree
}

func (tree *aspDerivedStatusTree) nodeForRange(
	rootMask uint8,
	pointCode uint32,
	mask uint8,
) int {
	node := 1
	for currentMask := rootMask; currentMask > mask; currentMask-- {
		branch := int(pointCode >> (currentMask - 1) & 1)
		child := tree.nodes[node-1].children[branch]
		if child == 0 {
			tree.nodes = append(tree.nodes, aspDerivedStatusNode{})
			child = len(tree.nodes)
			tree.nodes[node-1].children[branch] = child
		}
		node = child
	}
	return node
}

func appendDerivedStatusIndications(
	mtpRoute MTPRouteID,
	pointCode uint32,
	mask uint8,
	previousTree *aspDerivedStatusTree,
	previousNode int,
	currentTree *aspDerivedStatusTree,
	currentNode int,
	previous aspDestinationStatus,
	previousSet bool,
	current aspDestinationStatus,
	currentSet bool,
	indications *[]*MTPIndication,
) {
	if previousNode != 0 && previousTree.nodes[previousNode-1].statusSet {
		previous = previousTree.nodes[previousNode-1].status
		previousSet = true
	}
	if currentNode != 0 && currentTree.nodes[currentNode-1].statusSet {
		current = currentTree.nodes[currentNode-1].status
		currentSet = true
	}
	previousHasChildren := previousTree.nodeHasChildren(previousNode)
	currentHasChildren := currentTree.nodeHasChildren(currentNode)
	if mask == 0 || !previousHasChildren && !currentHasChildren {
		if !previousSet {
			previous = aspDestinationStatus{availability: DestinationUnavailable}
		}
		if !currentSet {
			current = aspDestinationStatus{availability: DestinationUnavailable}
		}
		key := aspDerivedRangeKey{mtpRoute: mtpRoute, pointCode: pointCode, mask: mask}
		if indication := newMTPIndication(key, previous, current); indication != nil {
			*indications = append(*indications, indication)
		}
		return
	}

	childMask := mask - 1
	for branch := 0; branch < 2; branch++ {
		previousChild := 0
		if previousNode != 0 {
			previousChild = previousTree.nodes[previousNode-1].children[branch]
		}
		currentChild := 0
		if currentNode != 0 {
			currentChild = currentTree.nodes[currentNode-1].children[branch]
		}
		appendDerivedStatusIndications(
			mtpRoute,
			pointCode|uint32(branch)<<childMask,
			childMask,
			previousTree,
			previousChild,
			currentTree,
			currentChild,
			previous,
			previousSet,
			current,
			currentSet,
			indications,
		)
	}
}

func (tree *aspDerivedStatusTree) nodeHasChildren(node int) bool {
	if node == 0 {
		return false
	}
	children := tree.nodes[node-1].children
	return children[0] != 0 || children[1] != 0
}

func newMTPIndication(
	key aspDerivedRangeKey,
	previous,
	current aspDestinationStatus,
) *MTPIndication {
	if previous == current {
		return nil
	}
	kind := MTPStatusIndication
	switch {
	case previous.availability != DestinationUnavailable && current.availability == DestinationUnavailable:
		kind = MTPPauseIndication
	case previous.availability == DestinationUnavailable && current.availability != DestinationUnavailable:
		kind = MTPResumeIndication
	}
	// Q.704 (07/96) §§11.2.3.1, 11.2.4 and 11.2.5 identify congestion status
	// separately from availability primitives. Optional received validity expiry
	// (RFC 4666 §3.4.4) cannot establish measured congestion abatement.
	cause, reason := MTPStatusCauseNone, MTPStatusTransition
	if kind == MTPStatusIndication && (current.congested || !current.receivedUnknown && !current.transportUnknown) && (previous.congested != current.congested || previous.congestionLevel != current.congestionLevel || previous.congestionLevelSet != current.congestionLevelSet) {
		cause = MTPStatusSignallingNetworkCongested
	}
	return &MTPIndication{
		Cause: cause, Reason: reason,
		Kind: kind,
		Destination: newMTPDestinationStatus(MTPDestination{
			MTPRoute:  key.mtpRoute,
			PointCode: key.pointCode,
			Mask:      key.mask,
		}, current),
	}
}

func newMTPDestinationStatus(destination MTPDestination, status aspDestinationStatus) MTPDestinationStatus {
	return MTPDestinationStatus{
		Destination:                destination,
		Availability:               status.availability,
		Congested:                  status.congested,
		CongestionLevel:            status.congestionLevel,
		CongestionLevelSet:         status.congestionLevelSet,
		TransportCongestionLevel:   status.transportLevel,
		TransportCongestionUnknown: status.transportUnknown,
		ReceivedCongestionUnknown:  status.receivedUnknown,
	}
}

func (r *aspRoutes) publish(indications []*MTPIndication) {
	if r == nil || len(indications) == 0 {
		return
	}
	r.indicationMu.Lock()
	defer r.indicationMu.Unlock()
	for _, indication := range indications {
		r.publishOneLocked(indication)
	}
}

func (r *aspRoutes) publishOne(indication *MTPIndication) {
	if r == nil || indication == nil {
		return
	}
	r.indicationMu.Lock()
	defer r.indicationMu.Unlock()
	r.publishOneLocked(indication)
}

func (r *aspRoutes) publishOneLocked(indication *MTPIndication) {
	if indication == nil || r.indicationsClosed {
		return
	}
	if r.resyncPending {
		if len(r.indications) != 0 {
			return
		}
		r.resyncPending = false
	}
	if len(r.indications) == cap(r.indications) {
		for {
			select {
			case <-r.indications:
				continue
			default:
			}
			break
		}
		r.indications <- &MTPIndication{ResyncRequired: true}
		r.resyncPending = true
		return
	}
	select {
	case r.indications <- indication:
	default:
	}
}

func (r *aspRoutes) closeIndications() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, element := range r.statusProcedures {
		r.removeStatusProcedureLocked(element)
	}
	r.statusProcedures = nil
	r.statusLRU = nil
	r.indicationMu.Lock()
	defer r.indicationMu.Unlock()
	if r.indicationsClosed {
		return
	}
	r.indicationsClosed = true
	close(r.indications)
}

func (r *aspRoutes) signallingGatewayStatusLocked(
	gateway aspSignallingGatewayConfig,
	mtpRoute MTPRouteID,
	pointCode uint32,
	mask uint8,
) (aspDestinationStatus, bool) {
	configured, capable := r.signallingGatewayRouteCapabilityLocked(gateway, mtpRoute)
	if !configured {
		return aspDestinationStatus{}, false
	}
	if !capable {
		return aspDestinationStatus{availability: DestinationUnavailable}, true
	}

	status := aspDestinationStatus{availability: DestinationAvailable}
	availability, availabilitySet, congestion, congestionSet := r.indexedRouteStateForRangeLocked(
		gateway.id, mtpRoute, pointCode, mask,
	)
	if availabilitySet {
		status.availability = availability.availability
	}
	if congestionSet {
		status.congested = congestion.congested
		status.congestionLevel = congestion.level
		status.congestionLevelSet = congestion.levelSet
	}
	return status, true
}

func (r *aspRoutes) signallingGatewayRouteCapabilityLocked(
	gateway aspSignallingGatewayConfig,
	mtpRoute MTPRouteID,
) (bool, bool) {
	configured := false
	capable := false
	for _, sgp := range gateway.sgps {
		if !sgp.carries(mtpRoute) {
			continue
		}
		configured = true
		identity := SGPIdentity{
			SignallingGateway:        gateway.id,
			SignallingGatewayProcess: sgp.id,
		}
		for association := range r.associationsBySGP[identity] {
			if _, _, eligible := r.config.eligibleCandidate(association, identity, mtpRoute); eligible {
				capable = true
				break
			}
		}
		if capable {
			break
		}
	}
	return configured, capable
}

func (r *aspRoutes) indexedRouteStateForRangeLocked(
	signallingGateway SignallingGatewayID,
	mtpRouteID MTPRouteID,
	pointCode uint32,
	mask uint8,
) (aspAvailabilityRecord, bool, aspCongestionRecord, bool) {
	mtpRoute, exists := r.mtpRoute(mtpRouteID)
	if !exists || !aspMTPRouteCoversRange(mtpRoute, pointCode, mask) {
		return aspAvailabilityRecord{}, false, aspCongestionRecord{}, false
	}
	node := r.stateIndex[mtpRouteID]
	var availability aspAvailabilityRecord
	availabilitySet := false
	var congestion aspCongestionRecord
	congestionSet := false
	for currentMask := mtpRoute.mask; ; currentMask-- {
		if node == nil {
			break
		}
		if record, found := node.availability[signallingGateway]; found &&
			(!availabilitySet || record.sequence > availability.sequence) {
			availability = record
			availabilitySet = true
		}
		if record, found := node.congestion[signallingGateway]; found &&
			(!congestionSet || record.sequence > congestion.sequence) {
			congestion = record
			congestionSet = true
		}
		if currentMask == mask {
			break
		}
		branch := int(pointCode >> (currentMask - 1) & 1)
		node = node.children[branch]
	}
	return availability, availabilitySet, congestion, congestionSet
}

// reportRanges returns the route ranges one report applied on one Association
// names, each once, in report then route order, and adds the MTP Routes they
// belong to to affected. The caller owns affected so that it can stay off the
// heap, as it did when this ran inline in apply.
func (c *aspRoutingConfig) reportRanges(
	association *Association,
	identity SGPIdentity,
	sgp aspSGPConfig,
	statuses []*destinationStatus,
	affected map[MTPRouteID]struct{},
) []aspRouteRangeKey {
	keys := make([]aspRouteRangeKey, 0, len(statuses))
	seen := make(map[aspRouteRangeKey]struct{}, len(statuses))
	scopes := aspRouteScopeMatches{association: association, identity: identity, sgp: sgp, config: c}
	for _, status := range statuses {
		if status == nil {
			continue
		}
		for _, mtpRoute := range scopes.routesFor(status) {
			pointCode, mask, overlaps := aspRouteIntersection(mtpRoute, status.PointCode, status.Mask)
			if !overlaps {
				continue
			}
			key := aspRouteRangeKey{
				signallingGateway: identity.SignallingGateway,
				mtpRoute:          mtpRoute.id,
				pointCode:         pointCode,
				mask:              mask,
			}
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
			affected[mtpRoute.id] = struct{}{}
		}
	}
	return keys
}

// aspRouteScopeMatches resolves, for one report applied on one Association,
// which of the SGP's MTP Routes have a candidate carried in a status's wire
// scope. routeCandidateMatchesStatus depends on a status only through that
// scope -- its Network Appearance and Routing Contexts, never its point code
// -- and the statuses of one report share it. Evaluated for every status, the
// candidate walk and its scope resolution ran destinations x routes times: a
// 1,000-destination DAVA on an ASP with 1,000 routes held the routing lock
// that every MTPTransfer waits on for a quarter of a second. Resolved once per
// distinct scope, it runs once per route.
//
// A report nearly always names one scope, so the first resolution is kept in
// the struct itself and only a report of several scopes allocates for the rest.
type aspRouteScopeMatches struct {
	association *Association
	identity    SGPIdentity
	sgp         aspSGPConfig
	config      *aspRoutingConfig
	first       aspRouteScopeMatch
	more        []aspRouteScopeMatch
}

type aspRouteScopeMatch struct {
	scope  *destinationStatus
	routes []aspMTPRoute
}

// routesFor returns the MTP Routes, in the SGP's route order, whose
// candidates carry status's wire scope.
func (m *aspRouteScopeMatches) routesFor(status *destinationStatus) []aspMTPRoute {
	if m.first.scope != nil && sameDestinationStatusScope(m.first.scope, status) {
		return m.first.routes
	}
	for _, match := range m.more {
		if sameDestinationStatusScope(match.scope, status) {
			return match.routes
		}
	}
	var routes []aspMTPRoute
	for _, routeID := range m.sgp.routeOrder {
		if !m.config.routeCandidateMatchesStatus(m.association, m.identity, routeID, status) {
			continue
		}
		if mtpRoute, ok := m.config.mtpRoute(routeID); ok {
			routes = append(routes, mtpRoute)
		}
	}
	if m.first.scope == nil {
		m.first = aspRouteScopeMatch{scope: status, routes: routes}
	} else {
		m.more = append(m.more, aspRouteScopeMatch{scope: status, routes: routes})
	}
	return routes
}

// sameDestinationStatusScope reports whether two statuses name the same wire
// scope, the only part of a status aspRouteASMatchesStatus reads.
func sameDestinationStatusScope(first, second *destinationStatus) bool {
	return first.NetworkAppearance == second.NetworkAppearance &&
		first.NetworkAppearanceSet == second.NetworkAppearanceSet &&
		first.RoutingContextSet == second.RoutingContextSet &&
		slices.Equal(first.RoutingContexts, second.RoutingContexts)
}

func aspRouteASMatchesStatus(association *Association, key ASKey, status *destinationStatus) bool {
	if association == nil || status == nil {
		return false
	}
	scope := WireScope{
		NetworkAppearance:    status.NetworkAppearance,
		NetworkAppearanceSet: status.NetworkAppearanceSet,
		RoutingContexts:      status.RoutingContexts,
		RoutingContextSet:    status.RoutingContextSet,
	}
	for _, resolved := range association.ssnmASKeys(scope) {
		if key == resolved {
			return true
		}
		// RFC 4666 §3.6.1: an omitted-appearance registration applies to
		// all appearances. An explicit appearance still identifies the
		// report's network, but it does not narrow that registration.
		if key.RoutingContextSet && resolved.RoutingContextSet && key.RoutingContext == resolved.RoutingContext && !key.NetworkAppearanceSet {
			if registered, ok := association.dynamicASKey(key.RoutingContext, false); ok && registered == key {
				return true
			}
		}
	}
	return false
}

func aspRouteIntersection(mtpRoute aspMTPRoute, pointCode uint32, mask uint8) (uint32, uint8, bool) {
	statusMask := effectiveDestinationMask(mask)
	statusPointCode := destinationRangePrefix(pointCode, statusMask)
	if !aspRangesOverlap(
		mtpRoute.destinationPointCode, mtpRoute.mask,
		statusPointCode, statusMask,
	) {
		return 0, 0, false
	}
	if mtpRoute.mask <= statusMask {
		return mtpRoute.destinationPointCode, mtpRoute.mask, true
	}
	return statusPointCode, statusMask, true
}

func aspRangesOverlap(firstPointCode uint32, firstMask uint8, secondPointCode uint32, secondMask uint8) bool {
	return aspRangeCovers(firstPointCode, firstMask, secondPointCode, secondMask) ||
		aspRangeCovers(secondPointCode, secondMask, firstPointCode, firstMask)
}

func aspRangeCovers(storedPointCode uint32, storedMask uint8, pointCode uint32, mask uint8) bool {
	if effectiveDestinationMask(storedMask) < effectiveDestinationMask(mask) {
		return false
	}
	return destinationRangePrefix(storedPointCode, storedMask) == destinationRangePrefix(pointCode, storedMask)
}

func aspMTPRouteCoversRange(mtpRoute aspMTPRoute, pointCode uint32, mask uint8) bool {
	return aspRangeCovers(mtpRoute.destinationPointCode, mtpRoute.mask, pointCode, mask)
}

// routeCandidateMatchesStatus reports whether one SSNM status names a wire
// scope this Association carries one of the route's candidates in.
func (c aspRoutingConfig) routeCandidateMatchesStatus(
	association *Association,
	identity SGPIdentity,
	mtpRoute MTPRouteID,
	status *destinationStatus,
) bool {
	sgp, provisioned := c.sgpByIdentity[identity]
	if !provisioned {
		return false
	}
	for _, candidate := range sgp.candidatesFor(mtpRoute) {
		matched := false
		c.visitASKeys(association, identity, candidate.applicationServer, func(key ASKey) bool {
			matched = aspRouteASMatchesStatus(association, key, status)
			return !matched
		})
		if matched {
			return true
		}
	}
	return false
}

// dynamicASKeysForRemoteAS reports the wire scopes an RFC 4666 Section 4.4.1
// registration bound to one canonical Application Server on this Association,
// in ascending Routing Context order.
func (c *Association) dynamicASKeysForRemoteAS(id RemoteASID) []ASKey {
	if c == nil || id == "" {
		return nil
	}
	c.muCanonicalAS.RLock()
	routingContexts := make([]uint32, 0, len(c.canonicalRemoteAS))
	for routingContext, bound := range c.canonicalRemoteAS {
		if bound == id {
			routingContexts = append(routingContexts, routingContext)
		}
	}
	c.muCanonicalAS.RUnlock()
	if len(routingContexts) == 0 {
		return nil
	}
	sort.Slice(routingContexts, func(first, second int) bool {
		return routingContexts[first] < routingContexts[second]
	})
	keys := make([]ASKey, 0, len(routingContexts))
	for _, routingContext := range routingContexts {
		// RFC 4666 §3.6.1: registration supplies the complete scope,
		// including whether it serves every Network Appearance.
		if key, bound := c.dynamicASKey(routingContext, false); bound {
			keys = append(keys, key)
		}
	}
	return keys
}

// aspAssociationBoundToAS reports whether one Association is configured for, or
// has registered, one Application Server scope. It is the binding and
// authorization question, asked before the active-state one.
func aspAssociationBoundToAS(association *Association, key ASKey) bool {
	return association.configuredASKeysContain(key)
}

func aspAssociationEligibleForAS(association *Association, key ASKey) bool {
	if association == nil || association.State() != StateASPActive {
		return false
	}
	if !aspAssociationBoundToAS(association, key) {
		return false
	}
	if !key.RoutingContextSet {
		return true
	}
	return association.outboundRoutingContextActive(key.RoutingContext)
}

func aspAvailabilityRank(state DestinationAvailability) int {
	switch state {
	case DestinationAvailable:
		return 0
	case DestinationRestricted:
		return 1
	default:
		return 2
	}
}

func leastCongestedASPStatus(first, second aspDestinationStatus) aspDestinationStatus {
	firstRank := aspCongestionRank(first)
	secondRank := aspCongestionRank(second)
	if secondRank < firstRank {
		return second
	}
	return first
}

func aspCongestionRank(status aspDestinationStatus) int {
	if status.transportUnknown || status.receivedUnknown {
		return 4
	}
	if !status.congested {
		return 0
	}
	if !status.congestionLevelSet {
		return 4
	}
	return int(status.congestionLevel)
}
