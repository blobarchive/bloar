package p2p

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	dhtpb "github.com/libp2p/go-libp2p-kad-dht/pb"
	kbucket "github.com/libp2p/go-libp2p-kbucket"
	record "github.com/libp2p/go-libp2p-record"
	recpb "github.com/libp2p/go-libp2p-record/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/routing"
)

// ClosestPeerSource is the one read-only DHT operation used before each
// acknowledged publication.
type ClosestPeerSource interface {
	GetClosestPeers(context.Context, string) ([]peer.ID, error)
}

// ValidatedRecordSender sends one DHT record and returns nil only after the
// remote response echoes the submitted value. ProtocolMessenger implements it.
type ValidatedRecordSender interface {
	PutValue(context.Context, peer.ID, *recpb.Record) error
}

const (
	AcknowledgedPublicationLookupTimeout   = 60 * time.Second
	AcknowledgedPublicationHarvestTimeout  = 90 * time.Second
	AcknowledgedPublicationPerPeerTimeout  = 15 * time.Second
	AcknowledgedPublicationOverheadReserve = 5 * time.Second
	AcknowledgedPublicationPeerCount       = 20
	AcknowledgedPublicationQuorum          = 8

	PeerLookupOutcomeComplete = "complete"
	PeerLookupOutcomePartial  = "partial"
	PeerLookupOutcomeError    = "error"

	AcknowledgedPublicationOutcomeQuorum          = "quorum"
	AcknowledgedPublicationOutcomeZeroAck         = "zero_ack"
	AcknowledgedPublicationOutcomeSubQuorum       = "sub_quorum"
	AcknowledgedPublicationOutcomePeerUnderflow   = "peer_underflow"
	AcknowledgedPublicationOutcomeLookupError     = "lookup_error"
	AcknowledgedPublicationOutcomeBudgetError     = "budget_error"
	AcknowledgedPublicationOutcomeValidationError = "validation_error"
)

// PeerLookupObservation is one bounded, identity-free live lookup result.
type PeerLookupObservation struct {
	Outcome       string
	Duration      time.Duration
	ReturnedPeers int
	SelectedPeers int
}

// PeerHarvestObservation describes the underlying DHT call's actual exit. It
// is emitted even when the transaction already returned at its usable-result
// deadline, making late cleanup independently visible without blocking 422.
type PeerHarvestObservation struct {
	Outcome       string
	Duration      time.Duration
	ReturnedPeers int
}

// AcknowledgedPublicationObservation is one closed direct publication result.
// It deliberately carries no peer, key, record, address, or raw error.
type AcknowledgedPublicationObservation struct {
	Outcome      string
	Duration     time.Duration
	Selected     int
	Attempted    int
	Acknowledged int
	Quorum       int
}

// AcknowledgedPublicationObserver receives only fixed-outcome, bounded
// aggregates. Metrics and tests can implement it without entering the network
// path or retaining identities.
type AcknowledgedPublicationObserver interface {
	ObservePeerLookup(PeerLookupObservation)
	ObserveHarvestStarted()
	ObserveHarvestAge(time.Duration)
	ObserveHarvestFinished(PeerHarvestObservation)
	ObserveHarvestTimeout(time.Duration)
	ObserveHarvestBusy(time.Duration)
	ObserveAcknowledgedPublication(AcknowledgedPublicationObservation)
}

// AcknowledgedPublisherConfig names the live DHT pieces. The time, fan-out and
// quorum policy is deliberately not configurable: it is frozen from measured
// public-network evidence.
type AcknowledgedPublisherConfig struct {
	Key       string
	Self      peer.ID
	Lookup    ClosestPeerSource
	Sender    ValidatedRecordSender
	Validator interface{ Validate(string, []byte) error }
	Observer  AcknowledgedPublicationObserver
}

type acknowledgedPublicationPolicy struct {
	lookupTimeout   time.Duration
	harvestTimeout  time.Duration
	perPeerTimeout  time.Duration
	overheadReserve time.Duration
	peerCount       int
	quorum          int
	now             func() time.Time
}

func defaultAcknowledgedPublicationPolicy() acknowledgedPublicationPolicy {
	return acknowledgedPublicationPolicy{
		lookupTimeout:   AcknowledgedPublicationLookupTimeout,
		harvestTimeout:  AcknowledgedPublicationHarvestTimeout,
		perPeerTimeout:  AcknowledgedPublicationPerPeerTimeout,
		overheadReserve: AcknowledgedPublicationOverheadReserve,
		peerCount:       AcknowledgedPublicationPeerCount,
		quorum:          AcknowledgedPublicationQuorum,
		now:             time.Now,
	}
}

type peerLookupResult struct {
	peers []peer.ID
	err   error
}

type activePeerHarvest struct {
	started time.Time
	done    chan peerLookupResult
}

// AcknowledgedPublisher performs one live bounded closest-peer lookup for each
// publication, then sends directly through ProtocolMessenger. harvestMu is a
// sender-scoped gate: it remains held by the underlying lookup goroutine even
// after an outer timeout, so stuck drains can never accumulate across attempts.
type AcknowledgedPublisher struct {
	cfg    AcknowledgedPublisherConfig
	policy acknowledgedPublicationPolicy

	harvestMu sync.Mutex
	harvest   *activePeerHarvest
}

type PublicationQuorumError struct {
	Selected     int
	Attempted    int
	Acknowledged int
	Quorum       int
	Cause        error
}

func (e *PublicationQuorumError) Error() string {
	message := fmt.Sprintf("p2p: IPNS publication acknowledged by %d of %d attempted peers; quorum is %d",
		e.Acknowledged, e.Attempted, e.Quorum)
	if e.Selected != e.Attempted {
		message += fmt.Sprintf(" (%d selected)", e.Selected)
	}
	if e.Cause != nil {
		message += ": " + e.Cause.Error()
	}
	return message
}

func (e *PublicationQuorumError) Unwrap() error { return e.Cause }

func NewAcknowledgedPublisher(cfg AcknowledgedPublisherConfig) (*AcknowledgedPublisher, error) {
	return newAcknowledgedPublisher(cfg, defaultAcknowledgedPublicationPolicy())
}

func newAcknowledgedPublisher(
	cfg AcknowledgedPublisherConfig,
	policy acknowledgedPublicationPolicy,
) (*AcknowledgedPublisher, error) {
	switch {
	case cfg.Key == "":
		return nil, errors.New("p2p: acknowledged publisher routing key is required")
	case cfg.Self == "":
		return nil, errors.New("p2p: acknowledged publisher self peer is required")
	case cfg.Lookup == nil:
		return nil, errors.New("p2p: acknowledged publisher closest-peer source is required")
	case cfg.Sender == nil:
		return nil, errors.New("p2p: acknowledged publisher sender is required")
	case cfg.Validator == nil:
		return nil, errors.New("p2p: acknowledged publisher validator is required")
	case policy.lookupTimeout <= 0:
		return nil, errors.New("p2p: acknowledged publisher lookup timeout must be positive")
	case policy.harvestTimeout < policy.lookupTimeout:
		return nil, errors.New("p2p: acknowledged publisher harvest timeout must cover lookup timeout")
	case policy.perPeerTimeout <= 0:
		return nil, errors.New("p2p: acknowledged publisher per-peer timeout must be positive")
	case policy.overheadReserve <= 0:
		return nil, errors.New("p2p: acknowledged publisher overhead reserve must be positive")
	case policy.peerCount < 1:
		return nil, errors.New("p2p: acknowledged publisher peer count must be positive")
	case policy.quorum < 1 || policy.quorum > policy.peerCount:
		return nil, errors.New("p2p: acknowledged publisher quorum must be within selected peer count")
	}
	if policy.now == nil {
		policy.now = time.Now
	}
	return &AcknowledgedPublisher{cfg: cfg, policy: policy}, nil
}

func (p *AcknowledgedPublisher) PutValue(
	ctx context.Context,
	key string,
	value []byte,
	_ ...routing.Option,
) (retErr error) {
	started := p.policy.now()
	observation := AcknowledgedPublicationObservation{
		Outcome: AcknowledgedPublicationOutcomeValidationError,
		Quorum:  p.policy.quorum,
	}
	defer func() {
		if p.cfg.Observer != nil {
			observation.Duration = p.policy.now().Sub(started)
			p.cfg.Observer.ObserveAcknowledgedPublication(observation)
		}
	}()
	if key != p.cfg.Key {
		return errors.New("p2p: acknowledged publisher refuses an unconfigured routing key")
	}
	if err := p.cfg.Validator.Validate(key, value); err != nil {
		return fmt.Errorf("p2p: validating IPNS record before acknowledged publication: %w", err)
	}

	harvestDeadline, err := p.harvestDeadline(ctx)
	if err != nil {
		observation.Outcome = AcknowledgedPublicationOutcomeBudgetError
		return &PublicationQuorumError{Quorum: p.policy.quorum, Cause: err}
	}
	peers, err := p.lookupPeers(ctx, key, harvestDeadline)
	if err != nil {
		observation.Outcome = AcknowledgedPublicationOutcomeLookupError
		return &PublicationQuorumError{Quorum: p.policy.quorum, Cause: err}
	}
	observation.Selected = len(peers)
	if len(peers) != p.policy.peerCount {
		observation.Outcome = AcknowledgedPublicationOutcomePeerUnderflow
		return &PublicationQuorumError{
			Selected: len(peers), Quorum: p.policy.quorum,
			Cause: fmt.Errorf("closest-peer lookup selected %d unique peers, require exactly %d",
				len(peers), p.policy.peerCount),
		}
	}
	if err := p.requireFanoutBudget(ctx); err != nil {
		observation.Outcome = AcknowledgedPublicationOutcomeBudgetError
		return &PublicationQuorumError{Selected: len(peers), Quorum: p.policy.quorum, Cause: err}
	}

	observation.Attempted = len(peers)
	results := make(chan peer.ID, len(peers))
	for _, id := range peers {
		go func(id peer.ID) {
			peerCtx, cancel := context.WithTimeout(ctx, p.policy.perPeerTimeout)
			defer cancel()
			wire := record.MakePutRecord(key, slices.Clone(value))
			wire.TimeReceived = p.policy.now().UTC().Format(time.RFC3339Nano)
			// Preserve the existing value_rpc event as intent diagnostics. This
			// fires immediately before the direct RPC; only the validated sender
			// result below is a delivery acknowledgement.
			routing.PublishQueryEvent(peerCtx, &routing.QueryEvent{ID: id, Type: routing.Value})
			if err := p.cfg.Sender.PutValue(peerCtx, id, wire); err == nil && peerCtx.Err() == nil {
				results <- id
				return
			}
			results <- ""
		}(id)
	}
	acknowledged := make(map[peer.ID]struct{}, len(peers))
	for range peers {
		if id := <-results; id != "" {
			acknowledged[id] = struct{}{}
		}
	}
	observation.Acknowledged = len(acknowledged)
	if ctx.Err() != nil {
		observation.Outcome = AcknowledgedPublicationOutcomeBudgetError
		return &PublicationQuorumError{
			Selected: len(peers), Attempted: len(peers), Acknowledged: len(acknowledged),
			Quorum: p.policy.quorum, Cause: ctx.Err(),
		}
	}
	if len(acknowledged) >= p.policy.quorum {
		observation.Outcome = AcknowledgedPublicationOutcomeQuorum
		return nil
	}
	observation.Outcome = AcknowledgedPublicationOutcomeSubQuorum
	if len(acknowledged) == 0 {
		observation.Outcome = AcknowledgedPublicationOutcomeZeroAck
	}
	return &PublicationQuorumError{
		Selected: len(peers), Attempted: len(peers), Acknowledged: len(acknowledged), Quorum: p.policy.quorum,
	}
}

func (p *AcknowledgedPublisher) harvestDeadline(ctx context.Context) (time.Time, error) {
	now := p.policy.now()
	remaining, ok := contextRemaining(ctx, now)
	if !ok {
		return time.Time{}, errors.New("p2p: acknowledged publication parent has no deadline")
	}
	minimum := p.policy.lookupTimeout + p.policy.perPeerTimeout + p.policy.overheadReserve
	if remaining < minimum {
		return time.Time{}, fmt.Errorf("p2p: acknowledged publication has %s remaining, need at least %s before lookup",
			remaining, minimum)
	}
	deadline := now.Add(p.policy.harvestTimeout)
	parentDeadline, _ := ctx.Deadline()
	reservedDeadline := parentDeadline.Add(-p.policy.perPeerTimeout - p.policy.overheadReserve)
	if reservedDeadline.Before(deadline) {
		deadline = reservedDeadline
	}
	if deadline.Sub(now) < p.policy.lookupTimeout {
		return time.Time{}, fmt.Errorf("p2p: acknowledged publication usable-result window is %s, need at least %s",
			deadline.Sub(now), p.policy.lookupTimeout)
	}
	return deadline, nil
}

func (p *AcknowledgedPublisher) requireFanoutBudget(ctx context.Context) error {
	remaining, ok := contextRemaining(ctx, p.policy.now())
	if !ok {
		return errors.New("p2p: acknowledged publication parent has no deadline")
	}
	minimum := p.policy.perPeerTimeout + p.policy.overheadReserve
	if remaining < minimum {
		return fmt.Errorf("p2p: acknowledged publication has %s remaining, need at least %s before fanout",
			remaining, minimum)
	}
	return nil
}

func contextRemaining(ctx context.Context, now time.Time) (time.Duration, bool) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0, false
	}
	remaining := deadline.Sub(now)
	if remaining < 0 {
		remaining = 0
	}
	return remaining, true
}

func (p *AcknowledgedPublisher) lookupPeers(
	ctx context.Context,
	key string,
	harvestDeadline time.Time,
) ([]peer.ID, error) {
	started := p.policy.now()
	observation := PeerLookupObservation{Outcome: PeerLookupOutcomeError}
	defer func() {
		if p.cfg.Observer != nil {
			observation.Duration = p.policy.now().Sub(started)
			p.cfg.Observer.ObservePeerLookup(observation)
		}
	}()

	lookupCtx, cancel := context.WithTimeout(ctx, p.policy.lookupTimeout)
	harvest, age, ok := p.startHarvest(lookupCtx, key)
	if !ok {
		cancel()
		if p.cfg.Observer != nil {
			p.cfg.Observer.ObserveHarvestBusy(age)
		}
		return nil, fmt.Errorf("p2p: prior closest-peer harvest remains active for %s", age)
	}
	defer cancel()

	harvestBound := harvestDeadline.Sub(p.policy.now())
	if harvestBound < 0 {
		harvestBound = 0
	}
	timer := time.NewTimer(harvestBound)
	defer timer.Stop()
	var result peerLookupResult
	select {
	case result = <-harvest.done:
	case <-timer.C:
		cancel()
		age := p.policy.now().Sub(harvest.started)
		if p.cfg.Observer != nil {
			p.cfg.Observer.ObserveHarvestTimeout(age)
		}
		return nil, fmt.Errorf("p2p: closest-peer harvest exceeded %s outer bound", harvestBound)
	case <-ctx.Done():
		cancel()
		age := p.policy.now().Sub(harvest.started)
		if p.cfg.Observer != nil {
			p.cfg.Observer.ObserveHarvestTimeout(age)
		}
		return nil, ctx.Err()
	}
	cancel()

	peers := uniqueSelectedPeers(result.peers, p.cfg.Self, key, p.policy.peerCount)
	observation.ReturnedPeers = uniquePeerCount(result.peers, p.cfg.Self)
	observation.SelectedPeers = len(peers)
	switch {
	case result.err == nil:
		observation.Outcome = PeerLookupOutcomeComplete
	case errors.Is(result.err, context.Canceled), errors.Is(result.err, context.DeadlineExceeded):
		if len(peers) == 0 {
			return nil, result.err
		}
		observation.Outcome = PeerLookupOutcomePartial
	default:
		return nil, result.err
	}
	return peers, nil
}

func (p *AcknowledgedPublisher) startHarvest(
	ctx context.Context,
	key string,
) (*activePeerHarvest, time.Duration, bool) {
	p.harvestMu.Lock()
	defer p.harvestMu.Unlock()
	if p.harvest != nil {
		age := p.policy.now().Sub(p.harvest.started)
		if age < 0 {
			age = 0
		}
		return nil, age, false
	}
	harvest := &activePeerHarvest{started: p.policy.now(), done: make(chan peerLookupResult, 1)}
	p.harvest = harvest
	if p.cfg.Observer != nil {
		p.cfg.Observer.ObserveHarvestStarted()
	}
	go func() {
		peers, err := p.cfg.Lookup.GetClosestPeers(ctx, key)
		observation := PeerHarvestObservation{
			Outcome:       peerLookupOutcome(err),
			Duration:      p.policy.now().Sub(harvest.started),
			ReturnedPeers: uniquePeerCount(peers, p.cfg.Self),
		}
		p.harvestMu.Lock()
		if p.harvest == harvest {
			p.harvest = nil
			if p.cfg.Observer != nil {
				// Publish inactive before releasing the gate. Otherwise a new
				// harvest could publish active=1 and then be overwritten by this
				// older harvest's completion callback.
				p.cfg.Observer.ObserveHarvestFinished(observation)
			}
		}
		p.harvestMu.Unlock()
		harvest.done <- peerLookupResult{peers: peers, err: err}
	}()
	if p.cfg.Observer != nil {
		go p.observeHarvestAge(harvest)
	}
	return harvest, 0, true
}

func peerLookupOutcome(err error) string {
	switch {
	case err == nil:
		return PeerLookupOutcomeComplete
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return PeerLookupOutcomePartial
	default:
		return PeerLookupOutcomeError
	}
}

func (p *AcknowledgedPublisher) observeHarvestAge(harvest *activePeerHarvest) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for range ticker.C {
		p.harvestMu.Lock()
		active := p.harvest == harvest
		p.harvestMu.Unlock()
		if !active {
			return
		}
		age := p.policy.now().Sub(harvest.started)
		if age < 0 {
			age = 0
		}
		p.cfg.Observer.ObserveHarvestAge(age)
	}
}

func uniquePeerCount(in []peer.ID, self peer.ID) int {
	seen := make(map[peer.ID]struct{}, len(in))
	for _, id := range in {
		if id == "" || id == self {
			continue
		}
		seen[id] = struct{}{}
	}
	return len(seen)
}

func uniqueSelectedPeers(in []peer.ID, self peer.ID, key string, limit int) []peer.ID {
	unique := make([]peer.ID, 0, min(len(in), limit))
	seen := make(map[peer.ID]struct{}, len(in))
	for _, id := range in {
		if id == "" || id == self {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	unique = kbucket.SortClosestPeers(unique, kbucket.ConvertKey(key))
	if len(unique) > limit {
		unique = unique[:limit]
	}
	return unique
}

var _ ValidatedRecordSender = (*dhtpb.ProtocolMessenger)(nil)
