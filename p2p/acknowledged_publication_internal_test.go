package p2p

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kbucket "github.com/libp2p/go-libp2p-kbucket"
	recpb "github.com/libp2p/go-libp2p-record/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

type acknowledgedObserverStub struct {
	mu             sync.Mutex
	lookups        []PeerLookupObservation
	publications   []AcknowledgedPublicationObservation
	harvestActive  int
	harvestMax     int
	harvestTimeout int
	harvestBusy    int
}

func (o *acknowledgedObserverStub) ObservePeerLookup(observation PeerLookupObservation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lookups = append(o.lookups, observation)
}

func (o *acknowledgedObserverStub) ObserveHarvestStarted() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.harvestActive++
	o.harvestMax = max(o.harvestMax, o.harvestActive)
}

func (o *acknowledgedObserverStub) ObserveHarvestAge(time.Duration) {}

func (o *acknowledgedObserverStub) ObserveHarvestFinished(PeerHarvestObservation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.harvestActive--
}

func (o *acknowledgedObserverStub) ObserveHarvestTimeout(time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.harvestTimeout++
}

func (o *acknowledgedObserverStub) ObserveHarvestBusy(time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.harvestBusy++
}

func (o *acknowledgedObserverStub) ObserveAcknowledgedPublication(
	observation AcknowledgedPublicationObservation,
) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.publications = append(o.publications, observation)
}

func (o *acknowledgedObserverStub) snapshot() (PeerLookupObservation, AcknowledgedPublicationObservation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var lookup PeerLookupObservation
	if len(o.lookups) > 0 {
		lookup = o.lookups[len(o.lookups)-1]
	}
	var publication AcknowledgedPublicationObservation
	if len(o.publications) > 0 {
		publication = o.publications[len(o.publications)-1]
	}
	return lookup, publication
}

type closestPeersFunc func(context.Context, string) ([]peer.ID, error)

func (f closestPeersFunc) GetClosestPeers(ctx context.Context, key string) ([]peer.ID, error) {
	return f(ctx, key)
}

type validatingStub struct {
	err   error
	calls atomic.Int32
}

func (v *validatingStub) Validate(string, []byte) error {
	v.calls.Add(1)
	return v.err
}

type senderStub struct {
	mu      sync.Mutex
	calls   []peer.ID
	acks    map[peer.ID]bool
	call    func(context.Context, peer.ID) error
	records []*recpb.Record
}

func (s *senderStub) PutValue(ctx context.Context, id peer.ID, record *recpb.Record) error {
	s.mu.Lock()
	s.calls = append(s.calls, id)
	s.records = append(s.records, record)
	s.mu.Unlock()
	if s.call != nil {
		return s.call(ctx, id)
	}
	if s.acks[id] {
		return nil
	}
	return errors.New("not acknowledged")
}

func testAcknowledgedPolicy() acknowledgedPublicationPolicy {
	return acknowledgedPublicationPolicy{
		lookupTimeout:   20 * time.Millisecond,
		harvestTimeout:  40 * time.Millisecond,
		perPeerTimeout:  10 * time.Millisecond,
		overheadReserve: 5 * time.Millisecond,
		peerCount:       20,
		quorum:          8,
		now:             time.Now,
	}
}

func testAcknowledgedPublisher(
	t *testing.T,
	lookup ClosestPeerSource,
	sender *senderStub,
	validator *validatingStub,
	observer *acknowledgedObserverStub,
	policy acknowledgedPublicationPolicy,
) *AcknowledgedPublisher {
	t.Helper()
	publisher, err := newAcknowledgedPublisher(AcknowledgedPublisherConfig{
		Key: "fixed", Self: ackPeerIDs(99, 1)[0], Lookup: lookup, Sender: sender,
		Validator: validator, Observer: observer,
	}, policy)
	if err != nil {
		t.Fatal(err)
	}
	return publisher
}

func publicationContext(t *testing.T, duration time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), duration)
	t.Cleanup(cancel)
	return ctx
}

func TestNewAcknowledgedPublisherRejectsUnboundedConfiguration(t *testing.T) {
	base := AcknowledgedPublisherConfig{
		Key: "fixed", Self: ackPeerIDs(99, 1)[0],
		Lookup: closestPeersFunc(func(context.Context, string) ([]peer.ID, error) { return nil, nil }),
		Sender: new(senderStub), Validator: new(validatingStub),
	}
	for _, tc := range []struct {
		name   string
		mutate func(*AcknowledgedPublisherConfig)
	}{
		{name: "key", mutate: func(cfg *AcknowledgedPublisherConfig) { cfg.Key = "" }},
		{name: "self", mutate: func(cfg *AcknowledgedPublisherConfig) { cfg.Self = "" }},
		{name: "lookup", mutate: func(cfg *AcknowledgedPublisherConfig) { cfg.Lookup = nil }},
		{name: "sender", mutate: func(cfg *AcknowledgedPublisherConfig) { cfg.Sender = nil }},
		{name: "validator", mutate: func(cfg *AcknowledgedPublisherConfig) { cfg.Validator = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			if _, err := newAcknowledgedPublisher(cfg, testAcknowledgedPolicy()); err == nil {
				t.Fatal("invalid configuration was accepted")
			}
		})
	}
}

func TestAcknowledgedPublisherInvalidRecordDoesNoNetworkWork(t *testing.T) {
	var lookups atomic.Int32
	lookup := closestPeersFunc(func(context.Context, string) ([]peer.ID, error) {
		lookups.Add(1)
		return ackPeerIDs(1, 20), nil
	})
	sender := new(senderStub)
	validator := &validatingStub{err: errors.New("invalid")}
	observer := new(acknowledgedObserverStub)
	publisher := testAcknowledgedPublisher(t, lookup, sender, validator, observer, testAcknowledgedPolicy())
	if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("bad")); err == nil {
		t.Fatal("invalid record was accepted")
	}
	if lookups.Load() != 0 || len(sender.calls) != 0 {
		t.Fatalf("network work = lookups %d sends %d, want zero", lookups.Load(), len(sender.calls))
	}
	_, observed := observer.snapshot()
	if observed.Outcome != AcknowledgedPublicationOutcomeValidationError {
		t.Fatalf("outcome = %q", observed.Outcome)
	}
}

func TestAcknowledgedPublisherUsesCancelledPartialAndDistinctQuorum(t *testing.T) {
	peers := ackPeerIDs(1, 20)
	lookup := closestPeersFunc(func(ctx context.Context, _ string) ([]peer.ID, error) {
		<-ctx.Done()
		return append([]peer.ID(nil), peers...), ctx.Err()
	})
	acks := make(map[peer.ID]bool)
	for _, id := range peers[:8] {
		acks[id] = true
	}
	sender := &senderStub{acks: acks}
	observer := new(acknowledgedObserverStub)
	publisher := testAcknowledgedPublisher(t, lookup, sender, new(validatingStub), observer, testAcknowledgedPolicy())
	if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record")); err != nil {
		t.Fatal(err)
	}
	lookupObservation, publication := observer.snapshot()
	if lookupObservation.Outcome != PeerLookupOutcomePartial || lookupObservation.ReturnedPeers != 20 ||
		lookupObservation.SelectedPeers != 20 {
		t.Fatalf("lookup observation = %+v", lookupObservation)
	}
	if publication.Outcome != AcknowledgedPublicationOutcomeQuorum || publication.Attempted != 20 ||
		publication.Acknowledged != 8 || publication.Quorum != 8 {
		t.Fatalf("publication observation = %+v", publication)
	}
	if len(sender.calls) != 20 {
		t.Fatalf("sender calls = %d", len(sender.calls))
	}
}

func TestAcknowledgedPublisherDeterministicallySelectsClosestTwenty(t *testing.T) {
	self := ackPeerIDs(99, 1)[0]
	peers := ackPeerIDs(1, 25)
	input := append([]peer.ID{"", self, peers[7], peers[7]}, peers...)
	slices.Reverse(input)
	lookup := closestPeersFunc(func(context.Context, string) ([]peer.ID, error) { return input, nil })
	sender := &senderStub{acks: make(map[peer.ID]bool)}
	for _, id := range peers {
		sender.acks[id] = true
	}
	publisher := testAcknowledgedPublisher(t, lookup, sender, new(validatingStub),
		new(acknowledgedObserverStub), testAcknowledgedPolicy())
	if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record")); err != nil {
		t.Fatal(err)
	}
	want := kbucket.SortClosestPeers(peers, kbucket.ConvertKey("fixed"))[:20]
	sender.mu.Lock()
	got := append([]peer.ID(nil), sender.calls...)
	sender.mu.Unlock()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("selected = %v, want %v", got, want)
	}
}

func TestAcknowledgedPublisherRejectsPeerUnderflowWithoutSends(t *testing.T) {
	peers := ackPeerIDs(1, 19)
	self := ackPeerIDs(99, 1)[0]
	input := append(append([]peer.ID{"", self, peers[0]}, peers...), peers[0])
	sender := new(senderStub)
	observer := new(acknowledgedObserverStub)
	publisher := testAcknowledgedPublisher(t,
		closestPeersFunc(func(context.Context, string) ([]peer.ID, error) { return input, nil }),
		sender, new(validatingStub), observer, testAcknowledgedPolicy())
	err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record"))
	if err == nil || len(sender.calls) != 0 {
		t.Fatalf("underflow err=%v sends=%d", err, len(sender.calls))
	}
	_, publication := observer.snapshot()
	if publication.Outcome != AcknowledgedPublicationOutcomePeerUnderflow || publication.Selected != 19 {
		t.Fatalf("publication = %+v", publication)
	}
}

func TestAcknowledgedPublisherRejectsSevenDistinctAcknowledgements(t *testing.T) {
	peers := ackPeerIDs(1, 20)
	acks := make(map[peer.ID]bool)
	for _, id := range peers[:7] {
		acks[id] = true
	}
	sender := &senderStub{acks: acks}
	observer := new(acknowledgedObserverStub)
	publisher := testAcknowledgedPublisher(t,
		closestPeersFunc(func(context.Context, string) ([]peer.ID, error) { return peers, nil }),
		sender, new(validatingStub), observer, testAcknowledgedPolicy())
	err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record"))
	if err == nil {
		t.Fatal("sub-quorum publication succeeded")
	}
	_, publication := observer.snapshot()
	if publication.Outcome != AcknowledgedPublicationOutcomeSubQuorum || publication.Acknowledged != 7 {
		t.Fatalf("publication = %+v", publication)
	}
	seen := make(map[peer.ID]int)
	for _, id := range sender.calls {
		seen[id]++
	}
	if len(seen) != 20 {
		t.Fatalf("distinct attempted peers = %d", len(seen))
	}
	for id, calls := range seen {
		if calls != 1 {
			t.Fatalf("peer %s attempted %d times", id, calls)
		}
	}
}

func TestAcknowledgedPublisherHarvestOutliveIsBoundedAndRecovers(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 2)
	var calls atomic.Int32
	var active atomic.Int32
	var maxActive atomic.Int32
	lookup := closestPeersFunc(func(context.Context, string) ([]peer.ID, error) {
		calls.Add(1)
		current := active.Add(1)
		defer active.Add(-1)
		for {
			prior := maxActive.Load()
			if current <= prior || maxActive.CompareAndSwap(prior, current) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		return ackPeerIDs(1, 20), context.DeadlineExceeded
	})
	policy := testAcknowledgedPolicy()
	observer := new(acknowledgedObserverStub)
	sender := &senderStub{acks: make(map[peer.ID]bool)}
	for _, id := range ackPeerIDs(1, 20) {
		sender.acks[id] = true
	}
	publisher := testAcknowledgedPublisher(t, lookup, sender, new(validatingStub), observer, policy)

	if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record")); err == nil {
		t.Fatal("outer harvest timeout succeeded")
	}
	<-entered
	for range 3 {
		if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record")); err == nil {
			t.Fatal("busy harvest attempt succeeded")
		}
	}
	if calls.Load() != 1 || maxActive.Load() != 1 || len(sender.calls) != 0 {
		t.Fatalf("calls=%d max_active=%d sends=%d", calls.Load(), maxActive.Load(), len(sender.calls))
	}
	observer.mu.Lock()
	if observer.harvestActive != 1 || observer.harvestMax != 1 || observer.harvestTimeout != 1 ||
		observer.harvestBusy != 3 {
		t.Fatalf("observer = %+v", observer)
	}
	observer.mu.Unlock()
	close(release)
	deadline := time.Now().Add(time.Second)
	for {
		publisher.harvestMu.Lock()
		finished := publisher.harvest == nil
		publisher.harvestMu.Unlock()
		if finished {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("harvest gate did not clear")
		}
		time.Sleep(time.Millisecond)
	}
	if err := publisher.PutValue(publicationContext(t, time.Second), "fixed", []byte("record")); err != nil {
		t.Fatalf("publisher did not recover: %v", err)
	}
	if calls.Load() != 2 || maxActive.Load() != 1 {
		t.Fatalf("after recovery calls=%d max_active=%d", calls.Load(), maxActive.Load())
	}
}

func TestAcknowledgedPublisherBudgetGates(t *testing.T) {
	policy := testAcknowledgedPolicy()
	peers := ackPeerIDs(1, 20)
	for _, tc := range []struct {
		name       string
		parent     time.Duration
		lookupWait time.Duration
		wantCalls  int32
		wantSends  int
	}{
		{name: "fresh parent", parent: 100 * time.Millisecond, lookupWait: policy.lookupTimeout, wantCalls: 1, wantSends: 20},
		{name: "shortened valid parent", parent: 45 * time.Millisecond, lookupWait: policy.lookupTimeout, wantCalls: 1, wantSends: 20},
		{name: "insufficient parent", parent: 34 * time.Millisecond, wantCalls: 0, wantSends: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			lookup := closestPeersFunc(func(ctx context.Context, _ string) ([]peer.ID, error) {
				calls.Add(1)
				if tc.lookupWait > 0 {
					timer := time.NewTimer(tc.lookupWait)
					defer timer.Stop()
					select {
					case <-timer.C:
					case <-ctx.Done():
					}
				}
				return peers, context.DeadlineExceeded
			})
			sender := &senderStub{acks: make(map[peer.ID]bool)}
			for _, id := range peers {
				sender.acks[id] = true
			}
			publisher := testAcknowledgedPublisher(t, lookup, sender, new(validatingStub),
				new(acknowledgedObserverStub), policy)
			err := publisher.PutValue(publicationContext(t, tc.parent), "fixed", []byte("record"))
			if tc.wantSends == 20 && err != nil {
				t.Fatal(err)
			}
			if tc.wantSends == 0 && err == nil {
				t.Fatal("budget failure succeeded")
			}
			if calls.Load() != tc.wantCalls || len(sender.calls) != tc.wantSends {
				t.Fatalf("calls=%d sends=%d, want %d/%d", calls.Load(), len(sender.calls), tc.wantCalls, tc.wantSends)
			}
		})
	}
}

func TestAcknowledgedPublisherNeverSucceedsAfterParentExpiry(t *testing.T) {
	policy := testAcknowledgedPolicy()
	policy.lookupTimeout = 5 * time.Millisecond
	policy.perPeerTimeout = 10 * time.Millisecond
	policy.overheadReserve = time.Millisecond
	peers := ackPeerIDs(1, 20)
	sender := &senderStub{call: func(ctx context.Context, _ peer.ID) error {
		<-ctx.Done()
		return nil
	}}
	publisher := testAcknowledgedPublisher(t,
		closestPeersFunc(func(context.Context, string) ([]peer.ID, error) { return peers, nil }),
		sender, new(validatingStub), new(acknowledgedObserverStub), policy)
	err := publisher.PutValue(publicationContext(t, 20*time.Millisecond), "fixed", []byte("record"))
	if err == nil {
		t.Fatal("publisher reported success after parent expiry")
	}
}

func ackPeerIDs(start, count int) []peer.ID {
	out := make([]peer.ID, 0, count)
	for i := start; i < start+count; i++ {
		out = append(out, peer.ID(fmt.Sprintf("peer-%03d", i)))
	}
	return out
}
