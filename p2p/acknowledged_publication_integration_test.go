package p2p_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ipfs/boxo/ipns"
	boxopath "github.com/ipfs/boxo/path"
	blocks "github.com/ipfs/go-block-format"
	libp2p "github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	dhtpb "github.com/libp2p/go-libp2p-kad-dht/pb"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/blobarchive/bloar/p2p"
)

type fixedClosestPeers []peer.ID

func (p fixedClosestPeers) GetClosestPeers(context.Context, string) ([]peer.ID, error) {
	return append([]peer.ID(nil), p...), nil
}

func TestAcknowledgedPublisherValidatedEchoAndIndependentRetrieval(t *testing.T) {
	publisherHost, resolverHost := newAckTestHost(t), newAckTestHost(t)
	publisherDHT, resolverDHT := newAckTestDHT(t, publisherHost), newAckTestDHT(t, resolverHost)
	targets := make([]host.Host, 0, p2p.AcknowledgedPublicationPeerCount)
	targetIDs := make(fixedClosestPeers, 0, p2p.AcknowledgedPublicationPeerCount)
	for range p2p.AcknowledgedPublicationPeerCount {
		target := newAckTestHost(t)
		_ = newAckTestDHT(t, target)
		connectAckTestHost(t, publisherHost, target)
		targets = append(targets, target)
		targetIDs = append(targetIDs, target.ID())
	}
	connectAckTestHost(t, resolverHost, targets[0])
	waitAckTest(t, func() bool { return resolverDHT.RoutingTable().Size() >= 1 })

	signingKey, signingPublicKey, err := libp2pcrypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signingPeer, err := peer.IDFromPublicKey(signingPublicKey)
	if err != nil {
		t.Fatal(err)
	}
	name := ipns.NameFromPeer(signingPeer)
	key := string(name.RoutingKey())
	target := blocks.NewBlock([]byte("BLOAR acknowledged publisher integration test")).Cid()
	record, err := ipns.NewRecord(signingKey, boxopath.FromCid(target), 1, time.Now().Add(time.Hour), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ipns.MarshalRecord(record)
	if err != nil {
		t.Fatal(err)
	}

	messenger, err := dhtpb.NewProtocolMessenger(publisherDHT.MessageSender())
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := p2p.NewAcknowledgedPublisher(p2p.AcknowledgedPublisherConfig{
		Key: key, Self: publisherHost.ID(), Lookup: targetIDs,
		Validator: publisherDHT.Validator, Sender: messenger,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if err := publisher.PutValue(ctx, key, raw); err != nil {
		t.Fatalf("direct validated publication: %v", err)
	}

	resolved, err := resolverDHT.GetValue(t.Context(), key)
	if err != nil {
		t.Fatalf("independent retrieval: %v", err)
	}
	if !bytes.Equal(resolved, raw) {
		t.Fatal("independent retrieval returned different IPNS bytes")
	}
	decoded, err := ipns.UnmarshalRecord(resolved)
	if err != nil {
		t.Fatal(err)
	}
	if err := ipns.ValidateWithName(decoded, name); err != nil {
		t.Fatalf("validate independently retrieved record: %v", err)
	}
}

func newAckTestHost(t *testing.T) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Errorf("closing host: %v", err)
		}
	})
	return h
}

func newAckTestDHT(t *testing.T, h host.Host) *dht.IpfsDHT {
	t.Helper()
	router, err := dht.New(h, dht.Mode(dht.ModeServer), dht.BootstrapPeers())
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := router.Close(); err != nil {
			t.Errorf("closing DHT: %v", err)
		}
	})
	return router
}

func connectAckTestHost(t *testing.T, from, to host.Host) {
	t.Helper()
	if err := from.Connect(t.Context(), peer.AddrInfo{ID: to.ID(), Addrs: to.Addrs()}); err != nil {
		t.Fatal(err)
	}
}

func waitAckTest(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for acknowledged-publication integration state")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
