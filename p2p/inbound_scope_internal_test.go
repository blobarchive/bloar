package p2p

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/sec"
	"github.com/libp2p/go-libp2p/core/transport"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	"github.com/libp2p/go-libp2p/p2p/net/upgrader"
	"github.com/libp2p/go-libp2p/p2p/security/insecure"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// A remote peer can complete the security and muxer handshake and then hang up
// while its connection is still queued for the swarm. The listener skips such a
// connection on Accept; it must also release the connection's resource scope.
// Otherwise every one of them keeps a system inbound-connection slot and a file
// descriptor reserved for the life of the process, and once those reservations
// reach the configured inbound limit the host refuses every new inbound peer.
//
// The test only asserts after it has proven the precondition: Accept returned
// the live connection queued behind the dead one, so the dead connection was
// skipped while its reservation was held. An attempt in which the dead
// connection is not yet observed closed when Accept reaches it proves nothing
// and is retried on a fresh listener; running out of attempts fails the test
// instead of passing it.
func TestInboundConnectionClosedBeforeAcceptReleasesItsReservation(t *testing.T) {
	resolved, err := resolveResourceControls(ConnectionManagerConfig{}, ResourceManagerConfig{}, nil)
	if err != nil {
		t.Fatalf("resolving default resource controls: %v", err)
	}

	const attempts = 20
	for attempt := 1; attempt <= attempts; attempt++ {
		if inboundSkipReleasesReservation(t, resolved.resources) {
			return
		}
	}
	t.Fatalf("Accept never skipped a remotely closed connection in %d attempts; the release invariant was not exercised", attempts)
}

// inboundSkipReleasesReservation reports false when the attempt could not set
// up a skipped connection, and fails the test when a skipped connection's
// reservation is not released.
func inboundSkipReleasesReservation(t *testing.T, limits ResourceManagerConfig) bool {
	t.Helper()
	rm, err := rcmgr.NewResourceManager(resourceLimiter(limits), rcmgr.WithMetricsDisabled())
	if err != nil {
		t.Fatalf("building resource manager: %v", err)
	}
	defer rm.Close()

	serverID, serverKey := newScopeTestIdentity(t)
	server := newScopeTestUpgrader(t, serverID, serverKey, rm)
	mal, err := manet.Listen(ma.StringCast("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	ln := server.UpgradeGatedMaListener(nil, server.GateMaListener(mal))
	defer ln.Close()

	clientID, clientKey := newScopeTestIdentity(t)
	client := newScopeTestUpgrader(t, clientID, clientKey, &network.NullResourceManager{})
	baseline := systemScopeStat(t, rm)

	// The server upgrades each inbound connection in the background and queues
	// it for Accept; the inbound count proves its scope is reserved.
	dead, deadRaw := dialUpgraded(t, client, ln.Multiaddr(), serverID)
	waitForSystemInbound(t, rm, baseline.NumConnsInbound+1, "dead connection's reservation")
	if err := dead.Close(); err != nil {
		t.Fatalf("closing dead connection from the remote side: %v", err)
	}
	live, liveRaw := dialUpgraded(t, client, ln.Multiaddr(), serverID)
	defer live.Close()
	waitForSystemInbound(t, rm, baseline.NumConnsInbound+2, "live connection's reservation")

	accepted, err := ln.Accept()
	if err != nil {
		t.Fatalf("accepting: %v", err)
	}
	if accepted.RemoteMultiaddr().Equal(deadRaw.LocalMultiaddr()) {
		// The dead connection was still open when Accept reached it, so nothing
		// was skipped. Closing it releases its scope normally.
		accepted.Close()
		return false
	}
	if !accepted.RemoteMultiaddr().Equal(liveRaw.LocalMultiaddr()) {
		t.Fatalf("Accept returned %s, which is neither test connection", accepted.RemoteMultiaddr())
	}

	// The dead connection was skipped while its scope was reserved. Once the
	// live connection closes too, nothing holds a reservation.
	if err := accepted.Close(); err != nil {
		t.Fatalf("closing accepted connection: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := systemScopeStat(t, rm)
		if got.NumConnsInbound == baseline.NumConnsInbound && got.NumFD == baseline.NumFD {
			return true
		}
		if time.Now().After(deadline) {
			t.Fatalf("after a skipped remotely closed connection, system scope holds %d inbound connections and %d file descriptors; want baseline %d and %d",
				got.NumConnsInbound, got.NumFD, baseline.NumConnsInbound, baseline.NumFD)
		}
		time.Sleep(time.Millisecond)
	}
}

func newScopeTestIdentity(t *testing.T) (peer.ID, crypto.PrivKey) {
	t.Helper()
	key, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	id, err := peer.IDFromPrivateKey(key)
	if err != nil {
		t.Fatalf("deriving peer ID: %v", err)
	}
	return id, key
}

func newScopeTestUpgrader(t *testing.T, id peer.ID, key crypto.PrivKey, rm network.ResourceManager) transport.Upgrader {
	t.Helper()
	u, err := upgrader.New(
		[]sec.SecureTransport{insecure.NewWithIdentity(insecure.ID, id, key)},
		[]upgrader.StreamMuxer{{ID: yamux.ID, Muxer: yamux.DefaultTransport}},
		nil, rm, nil,
	)
	if err != nil {
		t.Fatalf("building upgrader: %v", err)
	}
	return u
}

func dialUpgraded(t *testing.T, client transport.Upgrader, addr ma.Multiaddr, server peer.ID) (transport.CapableConn, manet.Conn) {
	t.Helper()
	raw, err := manet.Dial(addr)
	if err != nil {
		t.Fatalf("dialing: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := client.Upgrade(ctx, nil, raw, network.DirOutbound, server, &network.NullScope{})
	if err != nil {
		raw.Close()
		t.Fatalf("upgrading outbound connection: %v", err)
	}
	return conn, raw
}

func systemScopeStat(t *testing.T, rm network.ResourceManager) network.ScopeStat {
	t.Helper()
	var stat network.ScopeStat
	if err := rm.ViewSystem(func(s network.ResourceScope) error {
		stat = s.Stat()
		return nil
	}); err != nil {
		t.Fatalf("viewing system scope: %v", err)
	}
	return stat
}

func waitForSystemInbound(t *testing.T, rm network.ResourceManager, want int, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for systemScopeStat(t, rm).NumConnsInbound != want {
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s: system scope holds %d inbound connections; want %d",
				what, systemScopeStat(t, rm).NumConnsInbound, want)
		}
		time.Sleep(time.Millisecond)
	}
}
