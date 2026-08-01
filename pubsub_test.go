package pubsub

import (
	"bytes"
	"context"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/x/simlibp2p"
	"github.com/marcopolo/simnet"
)

// synctestTest wraps synctest.Test with GOMAXPROCS(1) to work around a Go
// runtime bug where concurrent bubble timer firing corrupts TSan state.
// https://github.com/golang/go/issues/78156
func synctestTest(t *testing.T, f func(t *testing.T)) {
	if raceEnabled {
		prev := runtime.GOMAXPROCS(1)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}
	synctest.Test(t, f)
}

func TestClearPeerFromTopicsStateRemovesEmptyTopicMap(t *testing.T) {
	pid := peer.ID("peer-a")
	other := peer.ID("peer-b")

	ps := &PubSub{
		topics: map[string]map[peer.ID]peerTopicState{
			"only-peer": {
				pid: {},
			},
			"shared": {
				pid:   {},
				other: {},
			},
			"other-only": {
				other: {},
			},
		},
	}

	ps.clearPeerFromTopicsState(pid)

	if _, ok := ps.topics["only-peer"]; ok {
		t.Fatal("expected topic map to be removed after clearing its last peer")
	}
	if _, ok := ps.topics["shared"][pid]; ok {
		t.Fatal("expected cleared peer to be removed from non-empty topic map")
	}
	if _, ok := ps.topics["shared"][other]; !ok {
		t.Fatal("expected other peer to remain in non-empty topic map")
	}
	if _, ok := ps.topics["other-only"][other]; !ok {
		t.Fatal("expected unrelated topic map to remain unchanged")
	}
}

func TestHandleIncomingRPCUnsubscribeRemovesEmptyTopicMap(t *testing.T) {
	pid := peer.ID("peer-a")
	other := peer.ID("peer-b")
	onlyPeerTopic := "only-peer"
	sharedTopic := "shared"
	unsubscribe := false

	ps := &PubSub{
		rt: &FloodSubRouter{},
		topics: map[string]map[peer.ID]peerTopicState{
			onlyPeerTopic: {
				pid: {},
			},
			sharedTopic: {
				pid:   {},
				other: {},
			},
		},
	}

	ps.handleIncomingRPC(&RPC{
		RPC: pb.RPC{
			Subscriptions: []*pb.RPC_SubOpts{
				{
					Topicid:   &onlyPeerTopic,
					Subscribe: &unsubscribe,
				},
				{
					Topicid:   &sharedTopic,
					Subscribe: &unsubscribe,
				},
			},
		},
		from: pid,
	})

	if _, ok := ps.topics[onlyPeerTopic]; ok {
		t.Fatal("expected topic map to be removed after unsubscribe clears its last peer")
	}
	if _, ok := ps.topics[sharedTopic][pid]; ok {
		t.Fatal("expected unsubscribed peer to be removed from non-empty topic map")
	}
	if _, ok := ps.topics[sharedTopic][other]; !ok {
		t.Fatal("expected other peer to remain in non-empty topic map")
	}
}

func getDefaultHosts(t *testing.T, n int) []host.Host {
	net, meta, err := simlibp2p.SimpleLibp2pNetwork(
		[]simlibp2p.NodeLinkSettingsAndCount{{
			LinkSettings: simnet.NodeBiDiLinkSettings{
				Downlink: simnet.LinkSettings{BitsPerSecond: 20 * simlibp2p.OneMbps},
				Uplink:   simnet.LinkSettings{BitsPerSecond: 20 * simlibp2p.OneMbps},
			},
			Count: n,
		}},
		simnet.StaticLatency(time.Millisecond),
		simlibp2p.NetworkSettings{},
	)
	if err != nil {
		t.Fatal(err)
	}
	net.Start()
	t.Cleanup(func() {
		for _, h := range meta.Nodes {
			h.Close()
		}
		net.Close()
	})
	return meta.Nodes
}

// See https://github.com/libp2p/go-libp2p-pubsub/issues/426
func TestPubSubRemovesBlacklistedPeer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		hosts := getDefaultHosts(t, 2)

		bl := NewMapBlacklist()

		psubs0 := getPubsub(ctx, hosts[0])
		psubs1 := getPubsub(ctx, hosts[1], WithBlacklist(bl))
		connect(t, hosts[0], hosts[1])

		// Bad peer is blacklisted after it has connected.
		// Calling p.BlacklistPeer directly does the right thing but we should also clean
		// up the peer if it has been added the the blacklist by another means.
		withRouter(psubs1, func(r PubSubRouter) {
			bl.Add(hosts[0].ID())
		})

		_, err := psubs0.Subscribe("test")
		if err != nil {
			t.Fatal(err)
		}

		sub1, err := psubs1.Subscribe("test")
		if err != nil {
			t.Fatal(err)
		}

		time.Sleep(time.Millisecond * 100)

		psubs0.Publish("test", []byte("message"))

		wctx, cancel2 := context.WithTimeout(ctx, 1*time.Second)
		defer cancel2()

		_, _ = sub1.Next(wctx)

		// Explicitly cancel context so PubSub cleans up peer channels.
		// Issue 426 reports a panic due to a peer channel being closed twice.
		cancel()
		time.Sleep(time.Millisecond * 100)
	})
}

func TestInjectInboundRPCDeliversToSubscriber(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hosts := getDefaultHosts(t, 2)
		psubs := getPubsubs(ctx, hosts)
		connect(t, hosts[0], hosts[1])

		topic := "inject-topic"
		sub, err := psubs[0].Subscribe(topic)
		if err != nil {
			t.Fatal(err)
		}

		data := []byte("injected off-stream")
		sender := psubs[1]
		pmsg := &pb.Message{
			Data:  data,
			Topic: &topic,
			From:  []byte(sender.signID),
			Seqno: sender.nextSeqno(),
		}
		if err := signMessage(sender.signID, sender.signKey, pmsg); err != nil {
			t.Fatal(err)
		}

		rpc := &RPC{RPC: pb.RPC{Publish: []*pb.Message{pmsg}}}
		if err := psubs[0].InjectInboundRPC(hosts[1].ID(), rpc); err != nil {
			t.Fatal(err)
		}

		got, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, got.Data) {
			t.Fatalf("got wrong message data: %q", got.Data)
		}
		if got.ReceivedFrom != hosts[1].ID() {
			t.Fatalf("expected message received from %s, got %s", hosts[1].ID(), got.ReceivedFrom)
		}
	})
}

func TestInjectInboundRPCRejectsInvalidArguments(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hosts := getDefaultHosts(t, 2)
		psubs := getPubsubs(ctx, hosts)
		connect(t, hosts[0], hosts[1])

		if err := psubs[0].InjectInboundRPC(hosts[1].ID(), nil); err == nil {
			t.Fatal("expected an error when injecting a nil rpc")
		}

		if err := psubs[0].InjectInboundRPC("", &RPC{}); err == nil {
			t.Fatal("expected an error when injecting with an empty peer ID")
		}
	})
}

// admissionBlacklist is a Blacklist whose verdict can be flipped while pubsub is
// running, as a dynamic admission policy would.
type admissionBlacklist struct {
	mx      sync.Mutex
	blocked map[peer.ID]struct{}
}

func newAdmissionBlacklist(blocked ...peer.ID) *admissionBlacklist {
	b := &admissionBlacklist{blocked: make(map[peer.ID]struct{}, len(blocked))}
	for _, pid := range blocked {
		b.blocked[pid] = struct{}{}
	}
	return b
}

func (b *admissionBlacklist) Add(pid peer.ID) bool {
	b.mx.Lock()
	defer b.mx.Unlock()
	b.blocked[pid] = struct{}{}
	return true
}

func (b *admissionBlacklist) Contains(pid peer.ID) bool {
	b.mx.Lock()
	defer b.mx.Unlock()
	_, ok := b.blocked[pid]
	return ok
}

func (b *admissionBlacklist) admit(pid peer.ID) {
	b.mx.Lock()
	defer b.mx.Unlock()
	delete(b.blocked, pid)
}

func TestRestagePeerAfterBlacklistAdmitsPeer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hosts := getDefaultHosts(t, 2)
		blocked := hosts[0].ID()
		bl := newAdmissionBlacklist(blocked)

		psub0 := getPubsub(ctx, hosts[0])
		psub1 := getPubsub(ctx, hosts[1], WithBlacklist(bl))

		topic := "restage-topic"
		if _, err := psub0.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
		sub1, err := psub1.Subscribe(topic)
		if err != nil {
			t.Fatal(err)
		}

		connect(t, hosts[0], hosts[1])
		time.Sleep(500 * time.Millisecond)

		if slices.Contains(psub1.ListPeers(topic), blocked) {
			t.Fatal("expected blacklisted peer not to be staged")
		}

		// Negative control: admitting the peer on its own does not re-trigger staging.
		bl.admit(blocked)
		time.Sleep(500 * time.Millisecond)

		if slices.Contains(psub1.ListPeers(topic), blocked) {
			t.Fatal("expected peer to stay unstaged until RestagePeer is called")
		}

		psub1.RestagePeer(blocked)
		time.Sleep(500 * time.Millisecond)

		if !slices.Contains(psub1.ListPeers(topic), blocked) {
			t.Fatal("expected peer to be staged after RestagePeer")
		}

		data := []byte("delivered after restage")
		if err := psub0.Publish(topic, data); err != nil {
			t.Fatal(err)
		}

		wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
		defer wcancel()

		got, err := sub1.Next(wctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, got.Data) {
			t.Fatalf("got wrong message data: %q", got.Data)
		}
	})
}

func TestRestagePeerQueuesPeerAndSignalsLoop(t *testing.T) {
	// No peer loop is running, so the pending set is inspectable directly.
	ps := &PubSub{
		newPeers:     make(chan struct{}, 1),
		newPeersPend: make(map[peer.ID]struct{}),
	}

	ps.RestagePeer("")
	if len(ps.newPeersPend) != 0 {
		t.Fatal("expected an empty peer ID not to be queued for staging")
	}

	pid := peer.ID("peer-a")
	ps.RestagePeer(pid)
	if _, ok := ps.newPeersPend[pid]; !ok {
		t.Fatal("expected peer to be queued for staging")
	}

	select {
	case <-ps.newPeers:
	default:
		t.Fatal("expected the peer loop to be signalled")
	}
}

func TestInjectInboundRPCAfterContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Unbuffered and unread, so the context case is the only one that can proceed.
	ps := &PubSub{ctx: ctx, incoming: make(chan incomingUnion)}

	done := make(chan error, 1)
	go func() { done <- ps.InjectInboundRPC(peer.ID("peer-a"), &RPC{}) }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error when injecting after the context was cancelled")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("InjectInboundRPC blocked after the context was cancelled")
	}
}
