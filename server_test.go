package kolorpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	koloid "github.com/ciranda-dev/kolo-id"
	koloipc "github.com/ciranda-dev/kolo-ipc"
	koloswarm "github.com/ciranda-dev/kolo-swarm"

	kolov1 "github.com/ciranda-dev/kolo-rpc/gen/kolo/v1"
)

// node starts a swarm on loopback with no kolo-dht servers, serves it on a new socket and returns a client.
func node(t *testing.T, cfg *Config) (*koloswarm.Swarm, *Client) {
	t.Helper()
	id, err := koloid.Generate()
	if err != nil {
		t.Fatal(err)
	}
	sw, err := koloswarm.New(context.Background(), "127.0.0.1:0", id, nil)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "krpc")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "kolo.sock")
	l, err := koloipc.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(sw, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	c := NewClient(path)
	t.Cleanup(func() {
		c.Close()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
		sw.Close()
		os.RemoveAll(dir)
	})
	return sw, c
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func code(err error) connect.Code { return connect.CodeOf(err) }

// connected joins both nodes to topic and connects a to b through the RPC calls.
func connected(t *testing.T, ctx context.Context, a, b *Client, bSwarm *koloswarm.Swarm, topic []byte) {
	t.Helper()
	for _, c := range []*Client{a, b} {
		if _, err := c.Join(ctx, &kolov1.JoinRequest{Topic: topic, Lookup: true}); err != nil {
			t.Fatalf("Join: %v", err)
		}
	}
	req := &kolov1.ConnectRequest{Topic: topic, PublicKey: bSwarm.PublicKey(), Addr: bSwarm.Addr().String(), From: "127.0.0.1"}
	if _, err := a.Connect(ctx, req); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func TestNode(t *testing.T) {
	checkGoroutines(t)
	ctx := testCtx(t)
	aSwarm, a := node(t, nil)
	bSwarm, b := node(t, nil)
	topic := bytes.Repeat([]byte{7}, 32)

	id, err := a.Identity(ctx, &kolov1.IdentityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(id.GetPublicKey(), aSwarm.PublicKey()) {
		t.Fatal("Identity returned another key")
	}

	events, err := b.Events(ctx, &kolov1.EventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer events.Close()
	events.ResponseHeader() // the server sends its headers once the call is subscribed
	connected(t, ctx, a, b, bSwarm, topic)

	var ev *kolov1.Event
	for events.Receive() {
		if ev = events.Msg().GetEvent(); ev.GetKind() == kolov1.EventKind_EVENT_KIND_CONNECTED {
			break
		}
	}
	if ev.GetKind() != kolov1.EventKind_EVENT_KIND_CONNECTED || !bytes.Equal(ev.GetPeer().GetPublicKey(), aSwarm.PublicKey()) {
		t.Fatalf("event %v, err %v; want Connected of a", ev, events.Err())
	}

	peers, err := b.Peers(ctx, &kolov1.PeersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(peers.GetPeers()) != 1 || !bytes.Equal(peers.GetPeers()[0].GetPublicKey(), aSwarm.PublicKey()) ||
		len(peers.GetPeers()[0].GetTopics()) != 1 || !bytes.Equal(peers.GetPeers()[0].GetTopics()[0], topic) {
		t.Fatalf("Peers = %v", peers.GetPeers())
	}

	acc, err := b.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	open, err := a.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := open.Send(&kolov1.OpenStreamRequest{PublicKey: bSwarm.PublicKey(), Data: []byte("hello ")}); err != nil {
		t.Fatal(err)
	}
	if err := open.Send(&kolov1.OpenStreamRequest{Data: []byte("there")}); err != nil {
		t.Fatal(err)
	}
	if err := open.CloseRequest(); err != nil {
		t.Fatal(err)
	}

	first, err := acc.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.GetPublicKey(), aSwarm.PublicKey()) {
		t.Fatalf("AcceptStream names %x, want a", first.GetPublicKey())
	}
	var got []byte
	got = append(got, first.GetData()...)
	for {
		m, err := acc.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err == nil && len(m.GetData()) == 0 {
			continue
		}
		if err != nil {
			t.Fatalf("accepting side: %v", err)
		}
		got = append(got, m.GetData()...)
		if string(got) == "hello there" {
			break
		}
	}
	if string(got) != "hello there" {
		t.Fatalf("accepting side read %q", got)
	}
	if err := acc.Send(&kolov1.AcceptStreamRequest{Data: []byte("bye")}); err != nil {
		t.Fatal(err)
	}
	if err := acc.CloseRequest(); err != nil {
		t.Fatal(err)
	}
	var back []byte
	for {
		m, err := open.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("opening side: %v", err)
		}
		back = append(back, m.GetData()...)
	}
	if string(back) != "bye" {
		t.Fatalf("opening side read %q", back)
	}
	if err := open.CloseResponse(); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := acc.Receive(); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatalf("accepting side end: %v", err)
			}
			break
		}
	}
	acc.CloseResponse()

	if _, err := a.Leave(ctx, &kolov1.LeaveRequest{Topic: topic}); err != nil {
		t.Fatal(err)
	}
	for events.Receive() {
		if events.Msg().GetEvent().GetKind() == kolov1.EventKind_EVENT_KIND_LOST {
			return
		}
	}
	t.Fatalf("no Lost after Leave: %v", events.Err())
}

func TestErrors(t *testing.T) {
	checkGoroutines(t)
	ctx := testCtx(t)
	_, a := node(t, nil)
	bSwarm, b := node(t, nil)
	topic := bytes.Repeat([]byte{8}, 32)

	if _, err := a.Join(ctx, &kolov1.JoinRequest{Topic: []byte("short")}); code(err) != connect.CodeInvalidArgument {
		t.Fatalf("Join with a short topic: %v", err)
	}
	if _, err := a.Connect(ctx, &kolov1.ConnectRequest{Topic: topic, PublicKey: bSwarm.PublicKey(), Addr: "[::1]:1"}); code(err) != connect.CodeInvalidArgument {
		t.Fatalf("Connect to IPv6: %v", err)
	}
	if _, err := a.Join(ctx, &kolov1.JoinRequest{Topic: topic, Lookup: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Join(ctx, &kolov1.JoinRequest{Topic: topic, Lookup: true}); code(err) != connect.CodeInvalidArgument {
		t.Fatalf("second Join: %v", err)
	}

	open, err := a.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := open.Send(&kolov1.OpenStreamRequest{PublicKey: bSwarm.PublicKey()}); err != nil {
		t.Fatal(err)
	}
	if _, err := open.Receive(); code(err) != connect.CodeNotFound {
		t.Fatalf("OpenStream to a key that is not connected: %v", err)
	}
	open.CloseRequest()
	open.CloseResponse()

	if _, err := b.Join(ctx, &kolov1.JoinRequest{Topic: topic, Lookup: true}); err != nil {
		t.Fatal(err)
	}
	req := &kolov1.ConnectRequest{Topic: topic, PublicKey: bSwarm.PublicKey(), Addr: bSwarm.Addr().String(), From: "127.0.0.1"}
	if _, err := a.Connect(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Connect(ctx, req); code(err) != connect.CodeAlreadyExists {
		t.Fatalf("second Connect: %v", err)
	}
}

func TestCancelAccept(t *testing.T) {
	checkGoroutines(t)
	_, a := node(t, nil)
	ctx, cancel := context.WithCancel(testCtx(t))
	acc, err := a.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := acc.Send(nil); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := acc.Receive(); code(err) != connect.CodeCanceled {
		t.Fatalf("AcceptStream after cancel: %v", err)
	}
	acc.CloseRequest()
	acc.CloseResponse()
}

func TestEventsFallBehind(t *testing.T) {
	s, err := NewServer(nil, &Config{EventBuffer: 1})
	if err != nil {
		t.Fatal(err)
	}
	sub := &subscriber{events: make(chan *kolov1.Event, 1), behind: make(chan struct{})}
	s.subs[sub] = struct{}{}
	s.publish(&kolov1.Event{})
	s.publish(&kolov1.Event{})
	select {
	case <-sub.behind:
	default:
		t.Fatal("a full subscriber was kept")
	}
	if len(s.subs) != 0 {
		t.Fatal("the subscriber that fell behind is still listed")
	}
}

func TestConfig(t *testing.T) {
	if _, err := NewServer(nil, &Config{MaxMessageBytes: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative MaxMessageBytes: %v", err)
	}
}

func TestMessageLimit(t *testing.T) {
	checkGoroutines(t)
	ctx := testCtx(t)
	_, a := node(t, &Config{MaxMessageBytes: 64})
	_, err := a.Join(ctx, &kolov1.JoinRequest{Topic: make([]byte, 100)})
	if code(err) != connect.CodeResourceExhausted {
		t.Fatalf("Join over MaxMessageBytes: %v", err)
	}
}

func TestServeClosesOnSwarmClose(t *testing.T) {
	checkGoroutines(t)
	id, _ := koloid.Generate()
	sw, err := koloswarm.New(context.Background(), "127.0.0.1:0", id, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sw.Close()
	dir, err := os.MkdirTemp("", "krpc")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	l, err := koloipc.Listen(filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	srv, _ := NewServer(sw, nil)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(context.Background(), l) }()
	sw.Close()
	if err := <-done; !errors.Is(err, koloswarm.ErrClosed) {
		t.Fatalf("Serve after the swarm closed: %v", err)
	}
	if _, err := net.Dial("unix", filepath.Join(dir, "s")); err == nil {
		t.Fatal("the socket still accepts after Serve returned")
	}
}
