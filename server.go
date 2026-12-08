package kolorpc

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sync"

	"connectrpc.com/connect"
	koloswarm "github.com/ciranda-dev/kolo-swarm"
	kolotransport "github.com/ciranda-dev/kolo-transport"

	kolov1 "github.com/ciranda-dev/kolo-rpc/gen/kolo/v1"
	"github.com/ciranda-dev/kolo-rpc/gen/kolo/v1/kolov1connect"
)

// Config sets the limits of a Server. A zero field takes its default.
type Config struct {
	// MaxMessageBytes caps one message the client sends. Default 4 MiB.
	MaxMessageBytes int
	// EventBuffer caps the events queued for one Events call; a call that falls behind ends with
	// RESOURCE_EXHAUSTED. Default 64.
	EventBuffer int
}

// ErrInvalidConfig means a negative Config field.
var ErrInvalidConfig = errors.New("kolorpc: invalid config")

// copyBuffer is the size of the data messages sent from a peer's stream.
const copyBuffer = 32 << 10

// Server answers the calls of NodeService for one swarm. It reads the swarm's events itself, so the
// application does not call Swarm.Next.
type Server struct {
	swarm *koloswarm.Swarm
	cfg   Config

	mu    sync.Mutex
	peers map[string]*koloswarm.Peer
	subs  map[*subscriber]struct{}

	incoming chan incoming
	wg       sync.WaitGroup
}

type incoming struct {
	key ed25519.PublicKey
	st  *kolotransport.Stream
}

type subscriber struct {
	events chan *kolov1.Event
	behind chan struct{}
}

// NewServer returns a Server for swarm.
func NewServer(swarm *koloswarm.Swarm, cfg *Config) (*Server, error) {
	var c Config
	if cfg != nil {
		c = *cfg
	}
	if c.MaxMessageBytes < 0 || c.EventBuffer < 0 {
		return nil, ErrInvalidConfig
	}
	if c.MaxMessageBytes == 0 {
		c.MaxMessageBytes = 4 << 20
	}
	if c.EventBuffer == 0 {
		c.EventBuffer = 64
	}
	return &Server{
		swarm:    swarm,
		cfg:      c,
		peers:    make(map[string]*koloswarm.Peer),
		subs:     make(map[*subscriber]struct{}),
		incoming: make(chan incoming),
	}, nil
}

// Serve answers the clients that connect to l, usually a koloipc.Listener, until ctx ends (nil) or the swarm
// closes (koloswarm.ErrClosed). It closes l, and may be called once.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle(kolov1connect.NewNodeServiceHandler(&service{s}, connect.WithReadMaxBytes(s.cfg.MaxMessageBytes)))
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:     mux,
		Protocols:   &protocols,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	errc := make(chan error, 2)
	go func() { errc <- s.run(ctx) }()
	go func() { errc <- srv.Serve(l) }()
	var err error
	pending := 2
	select {
	case err = <-errc:
		pending--
	case <-ctx.Done():
	}
	cancel()
	srv.Close()
	l.Close() // Serve may not have started when Close ran.
	for range pending {
		if e := <-errc; err == nil {
			err = e
		}
	}
	s.wg.Wait()
	if errors.Is(err, http.ErrServerClosed) || errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) {
		err = nil
	}
	return err
}

// run reads the swarm's events, tracks the peers, accepts their streams and hands the events to subscribers.
func (s *Server) run(ctx context.Context) error {
	for {
		ev, err := s.swarm.Next(ctx)
		if err != nil {
			return err
		}
		switch ev.Kind {
		case koloswarm.Connected:
			s.mu.Lock()
			s.peers[string(ev.Peer.PublicKey())] = ev.Peer
			s.mu.Unlock()
			s.wg.Add(1)
			go s.acceptStreams(ctx, ev.Peer)
		case koloswarm.Lost:
			s.mu.Lock()
			if s.peers[string(ev.Peer.PublicKey())] == ev.Peer {
				delete(s.peers, string(ev.Peer.PublicKey()))
			}
			s.mu.Unlock()
		}
		s.publish(eventMessage(ev))
	}
}

func (s *Server) publish(ev *kolov1.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for sub := range s.subs {
		select {
		case sub.events <- ev:
		default:
			delete(s.subs, sub)
			close(sub.behind)
		}
	}
}

func (s *Server) acceptStreams(ctx context.Context, p *koloswarm.Peer) {
	defer s.wg.Done()
	conn := p.Conn()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(conn.Context(), cancel)
	defer stop()
	for {
		st, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		select {
		case s.incoming <- incoming{key: p.PublicKey(), st: st}:
		case <-ctx.Done():
			st.CancelRead(0)
			st.CancelWrite(0)
			return
		}
	}
}

func (s *Server) peer(key []byte) *koloswarm.Peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peers[string(key)]
}

type service struct{ s *Server }

var _ kolov1connect.NodeServiceHandler = (*service)(nil)

func (h *service) Identity(context.Context, *kolov1.IdentityRequest) (*kolov1.IdentityResponse, error) {
	return &kolov1.IdentityResponse{PublicKey: h.s.swarm.PublicKey()}, nil
}

func (h *service) Join(ctx context.Context, req *kolov1.JoinRequest) (*kolov1.JoinResponse, error) {
	topic, err := parseTopic(req.GetTopic())
	if err != nil {
		return nil, err
	}
	opts := &koloswarm.JoinOptions{Announce: req.GetAnnounce(), Lookup: req.GetLookup(), MaxPeers: int(req.GetMaxPeers())}
	if err := h.s.swarm.Join(ctx, topic, opts); err != nil {
		return nil, connectError(err)
	}
	return &kolov1.JoinResponse{}, nil
}

func (h *service) Leave(_ context.Context, req *kolov1.LeaveRequest) (*kolov1.LeaveResponse, error) {
	topic, err := parseTopic(req.GetTopic())
	if err != nil {
		return nil, err
	}
	h.s.swarm.Leave(topic)
	return &kolov1.LeaveResponse{}, nil
}

func (h *service) Connect(ctx context.Context, req *kolov1.ConnectRequest) (*kolov1.ConnectResponse, error) {
	topic, err := parseTopic(req.GetTopic())
	if err != nil {
		return nil, err
	}
	if len(req.GetPublicKey()) != ed25519.PublicKeySize {
		return nil, invalid("public_key must be %d bytes", ed25519.PublicKeySize)
	}
	addr, err := netip.ParseAddrPort(req.GetAddr())
	if err != nil {
		return nil, invalid("addr: %v", err)
	}
	var from netip.Addr
	if req.GetFrom() != "" {
		if from, err = netip.ParseAddr(req.GetFrom()); err != nil {
			return nil, invalid("from: %v", err)
		}
	}
	if err := h.s.swarm.Connect(ctx, topic, req.GetPublicKey(), addr, from); err != nil {
		return nil, connectError(err)
	}
	return &kolov1.ConnectResponse{}, nil
}

func (h *service) Peers(context.Context, *kolov1.PeersRequest) (*kolov1.PeersResponse, error) {
	h.s.mu.Lock()
	peers := make([]*kolov1.Peer, 0, len(h.s.peers))
	for _, p := range h.s.peers {
		peers = append(peers, peerMessage(p))
	}
	h.s.mu.Unlock()
	slices.SortFunc(peers, func(a, b *kolov1.Peer) int { return bytes.Compare(a.PublicKey, b.PublicKey) })
	return &kolov1.PeersResponse{Peers: peers}, nil
}

func (h *service) Events(ctx context.Context, _ *kolov1.EventsRequest, stream *connect.ServerStream[kolov1.EventsResponse]) error {
	sub := &subscriber{events: make(chan *kolov1.Event, h.s.cfg.EventBuffer), behind: make(chan struct{})}
	h.s.mu.Lock()
	h.s.subs[sub] = struct{}{}
	h.s.mu.Unlock()
	defer func() {
		h.s.mu.Lock()
		delete(h.s.subs, sub)
		h.s.mu.Unlock()
	}()
	// Headers go out now, so the client knows it is subscribed before the first event.
	if err := stream.Send(nil); err != nil {
		return err
	}
	for {
		select {
		case ev := <-sub.events:
			if err := stream.Send(&kolov1.EventsResponse{Event: ev}); err != nil {
				return err
			}
		case <-sub.behind:
			return connect.NewError(connect.CodeResourceExhausted, errors.New("kolorpc: events: client fell behind"))
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *service) OpenStream(ctx context.Context, stream *connect.BidiStream[kolov1.OpenStreamRequest, kolov1.OpenStreamResponse]) error {
	first, err := stream.Receive()
	if err != nil {
		return err
	}
	p := h.s.peer(first.GetPublicKey())
	if p == nil {
		return connect.NewError(connect.CodeNotFound, errors.New("kolorpc: no connected peer with that key"))
	}
	st, err := p.Conn().OpenStream(ctx)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	return pipe(ctx, st, first.GetData(),
		func() ([]byte, error) {
			m, err := stream.Receive()
			return m.GetData(), err
		},
		func(b []byte) error { return stream.Send(&kolov1.OpenStreamResponse{Data: b}) })
}

func (h *service) AcceptStream(ctx context.Context, stream *connect.BidiStream[kolov1.AcceptStreamRequest, kolov1.AcceptStreamResponse]) error {
	if err := stream.Send(nil); err != nil {
		return err
	}
	var in incoming
	select {
	case in = <-h.s.incoming:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := stream.Send(&kolov1.AcceptStreamResponse{PublicKey: in.key}); err != nil {
		in.st.CancelRead(0)
		in.st.CancelWrite(0)
		return err
	}
	return pipe(ctx, in.st, nil,
		func() ([]byte, error) {
			m, err := stream.Receive()
			return m.GetData(), err
		},
		func(b []byte) error { return stream.Send(&kolov1.AcceptStreamResponse{Data: b}) })
}

// pipe copies the client's messages to st and st to the client until both sides have ended. The copy to the
// client runs on the handler's goroutine, so nothing sends after the handler returns.
func pipe(ctx context.Context, st *kolotransport.Stream, first []byte, recv func() ([]byte, error), send func([]byte) error) error {
	abort := func() {
		st.CancelRead(0)
		st.CancelWrite(0)
	}
	stop := context.AfterFunc(ctx, abort)
	defer stop()
	inc := make(chan error, 1)
	go func() {
		err := copyIn(st, first, recv)
		if err != nil {
			abort()
		}
		inc <- err
	}()
	buf := make([]byte, copyBuffer)
	for {
		n, err := st.Read(buf)
		if n > 0 {
			if sendErr := send(buf[:n]); sendErr != nil {
				abort()
				return sendErr
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			abort()
			select {
			case inErr := <-inc:
				if inErr != nil {
					return inErr
				}
			default:
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return connect.NewError(connect.CodeAborted, err)
		}
	}
	return <-inc
}

func copyIn(st *kolotransport.Stream, first []byte, recv func() ([]byte, error)) error {
	if len(first) > 0 {
		if _, err := st.Write(first); err != nil {
			return connect.NewError(connect.CodeAborted, err)
		}
	}
	for {
		data, err := recv()
		if errors.Is(err, io.EOF) {
			st.Close()
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := st.Write(data); err != nil {
			return connect.NewError(connect.CodeAborted, err)
		}
	}
}

func parseTopic(b []byte) (koloswarm.Topic, error) {
	var t koloswarm.Topic
	if len(b) != len(t) {
		return t, invalid("topic must be %d bytes", len(t))
	}
	copy(t[:], b)
	return t, nil
}

func invalid(format string, args ...any) error {
	return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("kolorpc: "+format, args...))
}

func connectError(err error) error {
	code := connect.CodeUnknown
	switch {
	case errors.Is(err, context.Canceled):
		code = connect.CodeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		code = connect.CodeDeadlineExceeded
	case errors.Is(err, koloswarm.ErrInvalidArgument), errors.Is(err, koloswarm.ErrInvalidConfig):
		code = connect.CodeInvalidArgument
	case errors.Is(err, koloswarm.ErrDuplicate):
		code = connect.CodeAlreadyExists
	case errors.Is(err, koloswarm.ErrWait), errors.Is(err, koloswarm.ErrClosed), errors.Is(err, koloswarm.ErrLost):
		code = connect.CodeUnavailable
	case errors.Is(err, koloswarm.ErrRefused):
		code = connect.CodeFailedPrecondition
	}
	return connect.NewError(code, err)
}

func peerMessage(p *koloswarm.Peer) *kolov1.Peer {
	m := &kolov1.Peer{PublicKey: p.PublicKey(), Direct: p.Direct(), Outbound: p.Outbound()}
	if a := p.Addr(); a.IsValid() {
		m.Addr = a.String()
	}
	for _, t := range p.Topics() {
		m.Topics = append(m.Topics, t[:])
	}
	return m
}

func eventMessage(ev koloswarm.Event) *kolov1.Event {
	m := &kolov1.Event{Kind: kolov1.EventKind(ev.Kind), PublicKey: ev.PublicKey}
	if ev.Topic != (koloswarm.Topic{}) {
		m.Topic = ev.Topic[:]
	}
	if ev.Addr.IsValid() {
		m.Addr = ev.Addr.String()
	}
	if ev.Peer != nil {
		m.Peer = peerMessage(ev.Peer)
	}
	if ev.Err != nil {
		m.Error = ev.Err.Error()
	}
	return m
}
