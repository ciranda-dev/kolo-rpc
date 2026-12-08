// Command kolo-rpc runs a Kolo node that other programs drive through the kolo-rpc calls on a local socket.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	koloid "github.com/ciranda-dev/kolo-id"
	koloipc "github.com/ciranda-dev/kolo-ipc"
	koloswarm "github.com/ciranda-dev/kolo-swarm"

	kolorpc "github.com/ciranda-dev/kolo-rpc"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, nil); err != nil {
		fmt.Fprintln(os.Stderr, "kolo-rpc:", err)
		os.Exit(1)
	}
}

// run serves the node until ctx ends; ready, if set, gets the socket's address.
func run(ctx context.Context, args []string, out io.Writer, ready func(net.Addr)) error {
	fl := flag.NewFlagSet("kolo-rpc", flag.ContinueOnError)
	fl.SetOutput(out)
	socket := fl.String("socket", "", "`path` of the Unix domain socket clients connect to; on Windows a named pipe with your domain and user name in it, such as \\\\.\\pipe\\kolo-<domain>+<user> (required)")
	keyPath := fl.String("identity", "", "key `file`, created when missing (required)")
	listen := fl.String("listen", "0.0.0.0:0", "UDP `address` of the node")
	bootstrap := fl.String("bootstrap", "", "comma-separated entry `nodes` (host:port); empty joins the public network")
	noBootstrap := fl.Bool("no-bootstrap", false, "join no network: peers are reached only with Connect")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *socket == "" || *keyPath == "" || (*noBootstrap && *bootstrap != "") {
		fl.Usage()
		return errors.New("-socket and -identity are required, and -no-bootstrap excludes -bootstrap")
	}
	nodes, err := koloswarm.ParseNodes(*bootstrap)
	if err != nil {
		return err
	}
	id, err := loadIdentity(*keyPath)
	if err != nil {
		return err
	}
	// The socket is held from the start, so no other user can take its name while the node bootstraps.
	l, err := koloipc.Listen(*socket)
	if err != nil {
		return err
	}
	defer l.Close()
	sw, err := koloswarm.New(ctx, *listen, id, &koloswarm.Config{BootstrapNodes: nodes})
	if err != nil {
		return err
	}
	defer sw.Close()
	if !*noBootstrap {
		bctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = joinNetwork(bctx, sw)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("bootstrap: %w", err)
		}
	}
	srv, err := kolorpc.NewServer(sw, nil)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "kolo-rpc: key %s, node %s, socket %s\n", id.PublicKeyString(), sw.Addr(), l.Addr())
	if ready != nil {
		ready(l.Addr())
	}
	return srv.Serve(ctx, l)
}

// joinNetwork is a variable so that a test can hold the node in its bootstrap.
var joinNetwork = func(ctx context.Context, sw *koloswarm.Swarm) error { return sw.Bootstrap(ctx, nil) }

func loadIdentity(path string) (*koloid.Identity, error) {
	id, err := koloid.Load(path)
	if !errors.Is(err, fs.ErrNotExist) {
		return id, err
	}
	if id, err = koloid.Generate(); err != nil {
		return nil, err
	}
	return id, id.SaveNew(path)
}
