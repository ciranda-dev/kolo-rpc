package main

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

	kolodht "github.com/ciranda-dev/kolo-dht"
	koloid "github.com/ciranda-dev/kolo-id"
	koloipc "github.com/ciranda-dev/kolo-ipc"
	koloswarm "github.com/ciranda-dev/kolo-swarm"

	kolorpc "github.com/ciranda-dev/kolo-rpc"
	kolov1 "github.com/ciranda-dev/kolo-rpc/gen/kolo/v1"
)

func TestRun(t *testing.T) {
	id, err := koloid.Generate()
	if err != nil {
		t.Fatal(err)
	}
	entry, err := kolodht.New(context.Background(), "127.0.0.1:0", id, &kolodht.Config{Server: true})
	if err != nil {
		t.Fatal(err)
	}
	defer entry.Close()
	dir, err := os.MkdirTemp("", "krpc")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	addrc := make(chan net.Addr, 1)
	done := make(chan error, 1)
	args := []string{
		"-socket", filepath.Join(dir, "kolo.sock"),
		"-identity", filepath.Join(dir, "state", "node.key"),
		"-listen", "127.0.0.1:0",
		"-bootstrap", entry.Addr().String(),
	}
	go func() { done <- run(ctx, args, io.Discard, func(a net.Addr) { addrc <- a }) }()
	var addr net.Addr
	select {
	case addr = <-addrc:
	case err := <-done:
		t.Fatalf("run: %v", err)
	}

	c := kolorpc.NewClient(addr.String())
	defer c.Close()
	got, err := c.Identity(ctx, &kolov1.IdentityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	saved, err := koloid.Load(filepath.Join(dir, "state", "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.GetPublicKey(), saved.PublicKey()) {
		t.Fatal("Identity is not the saved key")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run after cancel: %v", err)
	}
	if _, err := os.Lstat(addr.String()); !os.IsNotExist(err) {
		t.Fatalf("socket left behind: %v", err)
	}
}

// TestRunHoldsSocketWhileBootstrapping checks that the socket's name is taken before the node bootstraps, so no other
// user can take it in between, and that stopping the node then is a clean exit.
func TestRunHoldsSocketWhileBootstrapping(t *testing.T) {
	booting := make(chan struct{})
	defer func(f func(context.Context, *koloswarm.Swarm) error) { joinNetwork = f }(joinNetwork)
	joinNetwork = func(ctx context.Context, _ *koloswarm.Swarm) error {
		close(booting)
		<-ctx.Done()
		return ctx.Err()
	}
	dir, err := os.MkdirTemp("", "krpc")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "kolo.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	args := []string{"-socket", path, "-identity", filepath.Join(dir, "state", "node.key"), "-listen", "127.0.0.1:0"}
	go func() { done <- run(ctx, args, io.Discard, nil) }()
	select {
	case <-booting:
	case err := <-done:
		t.Fatalf("run ended before it bootstrapped: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the node never started its bootstrap")
	}
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("no socket while the node bootstraps: %v", err)
	}
	if l, err := koloipc.Listen(path); !errors.Is(err, koloipc.ErrInUse) {
		if err == nil {
			l.Close()
		}
		t.Fatalf("Listen while the node bootstraps: %v, want ErrInUse", err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run stopped during its bootstrap: %v, want nil", err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("socket left behind: %v", err)
	}
}
