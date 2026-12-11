// Package testredis starts a disposable TCP Redis fixture for integration tests.
package testredis

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func Open(t *testing.T) (a, b *redis.Client) {
	t.Helper()
	a, b, _ = Stoppable(t)
	return a, b
}

// Stoppable provides two clients and a force-stop function for failover tests.
func Stoppable(t *testing.T) (a, b *redis.Client, stop func()) {
	t.Helper()
	binary := os.Getenv("GOWEBSOCKET_TEST_REDIS_SERVER")
	if binary == "" {
		t.Skip("set GOWEBSOCKET_TEST_REDIS_SERVER to a real Redis server")
	}
	// Persistence is disabled and each disposable instance binds to loopback.
	dir := t.TempDir()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	//nolint:gosec // An explicit developer-supplied binary is the fixture contract.
	cmd := exec.CommandContext(t.Context(), binary, "--save", "", "--appendonly", "no",
		"--bind", "127.0.0.1", "--port", port, "--dir", dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	newClient := func() *redis.Client {
		c := redis.NewClient(&redis.Options{Network: "tcp", Addr: addr, DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	clients := []*redis.Client{newClient(), newClient()}
	deadline := time.Now().Add(4 * time.Second)
	for err := clients[0].Ping(t.Context()).Err(); err != nil; err = clients[0].Ping(t.Context()).Err() {
		if time.Now().After(deadline) {
			t.Fatal(fmt.Errorf("redis fixture: %w", err))
		}
		time.Sleep(10 * time.Millisecond)
	}
	return clients[0], clients[1], func() { _ = cmd.Process.Kill() }
}
