// Command gowebsocket runs the standalone Pusher-compatible gateway.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/assurrussa/gowebsocket/gateway"
)

func main() {
	path := flag.String("config", "", "path to private JSON server configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := gateway.Run(ctx, *path, nil)
	stop()
	if err != nil {
		slog.Error("gowebsocket stopped", "error", err)
		os.Exit(1)
	}
}
