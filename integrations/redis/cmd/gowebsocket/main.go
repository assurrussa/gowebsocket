// Command gowebsocket runs one peer of the Redis-backed Pusher gateway.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/assurrussa/gowebsocket/gateway"

	rediscluster "github.com/assurrussa/gowebsocket/integrations/redis"
)

func main() {
	path := flag.String("config", "", "path to private JSON gateway configuration")
	namespace := flag.String("redis-namespace", "gowebsocket", "independent gateway cluster namespace")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	opts := rediscluster.Options{URL: os.Getenv("GOWEBSOCKET_REDIS_URL"), Namespace: *namespace}
	err := gateway.Run(ctx, *path, rediscluster.Build(opts))
	stop()
	if err != nil {
		slog.Error("gowebsocket cluster node stopped", "error", err)
		os.Exit(1)
	}
}
