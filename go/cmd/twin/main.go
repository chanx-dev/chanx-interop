// twin serves the Go twin (package twin) for the differential and cross-server tests:
//
//	go run ./cmd/twin -addr :8091 [-redis redis://localhost:6393,redis://localhost:6394]
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"

	"github.com/chanx-dev/chanx-interop/go/twin"
	"go.chanx.dev/layers/redis/v201"
	"go.chanx.dev/layers/v201"
	"go.chanx.dev/layers/v201/inmemory"
	chanxhttp "go.chanx.dev/v201/nethttp"
)

func main() {
	addr := flag.String("addr", ":8091", "listen address")
	hosts := flag.String("redis", "", "comma-separated Redis URLs (shared with twin/app.py); empty: in memory")
	prefix := flag.String("prefix", "chanxtwin", "Redis key prefix")
	flag.Parse()

	var layer layers.Layer = inmemory.New()
	if *hosts != "" {
		l, err := redis.NewPubSub(redis.PubSubOptions{Hosts: strings.Split(*hosts, ","), Prefix: *prefix})
		if err != nil {
			log.Fatal(err)
		}
		layer = l
	}
	engine, handler := twin.New(layers.Set{"default": layer})
	srv := &http.Server{Addr: *addr, Handler: handler}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = chanxhttp.Shutdown(context.Background(), srv, engine)
	}()
	log.Printf("twin listening on %s", *addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
