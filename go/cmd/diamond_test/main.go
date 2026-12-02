// Standard RESR test scenario: right-click a diamond block -> latency message + 1 emerald.
//
//	go run ./cmd/diamond_test
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/skarch218/resr/go/pkg/resr"
)

func main() {
	app := resr.New(resr.Options{
		ServerID: os.Getenv("RESR_SERVER_ID"), // default "lobby"
		RedisURI: os.Getenv("RESR_REDIS_URI"), // default redis://127.0.0.1:6379
	})

	app.OnInteract("DIAMOND_BLOCK", "RIGHT_CLICK_BLOCK", func(ctx context.Context, event *resr.Event) error {
		latencyMs := event.LatencyMs() // now (epoch ms) - event.ts
		if err := event.Player.SendMessage(ctx, fmt.Sprintf(
			"<aqua>[Go]</aqua> 클릭 감지! 왕복 전 지연: <yellow>%.2fms", latencyMs,
		)); err != nil {
			return err
		}
		return event.Player.GiveItem(ctx, "EMERALD", 1)
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
