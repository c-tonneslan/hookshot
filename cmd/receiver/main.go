// Command receiver runs the flaky test receiver from internal/receiver as a
// standalone server (used by docker-compose and the load test). GET /stats
// returns its counters.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/c-tonneslan/hookshot/internal/receiver"
)

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	fail := flag.Float64("fail-rate", 0.3, "fraction of requests answered with HTTP 500")
	stall := flag.Float64("stall-rate", 0.05, "fraction of requests that stall before answering")
	stallFor := flag.Duration("stall", 15*time.Second, "stall duration")
	secret := flag.String("secret", "", "if set, verify Hookshot-Signature with this secret")
	flag.Parse()

	rc := receiver.New(receiver.Config{
		FailRate: *fail, StallRate: *stall, StallDuration: *stallFor, Secret: *secret,
	})
	log.Printf("receiver listening on %s (fail=%.2f stall=%.2f for %s)", *addr, *fail, *stall, *stallFor)
	srv := &http.Server{Addr: *addr, Handler: rc, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
