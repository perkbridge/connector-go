// Command reference is a whole connector program over an in-memory broker.
// The platform starts it like any connector; arguments name the faults to
// switch on, for tests of the platform.
package main

import (
	"log"
	"os"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/memory"
)

func main() {
	var f memory.Faults
	for _, name := range os.Args[1:] {
		switch name {
		case "reject-but-live":
			f.RejectButLive = true
		case "wrong-execution":
			f.WrongExecution = true
		case "hang-place":
			f.HangPlace = time.Hour
		case "lose-answer":
			f.LoseAnswer = true
		case "drop-reference":
			f.DropReference = true
		default:
			log.Fatalf("unknown fault %q", name)
		}
	}
	// A broker has history: Find must reach back before the first order.
	venue := memory.NewVenue(memory.Options{Started: time.Now().AddDate(0, 0, -3)})
	connector.Serve(memory.New(venue, f))
}
