package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
)

func run(ctx context.Context) error {
	if len(os.Args) < 2 {
		return fmt.Errorf("choose benchmark, demo, serve, index, audit, or logcheck")
	}
	f := flag.NewFlagSet("catalog", flag.ExitOnError)
	c := Config{}
	f.StringVar(&c.Name, "run", "", "run identifier")
	f.IntVar(&c.Size, "listings", 1000000, "initial rows")
	f.IntVar(&c.Changes, "updates", 1020000, "changes, multiples of 10")
	f.IntVar(&c.Rate, "rate", 500, "target row updates per second")
	f.StringVar(&c.Output, "out", "", "fresh results folder")
	f.DurationVar(&c.Pause, "outage", 4*time.Second, "intentional delay before relaunch")
	instrument := f.Bool("instrument", false, "collect benchmark receipts")
	crash := f.Int("crash-after", 0, "fault after N successful writes (instrumented benchmark only)")
	addr := f.String("addr", "127.0.0.1:58103", "search API address")
	f.Parse(os.Args[2:])
	cmd := os.Args[1]
	if c.Name == "" && (cmd == "benchmark" || cmd == "demo") {
		c.Name = lab.ID()
	}
	if cmd == "logcheck" {
		return logCheck(ctx, c.Output)
	}
	if cmd == "audit" {
		dir := c.Output
		var t Times
		for file, target := range map[string]any{"plan.json": &c, "timing.json": &t} {
			b, e := os.ReadFile(filepath.Join(dir, file))
			if e != nil {
				return e
			}
			if e = json.Unmarshal(b, target); e != nil {
				return e
			}
		}
		c.Output = dir
		if e := valid(c); e != nil {
			return e
		}
		db, e := lab.DB(ctx, c.schema(), false, 3)
		if e != nil {
			return e
		}
		defer db.Close()
		return analyze(ctx, db, c, t)
	}
	if err := lab.Validate(c.Name); err != nil {
		return err
	}
	if c.Output == "" {
		c.Output = filepath.Join("runs", "catalog-"+c.Name)
	}
	switch cmd {
	case "benchmark":
		return benchmark(ctx, c)
	case "index":
		return index(ctx, c, *crash, *instrument)
	case "demo", "serve":
		return serve(ctx, c, *addr, cmd == "demo")
	}
	return fmt.Errorf("unrecognized command %s", cmd)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && (!errors.Is(err, context.Canceled) || (len(os.Args) > 1 && os.Args[1] == "benchmark")) {
		log.Fatal(err)
	}
}
