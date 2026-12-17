package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Event struct {
	After  Item
	Op     string
	Source struct {
		Schema string
		Table  string
	}
}

func parse(r *kgo.Record, schema string) (Event, error) {
	var ev Event
	var key struct{ ID int64 }
	if err := json.Unmarshal(r.Key, &key); err != nil {
		return ev, err
	}
	if err := json.Unmarshal(r.Value, &ev); err != nil {
		return ev, err
	}
	if ev.Source.Schema != schema || ev.Source.Table != "items" || key.ID != ev.After.ID || ev.After.ID < 1 || ev.After.Version < 1 || ev.After.Price < 0 || ev.After.Stock < 0 {
		return ev, fmt.Errorf("bad event at %d/%d", r.Partition, r.Offset)
	}
	if ev.Op != "r" && ev.Op != "u" && ev.Op != "c" {
		return ev, fmt.Errorf("unsupported operation %q", ev.Op)
	}
	return ev, nil
}

type indexed struct {
	Status int
	Error  struct{ Type, Reason string }
}

func result(x indexed) (bool, error) {
	switch x.Status {
	case 200, 201:
		return true, nil
	case 409:
		if x.Error.Type == "version_conflict_engine_exception" {
			return false, nil
		}
	}
	return false, fmt.Errorf("bulk status %d %s %s", x.Status, x.Error.Type, x.Error.Reason)
}

func bulk(ctx context.Context, c Config, events []Event) ([]bool, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	wait := false
	for _, ev := range events {
		x := ev.After
		fmt.Fprintf(&b, "{\"index\":{\"_id\":\"%d\",\"version_type\":\"external\",\"version\":%d}}\n", x.ID, x.Version)
		if err := enc.Encode(x); err != nil {
			return nil, err
		}
		if ev.Op != "r" {
			wait = true
		}
	}
	var res struct{ Items []struct{ Index indexed } }
	url := elastic + "/" + c.index() + "/_bulk?filter_path=items.*.status,items.*.error"
	if wait {
		url += "&refresh=wait_for"
	}
	if err := api(ctx, "POST", url, b.Bytes(), &res); err != nil {
		return nil, err
	}
	if len(res.Items) != len(events) {
		return nil, fmt.Errorf("bulk length %d != %d", len(res.Items), len(events))
	}
	accepted := make([]bool, len(events))
	for i, item := range res.Items {
		ok, err := result(item.Index)
		if err != nil {
			return nil, err
		}
		accepted[i] = ok
	}
	return accepted, nil
}

func isProbe(r *kgo.Record) bool {
	for _, h := range r.Headers {
		if h.Key == "lab-stale-probe" && string(h.Value) == "yes" {
			return true
		}
	}
	return false
}

// The sink's idempotence relies exclusively on Elasticsearch external versions.
// PostgreSQL receipts below instrument the experiment and never decide which items to write.
func instrument(ctx context.Context, db *pgxpool.Pool, rs []*kgo.Record, events []Event, accepted []bool, crashAfter int) (bool, error) {
	ack, err := clock(ctx, db)
	if err != nil {
		return false, err
	}
	var snaps, conflicts, stale int
	var samples, receipts [][]any
	for i, ev := range events {
		r := rs[i]
		x := ev.After
		if isProbe(r) {
			if accepted[i] {
				return false, fmt.Errorf("stale item %d was accepted", x.ID)
			}
			stale++
			continue
		}
		if !accepted[i] {
			conflicts++
			continue
		}
		switch ev.Op {
		case "r":
			if x.Version != 1 {
				return false, fmt.Errorf("source snapshot restarted during the measured workload at item %d; cannot certify update timings", x.ID)
			}
			snaps++
			if x.ID <= 2000 {
				samples = append(samples, []any{x.ID, r.Key, r.Value})
			}
		case "u":
			if x.Seq > 0 {
				receipts = append(receipts, []any{x.Seq, x.ID, x.Version, r.Partition, r.Offset, ack})
			}
		}
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if len(samples) > 0 {
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"samples"}, []string{"id", "k", "v"}, pgx.CopyFromRows(samples))
		if err != nil {
			return false, err
		}
	}
	if len(receipts) > 0 {
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"receipts"}, []string{"seq", "id", "version", "partition", "koffset", "ack_us"}, pgx.CopyFromRows(receipts))
		if err != nil {
			return false, err
		}
	}
	var snapshotCount, applied int
	err = tx.QueryRow(ctx, `UPDATE progress SET snapshots=snapshots+$1,writes=writes+$2,conflicts=conflicts+$3,stale=stale+$4,updated_us=$5 RETURNING snapshots,writes`, snaps, len(receipts), conflicts, stale, ack).Scan(&snapshotCount, &applied)
	if err != nil {
		return false, err
	}
	crash := crashAfter > 0 && applied >= crashAfter
	if len(receipts)+conflicts+stale > 0 {
		_, err = tx.Exec(ctx, "INSERT INTO batches(pid,ack_us,writes,conflicts,stale,crash) VALUES($1,$2,$3,$4,$5,$6)", os.Getpid(), ack, len(receipts), conflicts, stale, crash)
		if err != nil {
			return false, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	if snaps > 0 && snapshotCount/100000 != (snapshotCount-snaps)/100000 {
		log.Printf("snapshot %d", snapshotCount)
	}
	if crash {
		log.Printf("fault after indexing %d changes before committing offsets; last batch %d", applied, len(receipts))
		os.Exit(lab.InjectedExit)
	}
	return false, nil
}

func index(ctx context.Context, c Config, crashAfter int, measure bool) error {
	var db *pgxpool.Pool
	var err error
	if measure {
		db, err = lab.DB(ctx, c.schema(), false, 2)
		if err != nil {
			return err
		}
		defer db.Close()
	}
	consumer, err := lab.Consumer(c.topic(), c.schema()+"-to-es", 64*1024)
	if err != nil {
		return err
	}
	log.Printf("index process pid=%d topic=%s", os.Getpid(), c.topic())
	return lab.Consume(ctx, consumer, 3000, func(rs []*kgo.Record) (bool, error) {
		events := make([]Event, len(rs))
		for i, r := range rs {
			ev, err := parse(r, c.schema())
			if err != nil {
				return false, err
			}
			events[i] = ev
		}
		accepted, err := bulk(ctx, c, events)
		if err != nil {
			return false, err
		}
		if measure {
			return instrument(ctx, db, rs, events, accepted, crashAfter)
		}
		return false, nil
	})
}
