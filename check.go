package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"path/filepath"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/jackc/pgx/v5/pgxpool"
)

type hit struct {
	Source  Item   `json:"_source"`
	Version int64  `json:"_version"`
	ID      string `json:"_id"`
}
type searchResult struct {
	TimedOut bool                 `json:"timed_out"`
	Shards   struct{ Failed int } `json:"_shards"`
	Hits     struct{ Hits []hit }
}

func search(ctx context.Context, c Config, body any) ([]hit, error) {
	var result searchResult
	err := api(ctx, "POST", elastic+"/"+c.index()+"/_search?allow_partial_search_results=false", body, &result)
	if err != nil {
		return nil, err
	}
	if result.TimedOut || result.Shards.Failed != 0 {
		return nil, fmt.Errorf("incomplete search result")
	}
	return result.Hits.Hits, nil
}

func matches(ctx context.Context, db *pgxpool.Pool, c Config) (int, error) {
	n, err := count(ctx, c)
	if err != nil {
		return 0, err
	}
	if n != c.Size {
		return 0, fmt.Errorf("ES count %d", n)
	}
	src, err := db.Query(ctx, `SELECT id,title,price_cents,inventory,item_version,change_no FROM items ORDER BY id`)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	matched := 0
	err = lab.CSV(filepath.Join(c.Output, "comparison.csv.gz"), func(w *csv.Writer) error {
		w.Write([]string{"id", "pg_price", "pg_inventory", "pg_version", "pg_change", "es_price", "es_inventory", "es_version", "es_change", "external_version"})
		body := map[string]any{"size": 5000, "sort": []string{"id"}, "track_total_hits": false, "version": true}
		for matched < n {
			page, e := search(ctx, c, body)
			if e != nil {
				return e
			}
			if len(page) == 0 {
				return fmt.Errorf("missing page after %d", matched)
			}
			for _, h := range page {
				if !src.Next() {
					return fmt.Errorf("missing source row at %d: %v", matched, src.Err())
				}
				var x Item
				if e = src.Scan(&x.ID, &x.Title, &x.Price, &x.Stock, &x.Version, &x.Seq); e != nil {
					return e
				}
				y := h.Source
				if x.ID != int64(matched+1) || x != y || h.Version != x.Version || h.ID != lab.N(x.ID) {
					return fmt.Errorf("different listing: postgres=%+v ES=%+v", x, h)
				}
				if e = w.Write([]string{lab.N(x.ID), lab.N(x.Price), lab.N(x.Stock), lab.N(x.Version), lab.N(x.Seq), lab.N(y.Price), lab.N(y.Stock), lab.N(y.Version), lab.N(y.Seq), lab.N(h.Version)}); e != nil {
					return e
				}
				matched++
			}
			body["search_after"] = []int{matched}
		}
		if src.Next() || matched != n {
			return fmt.Errorf("extra rows")
		}
		return src.Err()
	})
	return matched, err
}

func analyze(ctx context.Context, db *pgxpool.Pool, c Config, t Times) error {
	var conflicts, stale, snaps, applied int
	if err := db.QueryRow(ctx, "SELECT snapshots,writes,conflicts,stale FROM progress").Scan(&snaps, &applied, &conflicts, &stale); err != nil {
		return err
	}
	if conflicts < 1 || stale != 1000 || snaps != c.Size || applied != c.Changes || t.OldPID == t.NewPID {
		return fmt.Errorf("failed restart or stale probe: %d conflicts %d stale", conflicts, stale)
	}
	var atCrash int
	if err := db.QueryRow(ctx, "SELECT writes FROM batches WHERE crash AND pid=$1", t.OldPID).Scan(&atCrash); err != nil {
		return err
	}
	if conflicts != atCrash {
		return fmt.Errorf("crash batch size %d, conflicts %d", atCrash, conflicts)
	}
	// Preserve each visible bulk and rejected redelivery to independently verify the crash.
	if err := lab.CSV(filepath.Join(c.Output, "batches.csv.gz"), func(w *csv.Writer) error {
		w.Write([]string{"id", "pid", "ack_us", "writes", "redeliveries", "stale", "crash"})
		batches, err := db.Query(ctx, "SELECT id,pid,ack_us,writes,conflicts,stale,crash FROM batches ORDER BY id")
		if err != nil {
			return err
		}
		defer batches.Close()
		for batches.Next() {
			var id, pid, applied, dup, stale int
			var us int64
			var fault bool
			if err = batches.Scan(&id, &pid, &us, &applied, &dup, &stale, &fault); err != nil {
				return err
			}
			if err = w.Write([]string{lab.S(id), lab.S(pid), lab.N(us), lab.S(applied), lab.S(dup), lab.S(stale), fmt.Sprint(fault)}); err != nil {
				return err
			}
		}
		return batches.Err()
	}); err != nil {
		return err
	}
	var lag, pre, down []int64
	var caught, lastAck int64
	err := lab.CSV(filepath.Join(c.Output, "events.csv.gz"), func(w *csv.Writer) error {
		w.Write([]string{"seq", "id", "item_version", "partition", "offset", "commit_us", "ack_us"})
		rows, e := db.Query(ctx, `SELECT r.seq,r.id,r.version,r.partition,r.koffset,c.commit_us,r.ack_us FROM receipts r JOIN commits c ON (r.seq-1)/10*10+1=c.lo ORDER BY r.seq`)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var seq, id, ver, p, offset, source, ack int64
			if e = rows.Scan(&seq, &id, &ver, &p, &offset, &source, &ack); e != nil {
				return e
			}
			if int(seq) != len(lag)+1 || int(id) != key(int(seq), c.Size) || ver != 2+(seq-1)/int64(c.Size) || ack < source {
				return fmt.Errorf("unexpected receipt at %d", seq)
			}
			d := ack - source
			lag = append(lag, d)
			if ack < t.Crash {
				pre = append(pre, d)
			}
			if source >= t.Crash && source <= t.Restart {
				down = append(down, d)
			}
			if source <= t.Restart && ack > caught {
				caught = ack
			}
			if ack > lastAck {
				lastAck = ack
			}
			if e = w.Write([]string{lab.N(seq), lab.N(id), lab.N(ver), lab.N(p), lab.N(offset), lab.N(source), lab.N(ack)}); e != nil {
				return e
			}
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	if len(lag) != c.Changes || len(down) == 0 || caught < t.Restart {
		return fmt.Errorf("missing receipts or no live restart: %d changes, %d during stop", len(lag), len(down))
	}
	n, err := matches(ctx, db, c)
	if err != nil {
		return err
	}
	summary := map[string]any{
		"run": c.Name, "snapshot_listings": snaps, "updated_listings": c.Size, "changes": len(lag), "target_updates_per_second": c.Rate, "submitted_per_second": float64(c.Changes) * 1e6 / float64(t.Last-t.Start),
		"load_seconds": float64(t.Last-t.Start) / 1e6, "through_last_ack_per_second": float64(c.Changes) * 1e6 / float64(lastAck-t.Start),
		"lag": lab.Distribution(lag), "pre_exit_lag": lab.Distribution(pre), "while_stopped_lag": lab.Distribution(down),
		"consumer_restarts": 1, "exit_to_relaunch_ms": float64(t.Restart-t.Crash) / 1000, "relaunch_to_preexisting_backlog_drained_ms": float64(caught-t.Restart) / 1000,
		"total_recovery_ms": float64(caught-t.Crash) / 1000, "crash_batch_uncommitted": atCrash, "redeliveries_rejected": conflicts, "stale_replays_rejected": stale,
		"all_fields_matched": n, "price_mismatches": 0, "inventory_mismatches": 0, "version_mismatches": 0, "refresh_interval_ms": 200}
	if err = lab.JSON(filepath.Join(c.Output, "metrics.json"), summary); err != nil {
		return err
	}
	return lab.Print(summary)
}
