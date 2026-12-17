package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

const stride = 104729
const batch = 10

func key(seq, n int) int { return ((seq-1)*stride+7919)%n + 1 }
func valid(c Config) error {
	if err := lab.Validate(c.schema()); err != nil {
		return err
	}
	if c.Size < 1000 || c.Size%stride == 0 || c.Changes < c.Size || c.Changes%batch != 0 || c.Rate < 1 || c.Pause < 0 {
		return fmt.Errorf("need >=1000 listings coprime to %d, at least as many updates in multiples of 10, and a positive rate", stride)
	}
	return nil
}

const update = `
WITH patch AS (
 SELECT x AS seq,1+((x-1)*104729+7919)%$2::bigint AS id
 FROM generate_series($1::bigint,$1::bigint+9) x)
UPDATE items i SET price_cents=i.price_cents+17+(p.seq*19)%181,
 inventory=(i.inventory+1+p.seq%47)%101,change_no=p.seq
FROM patch p WHERE i.id=p.id`
const commitLog = `INSERT INTO commits
 SELECT $1::bigint,$1::bigint+9,(extract(epoch FROM pg_xact_commit_timestamp(xmin))*1000000)::bigint
 FROM items WHERE id=$2 AND change_no=$1 RETURNING commit_us`

type Times struct {
	Start      int64 `json:"start_us"`
	Last       int64 `json:"last_commit_us"`
	Crash      int64 `json:"exit_observed_us"`
	Restart    int64 `json:"relaunch_us"`
	OldPID     int   `json:"old_pid"`
	NewPID     int   `json:"new_pid"`
	ProbeCount int   `json:"stale_sent"`
}

func produce(ctx context.Context, db *pgxpool.Pool, c Config, t *Times, consumerErr <-chan error) error {
	var err error
	t.Start, err = clock(ctx, db)
	if err != nil {
		return err
	}
	origin := time.Now()
	for lo := 1; lo <= c.Changes; lo += batch {
		select {
		case err = <-consumerErr:
			return fmt.Errorf("indexer ended: %w", err)
		default:
		}
		hi := lo + batch - 1
		if err = lab.Until(ctx, origin.Add(time.Duration(hi)*time.Second/time.Duration(c.Rate))); err != nil {
			return err
		}
		now := time.Now()
		if diff := now.UnixNano() - origin.UnixNano() - int64(now.Sub(origin)); diff > int64(2*time.Second) || diff < -int64(2*time.Second) {
			return fmt.Errorf("clock discontinuity at %d; refusing to mix sleep into the paced workload", lo)
		}
		tag, e := db.Exec(ctx, update, lo, c.Size)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != batch {
			return fmt.Errorf("written %d rows, expected %d", tag.RowsAffected(), batch)
		}
		// Read PostgreSQL's commit timestamp after the update has committed. Only
		// the producer changes source rows and no subsequent change is in flight.
		if err = db.QueryRow(ctx, commitLog, lo, key(lo, c.Size)).Scan(&t.Last); err != nil {
			return err
		}
		// Detect an independent Docker VM clock step after a host sleep.
		// Affected trials do not produce benchmark metrics.
		if drift := time.Duration(t.Last-t.Start)*time.Microsecond - time.Since(origin); drift > 2*time.Second || drift < -2*time.Second {
			return fmt.Errorf("server clock changed by %s at update %d, rerun after clocks settle", drift, hi)
		}
		if hi%10000 == 0 || hi == c.Changes {
			log.Printf("source %d/%d, %.2f updates/s", hi, c.Changes, float64(hi)*1e6/float64(t.Last-t.Start))
		}
	}
	return nil
}

func staleProbes(ctx context.Context, db *pgxpool.Pool, c Config) (int, error) {
	rs, err := db.Query(ctx, `SELECT k,v FROM samples s JOIN items i USING(id) WHERE i.item_version>1 ORDER BY id LIMIT 1000`)
	if err != nil {
		return 0, err
	}
	defer rs.Close()
	var records []*kgo.Record
	for rs.Next() {
		var k, v []byte
		if err = rs.Scan(&k, &v); err != nil {
			return 0, err
		}
		records = append(records, &kgo.Record{Key: k, Value: v, Headers: []kgo.RecordHeader{{Key: "lab-stale-probe", Value: []byte("yes")}}})
	}
	if rs.Err() != nil {
		return 0, rs.Err()
	}
	if len(records) != 1000 {
		return 0, fmt.Errorf("insufficient changed snapshots: %d", len(records))
	}
	producer, err := lab.Producer(c.topic())
	if err != nil {
		return 0, err
	}
	defer producer.Close()
	return len(records), producer.ProduceSync(ctx, records...).FirstErr()
}

// supervisor runs a separate consumer executable. The injected exit bypasses
// deferred cleanup immediately after a recorded write and before an offset commit.
type supervision struct {
	crash, restart int64
	oldPID, newPID int
}

func supervisor(ctx context.Context, db *pgxpool.Pool, c Config, events chan<- supervision) error {
	var control supervision
	for i := 0; i < 2; i++ {
		stop := 0
		if i == 0 {
			stop = c.Changes / 2
		}
		cmd, err := lab.Command(ctx, os.Stderr, "index", "-run", c.Name, "-instrument", "-crash-after", lab.S(stop))
		if err != nil {
			return err
		}
		if i == 0 {
			control.oldPID = cmd.Process.Pid
		} else {
			control.newPID = cmd.Process.Pid
			events <- control
		}
		err = cmd.Wait()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var exit *exec.ExitError
		if i != 0 || !errors.As(err, &exit) || exit.ExitCode() != lab.InjectedExit {
			return fmt.Errorf("unexpected indexer termination: %v", err)
		}
		control.crash, err = clock(ctx, db)
		if err != nil {
			return err
		}
		if err = lab.Until(ctx, time.Now().Add(c.Pause)); err != nil {
			return err
		}
		control.restart, err = clock(ctx, db)
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("no indexer")
}

func await(ctx context.Context, db *pgxpool.Pool, name string, n int, errCh <-chan error) error {
	var count int
	last := time.Now()
	for {
		select {
		case e := <-errCh:
			return fmt.Errorf("indexer stopped: %w", e)
		default:
		}
		var actual int
		if err := db.QueryRow(ctx, "SELECT "+name+" FROM progress").Scan(&actual); err != nil {
			return err
		}
		if actual == n {
			return nil
		}
		if actual > n || time.Since(last) > 90*time.Second {
			return fmt.Errorf("%s reached %d, expected %d", name, actual, n)
		}
		if actual > count {
			count = actual
			last = time.Now()
		}
		if err := lab.Until(ctx, time.Now().Add(100*time.Millisecond)); err != nil {
			return err
		}
	}
}

func benchmark(ctx context.Context, c Config) (err error) {
	if err = valid(c); err != nil {
		return err
	}
	if err = lab.NewOutput(c.Output); err != nil {
		return err
	}
	if err = lab.JSON(filepath.Join(c.Output, "plan.json"), c); err != nil {
		return err
	}
	db, err := lab.DB(ctx, c.schema(), true, 6)
	if err != nil {
		return err
	}
	defer db.Close()
	log.Printf("run %s, registering %s, seeding %d", c.Name, c.schema(), c.Size)
	if err = setup(ctx, db, c); err != nil {
		return err
	}
	defer func() {
		if e := disconnect(db, c); e != nil {
			log.Print(e)
			if err == nil {
				err = e
			}
		}
	}()
	if err = lab.Retry(ctx, 35*time.Second, time.Second, func() error { return running(ctx, c) }); err != nil {
		return err
	}
	sub, cancel := context.WithCancel(ctx)
	events := make(chan supervision, 1)
	consumerErr := make(chan error, 1)
	done := make(chan struct{})
	go func() { defer close(done); consumerErr <- supervisor(sub, db, c, events) }()
	defer func() { cancel(); <-done }()
	if err = await(ctx, db, "snapshots", c.Size, consumerErr); err != nil {
		return err
	}
	if err = refresh(ctx, c); err != nil {
		return err
	}
	n, err := count(ctx, c)
	if err != nil {
		return err
	}
	if n != c.Size {
		return fmt.Errorf("initial index has %d, want %d", n, c.Size)
	}
	log.Printf("snapshot searchable, starting %d changes", c.Changes)
	var t Times
	if err = produce(ctx, db, c, &t, consumerErr); err != nil {
		return err
	}
	if err = await(ctx, db, "writes", c.Changes, consumerErr); err != nil {
		return err
	}
	select {
	case s := <-events:
		t.Crash = s.crash
		t.Restart = s.restart
		t.OldPID = s.oldPID
		t.NewPID = s.newPID
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(3 * time.Second):
		return fmt.Errorf("missing consumer restart")
	}
	if t.ProbeCount, err = staleProbes(ctx, db, c); err != nil {
		return err
	}
	if err = await(ctx, db, "stale", t.ProbeCount, consumerErr); err != nil {
		return err
	}
	if err = running(ctx, c); err != nil {
		return err
	}
	if err = lab.JSON(filepath.Join(c.Output, "timing.json"), t); err != nil {
		return err
	}
	return analyze(ctx, db, c, t)
}
