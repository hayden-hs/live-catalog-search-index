// Package lab holds local infrastructure for the catalog service and its benchmark.
package lab

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const InjectedExit = 75

func ID() string {
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		panic(err)
	}
	return "r" + hex.EncodeToString(buf[:])
}

var valid = regexp.MustCompile("^[a-z][a-z0-9_]{0,35}$")

func Validate(s string) error {
	if !valid.MatchString(s) {
		return fmt.Errorf("invalid run name %q", s)
	}
	return nil
}

func DB(ctx context.Context, schema string, create bool, max int32) (*pgxpool.Pool, error) {
	if err := Validate(schema); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(".local/postgres-password")
	if err != nil {
		return nil, fmt.Errorf("run make up from the repository root first: %w", err)
	}
	password := strings.TrimSpace(string(raw))
	if password == "" {
		return nil, fmt.Errorf("empty local database password")
	}
	cfg, err := pgxpool.ParseConfig("postgres://lab@127.0.0.1:55443/recovery?sslmode=disable")
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.Password = password
	cfg.MaxConns = max
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.ConnConfig.RuntimeParams["application_name"] = "catalog_" + schema
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if create {
		_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	} else {
		err = pool.Ping(ctx)
	}
	if err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func NewOutput(path string) error {
	if path == "" {
		return fmt.Errorf("missing output directory")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0755); err != nil {
		return fmt.Errorf("use a fresh output directory: %w", err)
	}
	return nil
}

func JSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".part", append(data, '\n'), 0644); err != nil {
		return err
	}
	return os.Rename(path+".part", path)
}

func Print(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func S(v int) string   { return strconv.Itoa(v) }
func N(v int64) string { return strconv.FormatInt(v, 10) }
func CSV(path string, fn func(*csv.Writer) error) error {
	f, err := os.Create(path + ".part")
	if err != nil {
		return err
	}
	z, err := gzip.NewWriterLevel(f, gzip.BestSpeed)
	if err != nil {
		f.Close()
		return err
	}
	w := csv.NewWriter(z)
	err = fn(w)
	w.Flush()
	for _, e := range []error{w.Error(), z.Close(), f.Close()} {
		if err == nil {
			err = e
		}
	}
	if err != nil {
		return err
	}
	return os.Rename(path+".part", path)
}

// Sleep until a fixed deadline. All producers use an open-loop schedule.
func Until(ctx context.Context, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d := time.Until(at)
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func Retry(ctx context.Context, within, pause time.Duration, fn func() error) error {
	end := time.Now().Add(within)
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(end) {
			return err
		}
		if err = Until(ctx, time.Now().Add(pause)); err != nil {
			return err
		}
	}
}

// Distribution returns nearest-rank percentiles. Inputs are integer microseconds.
func Distribution(us []int64) map[string]any {
	x := slices.Clone(us)
	slices.Sort(x)
	o := map[string]any{"observations": len(x)}
	if len(x) == 0 {
		return o
	}
	for _, pct := range []int{50, 95, 99, 100} {
		name := "p" + S(pct) + "_ms"
		if pct == 100 {
			name = "max_ms"
		}
		o[name] = float64(x[(len(x)*pct+99)/100-1]) / 1000
	}
	return o
}

func Command(ctx context.Context, w io.Writer, args ...string) (*exec.Cmd, error) {
	path, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Stdout = w
	cmd.Stderr = w
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}
