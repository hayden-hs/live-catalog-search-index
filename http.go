package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/hayden-hs/live-catalog-search-index/internal/webui"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func routes(db *pgxpool.Pool, c Config) *http.ServeMux {
	mux := http.NewServeMux()
	webui.Register(mux)
	mux.HandleFunc("GET /search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		filter := []any{}
		if raw := q.Get("id"); raw != "" {
			id, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || id <= 0 {
				http.Error(w, "invalid item number", 400)
				return
			}
			filter = append(filter, map[string]any{"term": map[string]any{"id": id}})
		}
		if stock := q.Get("stock"); stock != "" && stock != "available" {
			http.Error(w, "invalid stock filter", 400)
			return
		}
		if q.Get("stock") == "available" {
			filter = append(filter, map[string]any{"range": map[string]any{"inventory": map[string]any{"gt": 0}}})
		}
		if raw := q.Get("max_cents"); raw != "" {
			n, e := strconv.ParseInt(raw, 10, 64)
			if e != nil || n < 0 {
				http.Error(w, "invalid price", 400)
				return
			}
			filter = append(filter, map[string]any{"range": map[string]any{"price_cents": map[string]any{"lte": n}}})
		}
		cond := map[string]any{"filter": filter}
		if s := q.Get("q"); s != "" {
			cond["must"] = map[string]any{"match": map[string]any{"title": map[string]any{"query": s, "operator": "and"}}}
		}
		hits, err := search(r.Context(), c, map[string]any{"size": 25, "query": map[string]any{"bool": cond}, "sort": []string{"_score", "id"}})
		if err != nil {
			http.Error(w, "search unavailable", 503)
			return
		}
		items := make([]Item, 0, len(hits))
		for _, h := range hits {
			items = append(items, h.Source)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(items)
	})
	mux.HandleFunc("PUT /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		var patch struct {
			Price     *int64 `json:"price_cents"`
			Inventory *int64 `json:"inventory"`
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		d.DisallowUnknownFields()
		if err != nil || id <= 0 || d.Decode(&patch) != nil || d.Decode(new(any)) != io.EOF || patch.Price == nil || patch.Inventory == nil || *patch.Price < 0 || *patch.Inventory < 0 {
			http.Error(w, "invalid item or price/inventory", 400)
			return
		}
		var version int64
		err = db.QueryRow(r.Context(), "UPDATE items SET price_cents=$1,inventory=$2,change_no=0 WHERE id=$3 RETURNING item_version", *patch.Price, *patch.Inventory, id).Scan(&version)
		if errors.Is(err, pgx.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "write failed", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		json.NewEncoder(w).Encode(map[string]int64{"id": id, "item_version": version})
	})
	return mux
}

func serve(ctx context.Context, c Config, addr string, demo bool) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	db, err := lab.DB(ctx, c.schema(), demo, 8)
	if err != nil {
		return err
	}
	defer db.Close()
	if demo {
		if c.Size <= 0 {
			return fmt.Errorf("use a positive listing count")
		}
		if err = setup(ctx, db, c); err != nil {
			return err
		}
		defer func() {
			if e := disconnect(db, c); e != nil {
				log.Print(e)
			}
		}()
	}
	ch := make(chan error, 2)
	if demo {
		if err = lab.Retry(ctx, 45*time.Second, time.Second, func() error { return running(ctx, c) }); err != nil {
			return err
		}
		done := make(chan struct{})
		go func() { defer close(done); ch <- index(ctx, c, 0, false) }()
		defer func() { cancel(); <-done }()
		if err = refresh(ctx, c); err != nil {
			return err
		}
		// Do not display an empty catalog while the initial snapshot is loading.
		deadline := time.NewTimer(5 * time.Minute)
		defer deadline.Stop()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
	wait:
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case e := <-ch:
				return e
			case <-deadline.C:
				return fmt.Errorf("timed out waiting for %d searchable listings", c.Size)
			case <-ticker.C:
				n, e := count(ctx, c)
				if e != nil {
					return e
				}
				if n == c.Size {
					break wait
				}
			}
		}
	}
	s := &http.Server{Addr: addr, Handler: routes(db, c), ReadHeaderTimeout: 5 * time.Second}
	defer s.Close()
	log.Printf("catalog %s at http://%s", c.Name, addr)
	go func() { ch <- s.ListenAndServe() }()
	select {
	case e := <-ch:
		return e
	case <-ctx.Done():
		return ctx.Err()
	}
}
