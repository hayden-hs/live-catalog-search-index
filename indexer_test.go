package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/hayden-hs/live-catalog-search-index/internal/testdb"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestEventIdentityAndOperation(t *testing.T) {
	const raw = `{"source":{"schema":"cat_run","table":"items"},"op":"u","after":{"id":7,"title":"Lamp","item_version":2,"price_cents":111,"inventory":0,"change_no":3}}`
	r := &kgo.Record{Key: []byte(`{"id":7}`), Value: []byte(raw)}
	if x, e := parse(r, "cat_run"); e != nil || x.After != (Item{7, "Lamp", 111, 0, 2, 3}) {
		t.Fatal(x, e)
	}
	for _, p := range [][2]string{{"cat_run", "other"}, {"items", "receipts"}, {`"u"`, `"d"`}, {`"id":7`, `"id":6`}, {"111", "-1"}, {`"item_version":2`, `"item_version":0`}, {"{", ""}} {
		r.Value = []byte(strings.Replace(raw, p[0], p[1], 1))
		if _, err := parse(r, "cat_run"); err == nil {
			t.Fatalf("accepted malformed event %s", r.Value)
		}
	}
	r.Key = []byte("not-a-key")
	r.Value = []byte(raw)
	if _, err := parse(r, "cat_run"); err == nil {
		t.Fatal("accepted malformed key")
	}
}

func TestStrictBulkResults(t *testing.T) {
	for _, code := range []int{200, 201, 400, 401, 403, 409, 429, 500, 503, 0} {
		x := indexed{Status: code}
		ok, err := result(x)
		want := code == 200 || code == 201
		if want != ok || (err == nil) != want {
			t.Fatal(code, ok, err)
		}
	}
	x := indexed{Status: 409}
	x.Error.Type = "version_conflict_engine_exception"
	if ok, err := result(x); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestBulkWaitsForVisibilityAndChecksEachItem(t *testing.T) {
	for i, body := range []string{
		`{"items":[{"index":{"status":201}},{"index":{"status":409,"error":{"type":"version_conflict_engine_exception"}}}]}`,
		`{"items":[{"index":{"status":200}}]}`,
		`{"items":[{"index":{"status":200}},{"index":{"status":429}}]}`,
		`{"items":[{"index":{"status":200}},{"index":{"status":409,"error":{"type":"unrelated"}}}]}`,
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			first := Item{12, "Mug", 500, 2, 4, 1}
			second := Item{12, "Mug", 400, 1, 3, 0}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/listings-test/_bulk" || r.URL.Query().Get("refresh") != "wait_for" || r.Header.Get("Content-Type") != "application/x-ndjson" {
					t.Error(r.Method, r.URL, r.Header)
				}
				dec := json.NewDecoder(r.Body)
				for _, want := range []Item{first, second} {
					var a struct {
						Index struct {
							ID      string `json:"_id"`
							Type    string `json:"version_type"`
							Version int64
						}
					}
					var item Item
					if dec.Decode(&a) != nil || dec.Decode(&item) != nil || item != want || a.Index.ID != "12" || a.Index.Type != "external" || a.Index.Version != want.Version {
						t.Errorf("bad bulk line: %+v %+v", a, item)
					}
				}
				if dec.Decode(new(any)) != io.EOF {
					t.Error("trailing data")
				}
				io.WriteString(w, body)
			}))
			defer srv.Close()
			old := elastic
			elastic = srv.URL
			defer func() { elastic = old }()
			accepted, err := bulk(t.Context(), Config{Name: "test"}, []Event{{After: first, Op: "u"}, {After: second, Op: "r"}})
			if i == 0 {
				if err != nil || !slices.Equal(accepted, []bool{true, false}) {
					t.Fatal(accepted, err)
				}
			} else if err == nil {
				t.Fatal("invalid response accepted", accepted)
			}
		})
	}
}

func TestCatalogRejectsBadRequests(t *testing.T) {
	mux := routes(nil, Config{})
	for _, x := range [][3]string{
		{"GET", "/search?max_cents=-1", ""},
		{"GET", "/search?stock=no", ""},
		{"GET", "/search?id=0", ""},
		{"PUT", "/items/0", `{"price_cents":100,"inventory":1}`},
		{"PUT", "/items/1", `{"price_cents":-1,"inventory":1}`},
		{"PUT", "/items/1", `{"price_cents":1}`},
		{"PUT", "/items/1", `{"price_cents":2,"inventory":1,"item_version":99}`},
		{"PUT", "/items/1", `{"price_cents":2,"inventory":1}{}`},
	} {
		r := httptest.NewRequest(x[0], x[1], strings.NewReader(x[2]))
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Error(x, w.Code)
		}
	}
}

func TestAllListingsChange(t *testing.T) {
	for _, size := range []int{1000, 12017, 1000000} {
		c := Config{Name: "test", Size: size, Changes: (size + 9) / 10 * 10, Rate: 500}
		if err := valid(c); err != nil {
			t.Fatal(err)
		}
		seen := make([]bool, size+1)
		for i := 1; i <= size; i++ {
			id := key(i, size)
			if id < 1 || id > size || seen[id] || key(i+size, size) != id {
				t.Fatal(i, id)
			}
			seen[id] = true
		}
	}
	if valid(Config{Name: "bad", Size: stride, Changes: 2*stride + 2, Rate: 500}) == nil {
		t.Fatal("accepted size sharing a factor with stride")
	}
}

func TestTriggerAssignsVersions(t *testing.T) {
	db, _ := testdb.New(t)
	if _, e := db.Exec(t.Context(), ddl); e != nil {
		t.Fatal(e)
	}
	if _, e := db.Exec(t.Context(), seed, 1); e != nil {
		t.Fatal(e)
	}
	var version int
	if e := db.QueryRow(t.Context(), "UPDATE items SET item_version=99 WHERE id=1 RETURNING item_version").Scan(&version); e != nil || version != 2 {
		t.Fatal(e, version)
	}
	mux := routes(db, Config{})
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("PUT", "/items/1", strings.NewReader(`{"price_cents":0,"inventory":0}`)))
	if w.Code != 202 || !strings.Contains(w.Body.String(), `"item_version":3`) {
		t.Fatal(w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("PUT", "/items/2", strings.NewReader(`{"price_cents":1,"inventory":1}`)))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}

func TestElasticsearchRejectsEqualAndLowerVersions(t *testing.T) {
	if os.Getenv("INTEGRATION_TESTS") != "1" {
		t.Skip("requires the Elasticsearch service")
	}
	c := Config{Name: "test_" + lab.ID()}
	ctx := t.Context()
	if e := api(ctx, "PUT", elastic+"/"+c.index(), mapping(), nil); e != nil {
		t.Fatal(e)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if e := api(cleanup, "DELETE", elastic+"/"+c.index(), nil, nil); e != nil {
			t.Error(e)
		}
	}()
	if e := refresh(ctx, c); e != nil {
		t.Fatal(e)
	}
	latest := Item{7, "Blue mug", 1200, 5, 3, 3}
	var events []Event
	for _, item := range []Item{latest, {7, "changed", 999, 0, 3, 2}, {7, "older", 1, 0, 1, 1}} {
		events = append(events, Event{After: item, Op: "u"})
	}
	ok, err := bulk(ctx, c, events)
	if err != nil || !slices.Equal(ok, []bool{true, false, false}) {
		t.Fatal(ok, err)
	}
	hits, err := search(ctx, c, map[string]any{"version": true})
	if err != nil || len(hits) != 1 || hits[0].Source != latest || hits[0].Version != 3 {
		t.Fatal(hits, err)
	}
}

func TestKafkaLogChecksSnapshotIdentity(t *testing.T) {
	c := Config{Name: "check", Size: 1000, Changes: 1000, Rate: 500}
	v := checker{c: c, states: make([]logItem, c.Size+1), offsets: make([]position, 1001), original: map[int64]fingerprint{}, byPartition: map[int32]*counts{0: {}}}
	record := func(op string, x Item, o int64) *kgo.Record {
		ev := Event{After: x, Op: op}
		ev.Source.Schema = c.schema()
		ev.Source.Table = "items"
		b, e := json.Marshal(ev)
		if e != nil {
			t.Fatal(e)
		}
		return &kgo.Record{Key: []byte(`{"id":1}`), Value: b, Partition: 0, Offset: o}
	}
	x := Item{1, "Pine headphones 1", 536, 17, 1, 0}
	first := record("r", x, 0)
	if e := v.check(first); e != nil {
		t.Fatal(e)
	}
	seq := 1
	for key(seq, c.Size) != 1 {
		seq++
	}
	updated := Item{1, x.Title, x.Price + 17 + int64(seq)*19%181, (x.Stock + 1 + int64(seq)%47) % 101, 2, int64(seq)}
	change := record("u", updated, 1)
	if e := v.check(change); e == nil {
		t.Fatal("unrecorded offset accepted")
	}
	v.offsets[seq] = position{0, 1}
	if e := v.check(change); e != nil {
		t.Fatal(e)
	}
	probe := record("r", x, 2)
	probe.Headers = []kgo.RecordHeader{{Key: "lab-stale-probe", Value: []byte("yes")}}
	probe.Value = append(probe.Value, ' ')
	if e := v.check(probe); e == nil {
		t.Fatal("modified snapshot accepted")
	}
	probe.Value = first.Value
	if e := v.check(probe); e != nil {
		t.Fatal(e)
	}
	if e := v.check(probe); e == nil {
		t.Fatal("repeated probe accepted")
	}
}
