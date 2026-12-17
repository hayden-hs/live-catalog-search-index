// Command catalog replicates versioned product state into Elasticsearch.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/jackc/pgx/v5/pgxpool"
)

var client = &http.Client{Timeout: 90 * time.Second}
var elastic = "http://127.0.0.1:59203"

const connect = "http://127.0.0.1:58093"

type Item struct {
	ID      int64  `json:"id"`
	Title   string `json:"title"`
	Price   int64  `json:"price_cents"`
	Stock   int64  `json:"inventory"`
	Version int64  `json:"item_version"`
	Seq     int64  `json:"change_no"`
}
type Config struct {
	Name                string
	Size, Changes, Rate int
	Output              string
	Pause               time.Duration
}

func (c Config) schema() string { return "cat_" + c.Name }
func (c Config) topic() string  { return c.schema() + "." + c.schema() + ".items" }
func (c Config) index() string  { return "listings-" + c.Name }

func api(ctx context.Context, method, url string, input, out any) error {
	var data []byte
	var err error
	typ := "application/json"
	switch v := input.(type) {
	case nil:
	case []byte:
		data = v
		typ = "application/x-ndjson"
	default:
		data, err = json.Marshal(v)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", typ)
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 2500))
		return fmt.Errorf("%s %s: %d %s", method, url, res.StatusCode, b)
	}
	if out == nil {
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	return json.NewDecoder(res.Body).Decode(out)
}

const ddl = `
CREATE TABLE items(
 id bigint PRIMARY KEY,title text NOT NULL,price_cents bigint NOT NULL CHECK(price_cents>=0),
 inventory bigint NOT NULL CHECK(inventory>=0),item_version bigint NOT NULL DEFAULT 1 CHECK(item_version>0),
 change_no bigint NOT NULL DEFAULT 0);
CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN NEW.item_version=OLD.item_version+1; RETURN NEW; END $$;
CREATE TRIGGER advance BEFORE UPDATE ON items FOR EACH ROW EXECUTE FUNCTION bump();
CREATE TABLE samples(id bigint PRIMARY KEY, k bytea NOT NULL,v bytea NOT NULL);
CREATE TABLE progress(singleton int PRIMARY KEY DEFAULT 1 CHECK(singleton=1),snapshots bigint DEFAULT 0,writes bigint DEFAULT 0,
 conflicts bigint DEFAULT 0,stale bigint DEFAULT 0,updated_us bigint DEFAULT 0);
INSERT INTO progress(singleton) VALUES(1);
CREATE TABLE receipts(seq bigint PRIMARY KEY, id bigint,version bigint,partition int,koffset bigint,ack_us bigint);
CREATE TABLE commits(lo bigint PRIMARY KEY,hi bigint,commit_us bigint NOT NULL);
CREATE TABLE batches(id bigserial PRIMARY KEY,pid int,ack_us bigint,writes int,conflicts int,stale int,crash boolean);
`
const seed = `INSERT INTO items(id,title,price_cents,inventory)
 SELECT n,(ARRAY['Maple','Pine','Slate','River','Birch','Ocean','Sage'])[1+n%7] || ' ' ||
 (ARRAY['lamp','headphones','mug','chair','backpack','speaker','sweater','notebook','camera','watch','charger'])[1+n%11] || ' ' || n,
 499+(n::bigint*37)%300000,(n::bigint*17)%101 FROM generate_series(1,$1::int) n`

func mapping() any {
	props := map[string]any{"title": map[string]any{"type": "text"}}
	for _, f := range []string{"id", "price_cents", "inventory", "item_version", "change_no"} {
		props[f] = map[string]any{"type": "long"}
	}
	return map[string]any{"settings": map[string]any{"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1"}, "mappings": map[string]any{"dynamic": "strict", "properties": props}}
}

func config(c Config, password string) map[string]string {
	s := c.schema()
	return map[string]string{
		"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "plugin.name": "pgoutput",
		"database.hostname": "postgres", "database.port": "5432", "database.user": "lab", "database.password": password, "database.dbname": "recovery",
		"topic.prefix": s, "slot.name": s, "publication.name": s, "publication.autocreate.mode": "disabled",
		"table.include.list": s + "[.]items", "schema.include.list": s, "snapshot.mode": "initial", "snapshot.fetch.size": "8192",
		"max.batch.size": "4096", "max.queue.size": "16384", "poll.interval.ms": "20", "tasks.max": "1",
		"key.converter": "org.apache.kafka.connect.json.JsonConverter", "key.converter.schemas.enable": "false",
		"value.converter": "org.apache.kafka.connect.json.JsonConverter", "value.converter.schemas.enable": "false",
		"producer.override.compression.type": "lz4",
	}
}

func setup(ctx context.Context, db *pgxpool.Pool, c Config) error {
	if _, err := db.Exec(ctx, ddl); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, seed, c.Size); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "CREATE PUBLICATION "+c.schema()+" FOR TABLE items"); err != nil {
		return err
	}
	if err := lab.CreateTopic(ctx, c.topic(), 6); err != nil {
		return err
	}
	if err := api(ctx, "PUT", elastic+"/"+c.index(), mapping(), nil); err != nil {
		return err
	}
	return api(ctx, "POST", connect+"/connectors", map[string]any{"name": c.schema(), "config": config(c, db.Config().ConnConfig.Password)}, nil)
}

func running(ctx context.Context, c Config) error {
	var s struct {
		Tasks []struct {
			State string
			Trace string
		}
	}
	if err := api(ctx, "GET", connect+"/connectors/"+c.schema()+"/status", nil, &s); err != nil {
		return err
	}
	if len(s.Tasks) != 1 {
		return fmt.Errorf("connector has %d tasks", len(s.Tasks))
	}
	if s.Tasks[0].State != "RUNNING" {
		return fmt.Errorf("%s: %s", s.Tasks[0].State, s.Tasks[0].Trace)
	}
	return nil
}

func disconnect(db *pgxpool.Pool, c Config) error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := api(ctx, "DELETE", connect+"/connectors/"+c.schema(), nil, nil); err != nil {
		return err
	}
	if err := lab.Retry(ctx, 30*time.Second, 500*time.Millisecond, func() error {
		_, e := db.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND database=current_database()", c.schema())
		return e
	}); err != nil {
		return err
	}
	_, err := db.Exec(ctx, "DROP PUBLICATION "+c.schema())
	return err
}

func refresh(ctx context.Context, c Config) error {
	if err := api(ctx, "PUT", elastic+"/"+c.index()+"/_settings", map[string]any{"index.refresh_interval": "200ms"}, nil); err != nil {
		return err
	}
	return api(ctx, "POST", elastic+"/"+c.index()+"/_refresh", nil, nil)
}

func count(ctx context.Context, c Config) (int, error) {
	var x struct{ Count int }
	err := api(ctx, "GET", elastic+"/"+c.index()+"/_count", nil, &x)
	return x.Count, err
}

func clock(ctx context.Context, db *pgxpool.Pool) (int64, error) {
	var n int64
	err := db.QueryRow(ctx, "SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint").Scan(&n)
	return n, err
}
