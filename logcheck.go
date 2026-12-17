package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hayden-hs/live-catalog-search-index/internal/lab"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// This optional post-run check reads all partitions from zero without joining
// the indexer's consumer group. It only needs Kafka and the saved run files.
type position struct {
	part   int32
	offset int64
}
type counts struct {
	Snapshots int `json:"snapshots"`
	Updates   int `json:"updates"`
	Stale     int `json:"identical_stale_replays"`
}

func positions(dir string, n int) ([]position, error) {
	file, err := os.Open(filepath.Join(dir, "events.csv.gz"))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	reader := csv.NewReader(gz)
	reader.FieldsPerRecord = 7
	reader.ReuseRecord = true
	if _, err = reader.Read(); err != nil {
		return nil, err
	}
	out := make([]position, n+1)
	for seq := 1; seq <= n; seq++ {
		row, e := reader.Read()
		if e != nil {
			return nil, e
		}
		index, e := strconv.Atoi(row[0])
		if e != nil || index != seq {
			return nil, fmt.Errorf("missing update %d", seq)
		}
		part, e := strconv.ParseInt(row[3], 10, 32)
		if e != nil {
			return nil, e
		}
		offset, e := strconv.ParseInt(row[4], 10, 64)
		if e != nil {
			return nil, e
		}
		out[seq] = position{int32(part), offset}
	}
	if _, e := reader.Read(); e != io.EOF {
		return nil, fmt.Errorf("unexpected end of receipts: %v", e)
	}
	return out, nil
}

type logItem struct {
	price, stock, version int64
	part                  int32
	replayed              bool
}
type fingerprint struct{ key, value [32]byte }
type checker struct {
	c           Config
	states      []logItem
	offsets     []position
	original    map[int64]fingerprint
	byPartition map[int32]*counts
}

func (v *checker) check(r *kgo.Record) error {
	ev, err := parse(r, v.c.schema())
	if err != nil {
		return err
	}
	x := ev.After
	if x.ID > int64(v.c.Size) {
		return fmt.Errorf("item out of range %d", x.ID)
	}
	st := &v.states[x.ID]
	stats := v.byPartition[r.Partition]
	if stats == nil {
		return fmt.Errorf("unexpected partition %d", r.Partition)
	}
	if isProbe(r) {
		original, ok := v.original[x.ID]
		if !ok || st.replayed || st.version <= 1 || st.part != r.Partition ||
			original != (fingerprint{sha256.Sum256(r.Key), sha256.Sum256(r.Value)}) {
			return fmt.Errorf("not a unique replay of the original snapshot for %d", x.ID)
		}
		st.replayed = true
		stats.Stale++
		return nil
	}
	switch ev.Op {
	case "r":
		if st.version != 0 || x.Version != 1 || x.Seq != 0 || x.Price != 499+x.ID*37%300000 || x.Stock != x.ID*17%101 {
			return fmt.Errorf("incorrect initial state for %d", x.ID)
		}
		if x.ID <= 1000 {
			v.original[x.ID] = fingerprint{sha256.Sum256(r.Key), sha256.Sum256(r.Value)}
		}
		stats.Snapshots++
	case "u":
		if st.version < 1 || st.replayed || r.Partition != st.part || x.Version != st.version+1 ||
			x.Seq <= 0 || x.Seq > int64(v.c.Changes) || int(x.ID) != key(int(x.Seq), v.c.Size) ||
			x.Version != 2+(x.Seq-1)/int64(v.c.Size) ||
			v.offsets[x.Seq] != (position{r.Partition, r.Offset}) ||
			x.Price != st.price+17+x.Seq*19%181 || x.Stock != (st.stock+1+x.Seq%47)%101 {
			return fmt.Errorf("incorrect stream state for item %d at change %d", x.ID, x.Seq)
		}
		stats.Updates++
	default:
		return fmt.Errorf("unexpected operation %s", ev.Op)
	}
	*st = logItem{price: x.Price, stock: x.Stock, version: x.Version, part: r.Partition}
	return nil
}

func logCheck(parent context.Context, dir string) error {
	if dir == "" {
		return fmt.Errorf("specify the benchmark directory with -out")
	}
	var c Config
	plan, err := os.ReadFile(filepath.Join(dir, "plan.json"))
	if err != nil {
		return err
	}
	if err = json.Unmarshal(plan, &c); err != nil {
		return err
	}
	if err = valid(c); err != nil {
		return err
	}
	offsets, err := positions(dir, c.Changes)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	topic := c.topic()
	starts := map[int32]kgo.Offset{}
	v := checker{c: c, states: make([]logItem, c.Size+1), offsets: offsets, original: map[int64]fingerprint{}, byPartition: map[int32]*counts{}}
	for p := range int32(6) {
		starts[p] = kgo.NewOffset().At(0)
		v.byPartition[p] = &counts{}
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(lab.Broker), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: starts}), kgo.FetchMaxPartitionBytes(4<<20))
	if err != nil {
		return err
	}
	defer client.Close()
	high, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err = high.Error(); err != nil {
		return err
	}
	var remaining int64
	for _, p := range high[topic] {
		remaining += p.Offset
	}
	if len(high[topic]) != 6 || remaining != int64(c.Size+c.Changes+1000) {
		return fmt.Errorf("topic %s missing, expired or changed, end offsets sum to %d", topic, remaining)
	}
	var next [6]int64
	for remaining > 0 {
		fetched := client.PollRecords(ctx, 5000)
		if err = ctx.Err(); err != nil {
			return err
		}
		if es := fetched.Errors(); len(es) > 0 {
			return es[0].Err
		}
		for _, r := range fetched.Records() {
			if r.Offset != next[r.Partition] || r.Offset >= high[topic][r.Partition].Offset {
				return fmt.Errorf("gap at %d/%d", r.Partition, r.Offset)
			}
			if err = v.check(r); err != nil {
				return err
			}
			next[r.Partition]++
			remaining--
		}
	}
	var total counts
	for _, p := range v.byPartition {
		total.Snapshots += p.Snapshots
		total.Updates += p.Updates
		total.Stale += p.Stale
	}
	if total != (counts{c.Size, c.Changes, 1000}) {
		return fmt.Errorf("incomplete evidence %+v", total)
	}
	for i := 1; i <= c.Size; i++ {
		x := v.states[i]
		if x.version < 2 || (i <= 1000) != x.replayed {
			return fmt.Errorf("missing change or replay at item %d", i)
		}
	}
	return lab.Print(map[string]any{"run": c.Name, "topic": topic, "end_offsets": next, "total": total, "by_partition": v.byPartition})
}
