# Live Catalog Search Index

A Go API writes price and inventory changes to PostgreSQL and reads search results from Elasticsearch. Debezium streams the database snapshot and subsequent changes through Kafka. A separate Go consumer uses the source version of each listing to protect newer values during recovery.

## Results

In one full run, all **1,000,000 listings** matched PostgreSQL after the indexer restarted. The p95 time from database commit to searchable acknowledgment was **600.647 ms** across **1,020,000 changes**, including the outage. Elasticsearch rejected **120 redeliveries** and **1,000 deliberately replayed stale events**.

| Changes | Count | Median | p95 | p99 | Maximum |
|---|---:|---:|---:|---:|---:|
| All updates | 1,020,000 | 502.872 ms | 600.647 ms | 618.696 ms | 6,433.056 ms |
| Acknowledged before exit | 510,060 | 502.142 ms | 599.471 ms | 616.035 ms | 765.940 ms |
| Committed during downtime | 2,000 | 4,051.338 ms | 5,852.855 ms | 6,012.041 ms | 6,052.790 ms |

PostgreSQL committed 500.00024 row changes/s. Including the time to acknowledge the final change, the rate was 499.859/s. The controller waited 4.001 seconds before relaunching the consumer. Clearing the backlog present at relaunch took another 2.255 seconds, for **6.256 seconds** of recovery while writes continued.

The [indexer](indexer.go) uses `refresh=wait_for` for live updates. Lag starts at the PostgreSQL commit timestamp and ends when the indexer samples the same database clock after Elasticsearch responds. This includes transport, queueing, refresh and the clock read. The two subsets in the table show different parts of the run.

## Try the search API

Use macOS or Linux with Go 1.26, Make, Python 3.9+ and Docker Compose with `up --wait` support. The race detector needs a C compiler. Run the commands from the repository root.

```sh
make up
make demo
```

After the 10,000-item snapshot is searchable, open [the catalog](http://127.0.0.1:58103/). Search for headphones, change a price and save. Set inventory to zero and enable **In stock only** after the new version appears. The browser's displayed delay includes polling.

![Headphones search results and the editor showing version 2 of an updated listing](docs/catalog.png)

To try the [HTTP API](http.go) in another terminal, update both fields and check the returned version against search.

```sh
base=http://127.0.0.1:58103
curl -fsS -X PUT -H 'Content-Type: application/json' \
  -d '{"price_cents":1899,"inventory":24}' "$base/items/1"
curl -fsS "$base/search?id=1"
```

A `202` response confirms the PostgreSQL update. Search can still show the previous version briefly. Press Ctrl+C to stop the demo and release its replication slot.

## How recovery works

1. [Debezium](stack.go) snapshots the table and streams changes from PostgreSQL's logical replication log to six Kafka partitions. The benchmark waits for the snapshot to be searchable on one Elasticsearch shard before starting updates.
2. The [generator](workload.go) changes ten rows per transaction at 50 transactions/s. Every listing changes once and 20,000 change again. The index refresh interval is 200 ms.
3. Midway through the run, the indexer exits after Elasticsearch acknowledges a batch and before Kafka offsets advance. On restart, external version checks reject equal or older updates. Other indexing errors stop offset advancement.
4. The test republishes 1,000 original snapshot events. A [full scan](check.go) compares IDs, titles, prices, inventory, versions and change numbers with PostgreSQL. A separate [Kafka check](logcheck.go) reads all six partitions from offset zero and checks the stale records against the original keys and values.

## Reproduce the benchmark

With the stack running, `make smoke` tests 10,000 listings and 16,000 changes. The full run needs 34 minutes for paced writes plus snapshot and verification time. Keep the host awake. On macOS, `caffeinate -i make bench` prevents idle sleep during the benchmark.

```sh
make test
make integration
make bench
make down
```

The [launcher](scripts/bench.sh) saves change receipts, indexing batches and final listing comparisons under a fresh `runs/` directory. It audits the records before writing `summary.json`. To revisit the latest run without Docker, use the following commands.

```sh
run=$(ls -dt runs/*/ | head -n 1)
python3 scripts/audit.py "$run"
python3 scripts/replay.py "$run"
```

The [offline audit](scripts/audit.py) checks Kafka partition totals, reconstructs each listing's numeric state and recomputes lag from the receipts. The [replay tool](scripts/replay.py) shows one listing updated during the outage. Pass `--id` to select another.

`make results` prints the table from the [reference summaries](results/reference.json) using only Python and Make. These include the workload settings, metrics and audit output. The raw traces stay local. A new benchmark regenerates them.

## Hardware and scope

The [reference machine](results/environment.json) was an Apple M4 Pro with 12 CPU cores and 24 GiB of memory running macOS 27.2.1 and Go 1.26.12. Docker had 12 virtual CPUs and about 8 GiB of memory. The [stack](compose.yaml) used PostgreSQL 17.9, Kafka 4.1.1, Debezium Connect 3.3.2.Final and Elasticsearch 9.2.3. The complete trial ran on its own. Attempts interrupted by host sleep were excluded. The experiment covers an indexer restart on a single broker and search node. Deletes and connector or database failover are outside its scope.

[Compose](compose.yaml) binds PostgreSQL on 55443, Kafka on 59093, Connect on 58093 and Elasticsearch on 59203 to `127.0.0.1`. `make up` generates a local PostgreSQL password in the ignored `.local/` directory. `make down` keeps the volumes. Keep the password with the database and use this stack only for local experiments.

## Data and third-party software

The [seed query](stack.go) generates synthetic products. The [workload](workload.go) generates their price and inventory changes. No external dataset or model is required. [Go dependencies](go.mod) and [container images](compose.yaml) retain their respective licenses.

## Code license

The original code is licensed under the [MIT License](LICENSE). Copyright (c) 2026 Hyunsang Ryu.
