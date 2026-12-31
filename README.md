# ferrumlog

A durable, replicated, append-only event log in Rust with a gRPC API.
Producers append records to named topics, and consumers read them back by
offset or follow them live. Three nodes keep a copy each and agree on its
contents through Raft, written from scratch. Think of a small Kafka.

**Status:** a three-node cluster works end to end on one machine: leader
election, replication, failover, and catching up after a restart. It has
not been deployed to AWS yet, and there are no performance numbers yet. See
the [roadmap](#roadmap).

## Quick start

You need a stable Rust toolchain and nothing else. The protobuf compiler is
bundled.

```bash
./build.sh run            # start a node on 127.0.0.1:7001, data in ./data
```

In a second terminal:

```bash
cargo install --path crates/fl-cli    # installs the `fl` command

fl create-topic quotes
fl produce quotes "UST10Y 99.5" "UST2Y 100.1"
fl consume quotes
fl consume quotes --from latest --follow    # in one terminal, then produce in another
```

Or let the script do all of it against a throwaway node:

```bash
./build.sh demo
```

```text
$ fl create-topic quotes
created topic quotes (id 1)

$ fl produce quotes "UST10Y 99.5" "UST2Y 100.1"
wrote 2 records to quotes, offsets 0 to 1

$ printf 'a\nb\nc\n' | fl produce quotes --key batch
wrote 3 records to quotes, offsets 2 to 4

$ fl consume quotes --follow --from 3 -n 2
3	batch	b
4	batch	c

$ fl status
ENDPOINT                NODE  ROLE    TERM  LEADER  LAST  COMMIT  APPLIED  SEGMENTS  SIZE
http://127.0.0.1:17001  1     leader  1     1       4     4       4        1         257 B
```

## A cluster on your laptop

```bash
./build.sh cluster        # three nodes on 127.0.0.1:7001 to 7003
```

In a second terminal:

```bash
export FERRUMLOG_ENDPOINTS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
fl status
fl create-topic quotes
fl produce quotes hello
```

```text
ENDPOINT               NODE  ROLE      TERM  LEADER  LAST  COMMIT  APPLIED  SEGMENTS  SIZE
http://127.0.0.1:7001  1     follower  1     2       1     1       1        1         41 B
http://127.0.0.1:7002  2     leader    1     2       1     1       1        1         41 B
http://127.0.0.1:7003  3     follower  1     2       1     1       1        1         41 B
```

Now kill the leader and write again. The other two elect a new leader in
about a second, and the client finds it on its own.

```bash
pgrep -af 'fl-server --node-id'     # find the leader's pid
kill -9 <pid>
fl produce quotes "still here"
fl status
```

Start the dead node again with the same flags and it rejoins as a follower
and catches up.

## What it guarantees today

- **An acknowledged write is on a majority of disks.** The leader answers a
  produce call only after a majority of nodes have fsynced the records. In
  a cluster of three, any one node can be lost without losing a write.
- **Readers never see a record that could be rolled back.** Only committed
  records are served.
- **Offsets are dense and stable.** The first record in a topic is offset 0,
  and a record keeps its offset forever, on every node.
- **The cluster keeps working while a majority is up.** A dead leader is
  replaced in about a second with the default settings.
- **A crash loses nothing that was acknowledged.** On restart the log is
  scanned, a half-written tail is cut off, and the node catches up from the
  leader.
- **Damage is detected, not hidden.** Every record carries a CRC-32C that is
  checked on every read.
- **A producer's batch is written once.** A registered producer stamps
  each batch, and the cluster commits a stamped batch once, however often
  it is sent and whichever node it reaches. That holds across a leader
  change and across a restart of every node. See
  [Writing each batch once](#writing-each-batch-once).
- **With TLS on, the gRPC port takes only mutual TLS.** A node started
  with the three TLS flags turns away every caller that does not hold a
  certificate its authority signed, and takes Raft messages only from a
  certificate that names the host of the member it claims to be. See
  [TLS](#tls).

What it does not do yet:

- **TLS is off unless you turn it on, and there are no permissions.**
  With [TLS](#tls) on, any certificate the cluster's authority signed
  can read and write every topic. Without it there is no encryption and
  no authentication. The defaults bind to loopback. Do not expose the
  ports to the internet.
- **Only a producer's writes are safe to send again.** A plain write that
  fails with "outcome unknown", for example because the leader changed
  under it, may or may not have been committed. The client library does
  not send it again unless you ask it to, because that could write it
  twice.
- **No transactions.** A batch goes to one topic. Nothing writes to
  several topics as a unit, and nothing ties what a consumer has read to
  what it writes.
- **Reads can be slightly behind.** Any node serves reads from what it has
  applied. A follower, or a leader that has just been replaced, can lag by
  a moment.
- **The cluster's members are fixed.** Nodes cannot be added or removed
  without restarting everything with a new peer list.
- **The log is never compacted.** A restarted node replays all of it.

## How it works

```text
 fl (CLI) --+                        +-- fl-raft: elections, replication
            +--> fl-client --gRPC--> fl-server --> fl-broker --> fl-storage
 your code -+                        |             topics and    segment files,
                                     |             offsets       CRC, fsync
                                     +-- fl-net <--gRPC--> the other nodes
```

**Replication.** A write goes to the leader, which appends it to its log
and sends it to the followers. Once a majority has it on disk it is
committed. Each node then applies it to its topic state, and the leader
answers the client. A node that is not the leader answers a write with a
redirect naming the leader, and the client library follows it.

**Storage.** The log is a directory of segment files. Each record batch is
one framed entry: a length, a CRC-32C, and the payload. Only the last
segment is written. When it reaches 64 MiB it is synced, an index file is
written beside it, and a new segment starts.

```text
data/
  00000000000000000001.log     sealed segment, named by its first log index
  00000000000000000001.idx     index for that segment
  00000000000000048213.log     active segment
```

**Topics.** Records are stored once, in the log. For each topic the broker
keeps a small in-memory index that maps offsets to log entries. It is
rebuilt by replaying the log on startup.

**Group commit.** Everything that changes a node goes through one queue to
one thread. The thread takes everything that is waiting, appends it, and
calls fsync once. Under load many writes share one fsync and one message
to each follower, so throughput grows with concurrency.

**Subscriptions.** A subscription streams the backlog and then waits for
new commits. A slow consumer slows only its own stream. The client library
reconnects after a dropped connection and resumes at the next offset.

## Writing each batch once

A write whose answer is lost leaves the sender not knowing whether it was
committed, and sending it again could write it twice. A producer gets
around that.

A producer registers under a name and is given an id and an epoch. Each
batch it sends carries both, and a sequence that counts its batches for
the topic from 0. For each producer and topic the cluster keeps the last
sequence it committed and that batch's offsets. Then:

- The next sequence is appended.
- The last sequence again, with the same records, appends nothing and is
  answered with the offsets it got the first time.
- Anything else is refused: a sequence that skips ahead, an older one, or
  the last one with different records.

So a producer that gets no answer sends the same batch again, to any
node, until it is answered. It has two rules to keep: one batch on its
way per topic, and a batch that is sent again is not changed. `Producer`
in `fl-client` keeps them for you.

Registering a name again raises its epoch and shuts out whoever held the
name before, whose writes are refused from then on. The registration
also reports the last sequence and offsets for each topic, so a producer
that starts again knows where it stood.

There is room for 1,024 producers and 65,536 pairs of producer and
topic. Neither is ever forgotten.

### Upgrading

A build from before producers existed cannot read what they put in the
log.

- **Upgrade every node before any producer registers.** An older node
  rejects those entries, so a cluster of mixed builds must not see one.
- **There is no way back after that.** Once a producer has registered, an
  older build refuses to open the log. It stops, where otherwise it would
  take the entries for a torn write and cut them off.

A log that holds nothing from a producer still opens with the older
build.

## Raft and the simulator

`fl-raft` is Raft written from scratch as a pure state machine. It
implements leader election, log replication, and repair of diverged logs. It does no
I/O and reads no clock. It is handed ticks, messages, and proposals, and it
answers with what to persist, what to send, and how far the log is
committed.

That makes it possible to run a whole cluster inside one thread. `fl-sim`
does exactly that, and plays the network, the disks, and the clocks itself.
It drops, duplicates, delays, and reorders messages, partitions the
cluster, and crashes nodes in the middle of a step. After every step it
checks the safety properties from the Raft paper: one leader per term, the
same entry applied at each index on every node, and no committed entry
ever missing from a later leader. Every run is decided by its seed, so a
failure replays exactly.

With `--producers` it also runs producers that send a batch again whenever
no answer comes. Their requests and answers are lost, repeated, and
delayed, and they die and start again. The simulator checks that no batch
is in the topic twice, that each producer's batches are in the order it
sent them, and that what a producer was told is true.

```bash
./build.sh sim                                # 100 seeds, moderate faults
./build.sh sim --count 2000 --profile harsh
./build.sh sim --seed 282 --count 1 --trace   # replay one seed
./build.sh sim --count 2000 --producers 3 --profile harsh --full-restarts
```

## Crates

| Crate        | What it is                                                        | Status  |
|--------------|-------------------------------------------------------------------|---------|
| `fl-types`   | Ids, records, log entries, membership. No dependencies.           | done    |
| `fl-storage` | Segmented log, index files, fsync, crash recovery, hard state.    | done    |
| `fl-proto`   | Protobuf definitions, generated gRPC code, TLS settings.          | done    |
| `fl-broker`  | The state machine: topics, offsets, produce, fetch.               | done    |
| `fl-server`  | The node binary: gRPC services, the Raft thread, metrics.         | done    |
| `fl-client`  | Client library: failover, leader redirects, resumable streams.    | done    |
| `fl-cli`     | The `fl` command.                                                 | done    |
| `fl-raft`    | Raft as a pure state machine with no I/O.                         | done    |
| `fl-sim`     | Deterministic simulator: seeded partitions, crashes, clock skew.  | done    |
| `fl-net`     | Raft over gRPC: disk log adapter, wire format, peer transport.    | done    |
| `fl-bench`   | Load generator and latency histograms.                            | done    |
| `fl-tier`    | Archives sealed segments to a directory or S3, and restores.      | done    |

## Running a node

A single node:

```bash
fl-server --data-dir /var/lib/ferrumlog --listen 0.0.0.0:7001
```

One member of a three-node cluster. Every node gets the same `--peers`
and its own `--node-id`:

```bash
fl-server --node-id 1 \
    --peers 1=10.0.1.11:7001,2=10.0.2.11:7001,3=10.0.3.11:7001 \
    --listen 0.0.0.0:7001 --data-dir /var/lib/ferrumlog
```

A node started without `--peers` is a cluster of one. It runs the same
Raft code, elects itself at once, and commits on its own.

Every flag can also be set with an environment variable.

| Flag                 | Environment variable         | Default          | Meaning                                         |
|----------------------|------------------------------|------------------|-------------------------------------------------|
| `--node-id`          | `FERRUMLOG_NODE_ID`          | `1`              | This node's id                                  |
| `--data-dir`         | `FERRUMLOG_DATA_DIR`         | `data`           | Where the log lives                             |
| `--listen`           | `FERRUMLOG_LISTEN`           | `127.0.0.1:7001` | gRPC address                                    |
| `--advertise`        | `FERRUMLOG_ADVERTISE`        | listen address   | Address reported to clients                     |
| `--peers`            | `FERRUMLOG_PEERS`            | none             | Every node as `id=host:port`, comma separated   |
| `--tick-ms`          | `FERRUMLOG_TICK_MS`          | `50`             | Raft tick. Elections take 10 to 20 ticks.       |
| `--metrics-listen`   | `FERRUMLOG_METRICS_LISTEN`   | `127.0.0.1:9101` | HTTP address for `/metrics` and `/healthz`      |
| `--no-metrics`       | `FERRUMLOG_NO_METRICS`       | off              | Do not start the HTTP server                    |
| `--segment-bytes`    | `FERRUMLOG_SEGMENT_BYTES`    | `67108864`       | Segment size before a new one starts            |
| `--max-commit-batch` | `FERRUMLOG_MAX_COMMIT_BATCH` | `256`            | Most writes committed with one fsync            |
| `--unsafe-no-fsync`  | `FERRUMLOG_UNSAFE_NO_FSYNC`  | off              | Skip fsync. Benchmarks only. Can lose data.     |
| `--tls-cert`         | `FERRUMLOG_TLS_CERT`         | none             | This node's certificate, PEM. See [TLS](#tls).  |
| `--tls-key`          | `FERRUMLOG_TLS_KEY`          | none             | The private key of that certificate, PEM        |
| `--tls-ca`           | `FERRUMLOG_TLS_CA`           | none             | The authority that signs every node and client  |

Set `RUST_LOG=debug` for more logging. The node stops cleanly on Ctrl-C or
SIGTERM: it finishes requests in flight, commits queued writes, and exits
with status 0. A storage error stops the node with a non-zero status.

Do not start two nodes on the same data directory. Nothing prevents it yet.

The address in `--peers` is each node's gRPC address. The other nodes use
it for Raft and clients are redirected to it, so both must be able to reach
it. The same port carries the client API and the Raft protocol. Open it to
the other members and to your clients, and to nothing else.

### Metrics

`GET /metrics` returns Prometheus text. `GET /healthz` returns 200 while the
node is serving and 503 once it is shutting down.

| Metric                                | Type      | Meaning                               |
|---------------------------------------|-----------|---------------------------------------|
| `ferrumlog_produce_requests_total`    | counter   | Produce calls, labelled by `result`   |
| `ferrumlog_records_produced_total`    | counter   | Records committed                     |
| `ferrumlog_bytes_produced_total`      | counter   | Key and value bytes committed         |
| `ferrumlog_produce_duplicates_total`  | counter   | Repeated batches that wrote nothing   |
| `ferrumlog_produce_duration_seconds`  | histogram | Produce latency as the server sees it |
| `ferrumlog_fetch_requests_total`      | counter   | Fetches and subscription reads        |
| `ferrumlog_records_fetched_total`     | counter   | Records returned to consumers         |
| `ferrumlog_subscriptions`             | gauge     | Open subscribe streams                |
| `ferrumlog_commits_total`             | counter   | Group commits, one fsync each         |
| `ferrumlog_commit_batch_size`         | histogram | Writes per group commit               |
| `ferrumlog_commit_duration_seconds`   | histogram | Time to append and fsync one batch    |
| `ferrumlog_log_last_index`            | gauge     | Index of the last log entry           |
| `ferrumlog_log_bytes`                 | gauge     | Size of the segment files             |
| `ferrumlog_log_segments`              | gauge     | Number of segment files               |
| `ferrumlog_topics`                    | gauge     | Number of topics                      |
| `ferrumlog_raft_term`                 | gauge     | This node's current Raft term         |
| `ferrumlog_raft_leader`               | gauge     | 1 while this node leads, otherwise 0  |
| `ferrumlog_commit_index`              | gauge     | Highest committed log index           |

Dividing `ferrumlog_produce_requests_total` by `ferrumlog_commits_total`
gives the average number of writes that shared an fsync.

## TLS

A node started with `--tls-cert`, `--tls-key` and `--tls-ca` takes only
mutual TLS on its gRPC port, from clients and from the other nodes. Every
caller must hold a certificate signed by the authority in `--tls-ca`. The
three flags go together. Every node and every client of a cluster uses
them, or none does: plain text and TLS do not mix.

One private authority signs every certificate. A node's certificate must
name the host in that node's `--peers` entry. The other nodes check it,
and the node itself refuses to start without it. With OpenSSL 3:

```bash
mkdir -p ~/ferrumlog-certs && cd ~/ferrumlog-certs

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -days 365 -subj "/CN=ferrumlog-ca" -keyout ca.key -out ca.pem

issue() {    # issue <file name> <name in the certificate>
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
        -subj "/CN=$1" -addext "subjectAltName=$2" \
        -addext "extendedKeyUsage=serverAuth,clientAuth" \
        -keyout "$1.key" -out "$1.csr"
    openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key \
        -CAcreateserial -copy_extensions copy -days 365 -out "$1.pem"
}
issue node IP:127.0.0.1       # on real hosts: DNS:node1.example.com
issue desk DNS:desk.client    # one for each client
```

The laptop cluster with TLS on:

```bash
export FERRUMLOG_TLS_CA=$HOME/ferrumlog-certs/ca.pem
export FERRUMLOG_TLS_CERT=$HOME/ferrumlog-certs/node.pem
export FERRUMLOG_TLS_KEY=$HOME/ferrumlog-certs/node.key
./build.sh cluster
```

In a second terminal, `fl` with the client's certificate:

```bash
export FERRUMLOG_ENDPOINTS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
export FERRUMLOG_TLS_CA=$HOME/ferrumlog-certs/ca.pem
export FERRUMLOG_TLS_CERT=$HOME/ferrumlog-certs/desk.pem
export FERRUMLOG_TLS_KEY=$HOME/ferrumlog-certs/desk.key
fl status                 # the endpoints now start with https://
```

`fl`, `fl-bench` and `fl-tier archive` take the same three flags and
variables. A client whose certificate the cluster refuses is told so at
once, before anything is sent:

```text
$ fl produce quotes hello
error: TLS could not be set up with https://127.0.0.1:7003: received fatal alert: UnknownCA
```

A client with no TLS settings cannot tell why it fails. To it, every node
looks unreachable.

What to know:

- **Keep node and client names apart.** A node takes Raft messages only
  from a certificate that names the host of the member it claims to be.
  A client's certificate must not name a node's host. Members that share
  a host, like the laptop cluster on `127.0.0.1`, cannot be told apart
  this way.
- **There are no permissions.** Any certificate the authority signed can
  read and write every topic.
- **The metrics port stays plain HTTP.** `/metrics` and `/healthz` have
  no TLS and no authentication. Keep that port private.
- **Certificates are read at startup.** Restart a node to give it a new
  one.
- **Guard the keys.** `ca.key` signs new identities, so keep it off the
  nodes. In the Docker image, mount the three files, set the three
  variables, and make the node's key readable by uid 10001.

## Docker

```bash
./build.sh docker         # builds ferrumlog:local

docker run -d --name ferrumlog \
    -p 127.0.0.1:7001:7001 -p 127.0.0.1:9101:9101 \
    -v ferrumlog-data:/var/lib/ferrumlog \
    ferrumlog:local

docker exec ferrumlog fl status
docker stop ferrumlog     # sends SIGTERM, the node shuts down cleanly
```

The image runs as an unprivileged user with uid 10001. If you mount a host
directory instead of a named volume, give that user ownership of it first:
`sudo chown 10001 /path/to/data`.

Run with no arguments, the image is a single node. Anything after the
image name goes to `fl-server`, so a cluster member takes `--node-id` and
`--peers` as usual. `docker ps` shows the node as healthy once it is
serving. The check asks `/healthz`, so it needs the metrics port.

The `-p 127.0.0.1:...` form publishes the ports on loopback only. Drop the
`127.0.0.1:` prefix to reach the node from another machine, and only do that
behind a firewall that limits who can connect.

## The `fl` command

```text
fl topics                               list topics
fl create-topic <name>                  create a topic
fl produce <topic> [values...]          append records, or read lines from stdin
    --producer-id <id> --epoch <n>      write as a registered producer
    --sequence <n>                      sequence of the first request
fl init-producer <name>                 register a producer, print id and epoch
fl consume <topic>                      print records and stop at the end
    --from earliest|latest|<offset>     where to start (default earliest)
    --follow                            keep printing new records
    -n <count>                          stop after this many
fl status                               show every node
```

`fl` reads the node addresses from `--endpoints` or from
`FERRUMLOG_ENDPOINTS`, as a comma-separated list. Output from `consume` is
offset, key, and value separated by tabs, with `-` for a record that has no
key. For a cluster with [TLS](#tls) on, add `--tls-cert`, `--tls-key` and
`--tls-ca`, or set the `FERRUMLOG_TLS_*` variables.

To write records once however often the command is run, register a
producer and pass on what it prints:

```text
$ fl init-producer planck-audit
producer planck-audit: id 1, epoch 1
nothing written yet, every topic starts at sequence 0
$ fl produce audit "fill 1" --producer-id 1 --epoch 1 --sequence 0
sequence 0: wrote 1 record to audit, offsets 0 to 0
next sequence 1
$ fl produce audit "fill 1" --producer-id 1 --epoch 1 --sequence 0
sequence 0: 1 record was already in audit, offsets 0 to 0
next sequence 1
```

Only the last request to a topic can be sent again like this. An older
one is refused, not written a second time.

## Using the client library

```rust
use fl_client::{Client, ClientConfig, StartAt};
use fl_types::Record;

#[tokio::main]
async fn main() -> Result<(), fl_client::Error> {
    let client = Client::connect(ClientConfig::new(["127.0.0.1:7001"])).await?;

    client.create_topic("quotes").await?;
    let produced = client
        .produce("quotes", vec![Record::new("99.5").with_key("UST10Y")])
        .await?;
    println!("written at offset {}", produced.base_offset);

    let mut subscription = client.subscribe("quotes", StartAt::Earliest).await?;
    loop {
        let batch = subscription.next().await?;
        for consumed in batch.records {
            println!("{} {:?}", consumed.offset, consumed.record.value);
        }
    }
}
```

A producer writes each batch once. Give `send` the same batch again when
no node answered:

```rust
use fl_client::{Client, Error, ProducedOnce};
use fl_types::Record;

async fn audit(client: &Client) -> Result<ProducedOnce, Error> {
    let mut producer = client.producer("planck-audit").await?;
    let batch = vec![Record::new("fill 1")];
    loop {
        match producer.send("audit", batch.clone()).await {
            Err(Error::Unavailable { .. }) => continue,
            answer => return answer,
        }
    }
}
```

For a cluster with [TLS](#tls) on, give the config the client's
certificate before connecting:

```rust
use fl_client::{ClientConfig, TlsSettings};

fn config() -> Result<ClientConfig, fl_client::TlsError> {
    let mut config = ClientConfig::new(["node1.example.com:7001"]);
    config.tls = Some(TlsSettings::load(
        "desk.pem".as_ref(),
        "desk.key".as_ref(),
        "ca.pem".as_ref(),
    )?);
    Ok(config)
}
```

A refused certificate comes back as `Error::Tls`. Sending again does not
help until the certificate is fixed.

## Development

```bash
./build.sh check     # formatting, clippy with warnings as errors, all tests
./build.sh test      # tests only
./build.sh fmt       # format in place
./build.sh help      # everything else
```

CI runs `./build.sh check`'s steps on every push and pull request, then
builds the Docker image, starts it, writes and reads through it, and checks
that it stops cleanly.

Layout:

```text
crates/              the Rust workspace, one directory per crate
deploy/docker/       Dockerfile
.github/workflows/   CI
build.sh             build, check, run, demo, cluster, sim, bench
```

## Roadmap

- [x] Durable segmented log with crash recovery
- [x] Topics, offsets, produce, fetch, subscribe
- [x] gRPC server with group commit, metrics, graceful shutdown
- [x] Client library and CLI
- [x] Raft: leader election and log replication
- [x] Deterministic simulation testing of Raft
- [x] Raft transport, and the server running as a replicated cluster
- [ ] Raft snapshots, membership changes, and pre-vote
- [ ] Three-node cluster on AWS, provisioned with Terraform
- [x] Load generator
- [ ] Published throughput and latency numbers from real machines
- [x] Archiving sealed segments to S3, with verified restore
- [ ] True tiering: dropping local segments that are in S3
- [x] TLS and authentication
- [x] Idempotent producer, so retried writes cannot duplicate

