# Network benchmark

Interactive, in-memory experiments with the production DDM synchronization engine.

## Run

From the Go module directory:

```sh
/Users/user/sdk/go1.26.2/bin/go run ./cmd/network-benchmark --demo
```

Open <http://127.0.0.1:9080>. The demo starts six nodes in a ring, with two
addresses and 24 seeded blobs per node, and one message per second from node 1
to node 4. Omit `--demo` for an empty graph. Stop the process to discard its state.

Flags: `--listen 127.0.0.1:9080`, `--seed 1`, `--latency-ms 20`.
The listener requires a loopback address. Assets are embedded and work offline.

## Profiling

Start with contention sampling enabled:

```sh
/Users/user/sdk/go1.26.2/bin/go run ./cmd/network-benchmark --profile --latency-ms 1
```

Standard Go pprof endpoints are available at <http://127.0.0.1:9080/debug/pprof/>.
CPU, heap, goroutine and execution-trace capture are available on demand.
The `--profile` flag additionally samples blocking time at 1 ms and one in 100
mutex contention events. Sampling adds overhead; use the same settings when
comparing runs.

Capture a 30-second CPU profile and contention deltas while the simulation is
slow. Run these captures separately to limit profiling interference:

```sh
curl -o cpu.pprof 'http://127.0.0.1:9080/debug/pprof/profile?seconds=30'
curl -o mutex.pprof 'http://127.0.0.1:9080/debug/pprof/mutex?seconds=30'
curl -o block.pprof 'http://127.0.0.1:9080/debug/pprof/block?seconds=30'
curl -o heap.pprof 'http://127.0.0.1:9080/debug/pprof/heap'
curl -o goroutines.txt 'http://127.0.0.1:9080/debug/pprof/goroutine?debug=2'
/Users/user/sdk/go1.26.2/bin/go tool pprof -top cpu.pprof
/Users/user/sdk/go1.26.2/bin/go tool pprof -top mutex.pprof
/Users/user/sdk/go1.26.2/bin/go tool pprof -top block.pprof
```

CPU profiles identify computation and garbage-collection costs. Mutex profiles
attribute contention to lock holders; block profiles show where goroutines
wait. Goroutine stacks also expose ongoing channel waits and network calls.
Profiles cover all simulated nodes and the benchmark server in one process.

## Experiments

- Create nodes with an address count, target shard size, inclusive message-body
  size range in bytes, and inclusive TTL range in seconds.
- Seed each node with comma-separated `prefix:count` pairs, such as
  `ab:1000, f0:500`. An empty prefix (`:100`) samples the entire stream space.
  Seeds have random bodies and no recipient. Counts describe the initial load;
  normal replication and expiry subsequently change the inventory.
- In MCP or HTTP, set `address_prefix_seed_count` to preload that many blobs
  for each distinct first hexadecimal nibble of the generated address streams.
  Shared address prefixes are seeded once per node.
- Connect nodes using the form, or select a graph node and Shift-click another.
  Up to 10,000 nodes are supported. Links are bidirectional. A local Canvas
  renderer groups nodes with a force-directed layout. Counter updates preserve
  positions; topology changes restart the layout. Graphs with fewer than 100 nodes
  use exact repulsion and settle for up to 500 ticks or 12 seconds. Larger graphs
  use approximate repulsion and stop after at most 180 ticks or 6 seconds. Links have static activity colors and no animation.
  Drag the background to pan and scroll to zoom. Fit graph frames all nodes;
  Reset layout releases dragged nodes and runs the layout again. Dragged nodes
  stay pinned until reset. Labels appear when zoomed in.
  Use Connect to another node in the node inspector, then click its destination,
  to create a link. Escape cancels connection creation. Click a link to inspect
  its counters or disconnect it. The connection table shows 100 links per page.
  Hover nodes for counters and coverage. Address labels begin with the first
  two stream-ID bytes in hexadecimal.
- Send once or create a recurring job targeting any generated address. Jobs
  use the sender's size and TTL ranges. Stop jobs independently. Deleting either
  endpoint removes its associated jobs.
- Adjust the common RPC latency while running. A latency change applies to calls
  started afterwards. Cutting a link or deleting a node cancels waiting RPCs.
- Select a node to inspect its addresses, coverage, first-byte prefix histogram
  and counters. The connection table exposes RPC method counts in tooltips.

## Simulation boundaries

Each node owns a real `syncengine.Worker`, `ShardPolicy`, message-index tree,
map-backed `syncengine.Storage` and a custom `model.Transport`. Neighbor-only
shard discovery preserves the configured topology and network partitions.
The production source selection, outgoing replication and tree reconciliation
algorithms run unchanged. The worker supports explicit peer removal and reports read purpose and import
provenance through request contexts. One sync pass per peer runs at a time.

Each in-memory RPC waits one configured round trip, independent of its method
and payload size. Calls wait concurrently; their local execution is serialized
against topology mutations. The measured duration includes host scheduling and
handler execution. This model has unlimited link bandwidth and no packet loss.

The engine retains its real timers: normal sync runs every 5 seconds, outgoing
replica retries every 30 seconds, and shard expansion reassessment every 10
minutes. TTL uses `uint32` Unix seconds. These timers and second-boundary rounding
matter for short-lived messages. Workload scheduling has 10 ms resolution; an
overloaded host skips missed intervals rather than generating catch-up bursts.

Generated envelopes use normal protocol encoding and IDs. Both proof components
must be entirely zero; a nonzero byte is invalid. This validator exists only in
the benchmark command. Production PoW verification remains unchanged. Message
bodies are random bytes with an additional 8-byte unique nonce; configured sizes
exclude that nonce and the CBOR envelope. Addresses have valid protocol encoding
and synthetic public keys. Encryption, signatures and ACK generation are omitted.

The manager tracks message identity and its exact destination. First successful
import at the recipient records receipt and delivery, and updates the sender's
delivery counter through an observation channel. Delivery measures recipient
arrival; it does not measure a protocol ACK round trip. Seed blobs and relay
imports do not count as received messages. Self-addressed messages arrive locally.

A fixed seed reproduces generated workload data for the same command sequence.
Wall-clock timestamps, goroutine scheduling, source selection and the shard
policy's random anchor mean complete execution traces are nondeterministic.
All simulation state lives in memory. Logs go to stderr.

## Statistics

| Counter | Meaning |
| --- | --- |
| `blobs`, `bytes` | Live retained blobs and serialized envelope bytes on a node |
| `sent_blobs`, `received_blobs` | Blob payloads crossing a link, including duplicates and sampling reads |
| `push_duplicates` | Push payloads already retained or previously observed during their lifetime |
| `repeated_responses` | GetSyncBlobs response payloads already retained or previously observed |
| `new_imports` | Successful inserts of imported blobs, excluding initial seeds and local publications |
| `duplicates` | Sum of duplicate Push and repeated responses, retained in the JSON API |
| `sent_messages` | Successfully published workload messages on the sender |
| `received_messages` | Unique workload messages imported at their destination |
| `delivered_messages` | Sender's messages observed at their destination |
| `failed_messages` | Local workload publication failures |
| `calls`, `errors`, `in_flight` | Per-link started, failed and pending RPC calls |
| `methods` | Per-link call counts grouped by RPC method |
| `bytes` on a link | Request IDs and serialized response/push payload bytes; excludes framing |
| `mean_rpc_ms` | Mean wall-clock duration of completed calls, including failures |
| `mean_delivery_ms` | Mean publication-to-recipient latency over successful deliveries |

Click a graph edge or its name in the connection table to inspect both payload
directions independently. `known_requests` counts requested IDs already stored
at request start, before simulated latency; its sync/sample/replica breakdown
identifies why known data was requested. Response counters are classified by
`sync_reads`, `samples`, and `probes`. Unspecified direct API requests only
contribute to total responses. A repeated response with no known-at-start request
can result from concurrent transfers completing during the RPC delay. Successful imports are counted per node.

Each node keeps an arrival journal to recognize repeated transfers, including
sampled blobs that were never imported. Expired journal entries are removed
once per minute under the individual node's lock. The node list is captured
under the manager lock before scanning journals. Journal cleanup does not
control blob expiry or delivery tracking.

Node and link counters cover their current lifetime. Recreating a link resets its
counters. Global sent/delivered counts and mean delivery time cover the manager's
lifetime, including deleted nodes. Pending messages are forgotten after expiry or
endpoint deletion. The most recent 200 deliveries are retained for display.

## MCP and HTTP control

The same executable serves MCP over stdio and forwards commands to an existing
HTTP instance:

```sh
/Users/user/sdk/go1.26.2/bin/go run ./cmd/network-benchmark --mcp --url http://127.0.0.1:9080
```

The repository launcher resolves the Go module directory. `DDM_GO` overrides the
Go executable used by the launcher:

```sh
codex mcp add network-benchmark -- /Users/user/prog/ddm/go/cmd/network-benchmark/mcp.sh
```

MCP negotiates protocol version `2025-11-25` and exposes `snapshot`, `create_node`,
`delete_node`, `connect`, `set_latency`, `send_message`, `add_job`, and `delete_job`.
Tool schemas are returned by `tools/list`. stdout contains JSON-RPC only.
See the [MCP lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle)
and [Codex MCP configuration](https://learn.chatgpt.com/docs/extend/mcp).

HTTP provides `GET /api/state`, `GET /api/events` (SSE, every 500 ms), and
`POST /api/command`. HTTP and MCP share the command dispatcher and validators.
Example request body:

```json
{
  "name": "create_node",
  "arguments": {
    "name": "Relay alpha",
    "addresses": 3,
    "target_leaves": 10000,
    "seeds": [{"prefix": "ab", "count": 1000}],
    "size": {"min": 64, "max": 4096},
    "ttl": {"min": 120, "max": 600}
  }
}
```

Use returned node IDs in `connect` (`a`, `b`, `enabled`) and `snapshot` addresses
in `add_job` (`from`, `to`, `every_ms`). `send_message` takes `from` and `to`.

## Verification

```sh
/Users/user/sdk/go1.26.2/bin/go test -short -race ./cmd/network-benchmark ./pkg/syncengine
node --test cmd/network-benchmark/topology_test.cjs
```

Tests use virtual time around the real engine and cover multihop propagation,
partitions, reconnection, TTL, duplicate delivery, RPC latency/cancellation,
workload removal, zero-proof validation, HTTP assets and the MCP lifecycle.
