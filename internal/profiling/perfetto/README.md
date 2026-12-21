# Native OnCPU records

This package encodes short OnCPU captures as Perfetto trace packets.
The [profiler CLI](../../../docs/reference/profiler-cli_en.md#native-on-cpu-recordings)
can publish the recording alongside its regular in-memory aggregation.

The producer gives `oncpu.NewEncoder` an `io.Writer` and a fixed sampling rate.
Call `WriteBatch` synchronously before releasing each batch, including a final
batch containing only collection losses. `Finish` takes the actual capture
bounds, task, host and boot IDs, and any clock readings. The caller owns the
writer and must discard incomplete output after an error.

A reader calls `perfetto.DecodeOnCPU` on a complete, size-bounded record after
verifying delivery integrity. It returns hits in delivery order. Filter on
`KernelObservedNS` using a half-open interval and use `WeightNS` for CPU time.
Frames can be shared within a batch. Treat them as immutable.

## Huatuo OnCPU v1

- Each nonempty batch resets the incremental state of sequence 1 and defines
  its own task, CPU, frame and callstack IDs. Frames run from root to leaf,
  with native user frames followed by kernel frames. A kind-zero
  `[stack unavailable]` marker preserves the weight of an unresolved stack in
  Trace Processor. The Huatuo reader returns empty frame lists for this marker.
- `ProcessTree.Thread` precedes a thread's first hit in a batch and any hit
  with a changed name. Resolve names in packet order before sorting hits.
  Joining the SQL thread table alone can lose historical names. Thread names
  must be valid UTF-8.
- `StackSample` stores both the estimated CPU time in nanoseconds and the
  original count as a follower counter. Use integer arithmetic for
  `count * floor(1e9 / frequencyHz)`. A sampling point does not establish
  how long the sampled activity lasted.
- File time equals the kernel monotonic reading. Clock snapshots pair these
  clocks and include a realtime midpoint when the two surrounding realtime
  reads are ordered. Both raw readings are retained, including backwards
  steps. Missing snapshots leave the local timeline usable.
- A final `TraceAttributes` packet identifies `huatuo.oncpu.v1`, the capture
  and its coverage, frequency, hit count and collection losses. The loss
  total is a decimal string to preserve the full unsigned range. It cannot
  be attributed to an arbitrary subrange. This footer does not replace a
  transport checksum or a publication acknowledgement.

The private [schema](internal/tracepb/trace.proto) projects the fields used
from [Perfetto v59.1](https://github.com/google/perfetto/tree/v59.1/protos/perfetto).
It includes instructions for regenerating the Go bindings. The reader only
accepts this producer's layout. Check compatibility independently with
Trace Processor when changing the projection or packet layout.

The provider tests named `TestNativeOnCPUPerfetto*` check selection, stack
ownership, clocks, losses and failures. Compare `BenchmarkNativeOnCPUHandoff`
with `BenchmarkNativeOnCPUPerfetto` using the same batch size and Go version.

## Agent delivery

An optional [Elasticsearch recording index](../../../docs/configuration/huatuo-bamai-configuration_en.md#61-elasticsearchopensearch)
enables the Toolstream receiver in `huatuo-bamai`. The profiler sends only
windows unless explicitly invoked with `--with-recording`.

The native collector bounds capture time immediately before the first attach
attempt and after detach. Each CPU may be active for a shorter interval.
The recording includes the hostname visible to the profiler, Linux boot ID,
and realtime readings bracketing monotonic time at both ends and once per
second when available. Hostnames alone do not uniquely identify hosts.

The two consumers share immutable batches, including final hits and loss
reports. Each queue holds up to 32 batches of at most 256 hits and 1 MiB
of accounted text each. If the next batch cannot fit, that output stops
and cannot commit. A collection or cleanup failure stops both commits.
Following a clean stop both consumers drain and commit independently within
the shared finalization timeout. Summary-only tasks retain blocking delivery.

1. Connect to `profiling_recording_service` with tool `profiler`, business
   version `1` and the platform task's canonical UUID. Use a separate
   connection for JSON windows, even when both results share the task ID.
2. Send the encoded bytes with `Client.SendBytes` in frames of 1 to 65,536
   bytes. After `Finish`, use `Client.Send` with both `End` and `Commit` to
   send a JSON `profiling.RecordingCommit`. Its `total_bytes` and lowercase
   hex `sha256` cover all body frames including the footer. A capture with
   only reported losses still has a body.
3. The Agent creates blocks at `<uuid>:native.oncpu:1:block:<n>` starting
   at zero. Each block holds 1 MiB before Base64 encoding except for a
   possible short tail. On successful verification the Agent creates
   `<uuid>:native.oncpu:1:published` with the block count, byte count and
   digest, then acknowledges the commit. A duplicate ID requires matching
   stored content. A missing acknowledgement leaves publication uncertain.
4. Use `store.NewRecordingStore` and `ReadOnCPU` to retrieve the publication
   and its blocks by ID. No summary or index refresh is required. Abandoned
   blocks without a publication are unreadable through this API. Plan for
   their retention separately. The store verifies the bytes. Consumers
   still need to decode the capture and check the embedded task identity.

Run the [integration test](../../../integration/testdata/oncpu_recording/recording_test.go)
in an isolated Linux CI runner with a disposable Elasticsearch node, an
unused default Toolstream socket and the privileges needed by the Agent.
Build the test binary explicitly for `./integration/testdata/oncpu_recording`
and run it from the repository root with `HUATUO_TEST_AGENT` set to the
absolute Agent binary path and `HUATUO_TEST_ES` set to the node URL.
The test creates and removes its own indices on a node without authentication.

The [result access test](../../../integration/testdata/oncpu_recording/access_test.go)
seeds SQLite Jobs with controlled Node outcomes, sends synthetic results through
the real Agent, then reads them via the authenticated Apiserver HTTP routes
after the Agent exits. It blocks reads on each index separately and checks
missing, malformed and mismatched recordings. See the
[API reference](../../../docs/reference/profiling-api_en.md#independent-dual-output-reads)
for access rules. The public creation API does not yet request dual output.

Set `HUATUO_TEST_PROFILER` to the absolute profiler binary path to include
live BPF captures. Install the corresponding BPF objects and provide the
`yes` workload. The test checks the default command, both publications,
and writes blocked on each index in turn. It compares the total weight for
each stack, PID, CPU and command across all pprof windows with the decoded
hits. Window boundaries depend on processing time. Use the recorded
monotonic timestamps for selections.
