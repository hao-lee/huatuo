# Native OnCPU records

This package encodes short OnCPU captures as Perfetto trace packets. It has no
command-line entry point. The existing profiler still aggregates in memory and
exports windows as before.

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
