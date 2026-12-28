# Native OnCPU selection prototype

For a fresh deployment, create the main Elasticsearch index with
[these mappings](oncpu-ms.json) before starting the Agent. The pprof payload
remains in the document source. Only its envelope needs indexing.

Use the usual native CPU task and select its ID in Continuous Profiling.
Remote native OnCPU keeps the Unix millisecond of each hit in a private
`__ts_ms` numeric label and caps the configured aggregation interval at one
second. Drag on the windows chart to select hits from the start millisecond
(inclusive) to the end millisecond (exclusive). The chart still counts uploads
and drops, so a narrow selection can contain CPU samples without any uploads.
Reload the dashboard over the task's upload range to refresh the task list.
The sampling frequency limits how much detail a narrow range can reveal.
