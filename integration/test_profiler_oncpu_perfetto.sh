#!/usr/bin/env bash

# Copyright 2026 The HuaTuo Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

source "${ROOT_DIR}/integration/lib.sh"
source "${ROOT_DIR}/integration/lib_profiler.sh"

require_native_pid_profiling
require_readable /sys/kernel/btf/vmlinux
require_readable /proc/sys/kernel/perf_event_paranoid
require_commands curl sha256sum
(($(< /proc/sys/kernel/perf_event_paranoid) <= 2)) || skip "perf_event_paranoid blocks native profiling"

case $(uname -m) in
x86_64)
	perfetto_arch=linux-amd64
	perfetto_sha256=2434129a3af4dc9e2034a476f7b76447b490975213e301769310d3bd0d5d6458
	;;
aarch64)
	perfetto_arch=linux-arm64
	perfetto_sha256=a08e4836171c87be3ba5834eef3489aa8803476d35f292ed7feaccae252747d0
	;;
*) skip "Perfetto test requires x86_64 or aarch64" ;;
esac

bpf_tool_setup profiler native_oncpu_profiler profiler-perfetto
readonly processor="${TOOL_WORK_DIR}/trace_processor_shell"
readonly workload="${TOOL_WORK_DIR}/workload"
readonly workload_log="${TOOL_WORK_DIR}/workload.log"
readonly trace="${TOOL_WORK_DIR}/oncpu.pftrace"
readonly query="${TOOL_WORK_DIR}/timeline.sql"
readonly results="${TOOL_WORK_DIR}/timeline.csv"

# Pin the reader so a change in external trace handling cannot silently change the assertion.
curl --fail --silent --show-error --location --retry 3 --connect-timeout 10 --max-time 60 \
	"https://commondatastorage.googleapis.com/perfetto-luci-artifacts/v59.1/${perfetto_arch}/trace_processor_shell" \
	-o "${processor}" || fatal "cannot download Perfetto trace processor v59.1"
printf '%s  %s\n' "${perfetto_sha256}" "${processor}" | sha256sum --check --status \
	|| fatal "unexpected Perfetto trace processor checksum"
chmod u+x "${processor}"

fixture_pid=""
profiler_pid=""
cleanup() {
	stop_by_pid "${profiler_pid}"
	stop_by_pid "${fixture_pid}"
}
trap cleanup EXIT

compile_user_fixture "${ROOT_DIR}/integration/testdata/test_profiler_oncpu_timeline.user.c" "${workload}"
"${workload}" > "${workload_log}" &
fixture_pid=$!
wait_until 10 0.1 grep -Fxq ready "${workload_log}" || fatal "timeline workload did not become ready"

"${TOOL_BIN}" --type cpu --language c --pid "${fixture_pid}" --duration 10 --freq 99 \
	--log-level info --output-format perfetto --output-path "${trace}" > "${TOOL_OUT}" 2> "${TOOL_ERR}" &
profiler_pid=$!
wait_until 10 0.1 profiler_read_loop_started "${TOOL_OUT}" \
	|| fatal "profiler did not become ready: $(cat "${TOOL_OUT}" "${TOOL_ERR}")"
kill -USR1 "${fixture_pid}"
wait_until 8 0.1 grep -Fxq done "${workload_log}" || fatal "timeline workload did not finish its A/B/A phases"
kill -INT "${profiler_pid}"
wait "${profiler_pid}" || fatal "Perfetto capture failed: $(cat "${TOOL_OUT}" "${TOOL_ERR}")"
profiler_pid=""
[[ -s ${trace} ]] || fatal "profiler did not publish a Perfetto trace"

phase_rows=()
for phase in A1 B A2; do
	read -r start end < <(awk -v phase="${phase}" '$1 == phase { print $2, $3 }' "${workload_log}") \
		|| fatal "missing timestamps for workload phase ${phase}"
	[[ ${start} =~ ^[1-9][0-9]*$ && ${end} =~ ^[1-9][0-9]*$ ]] || fatal "invalid workload timestamps for ${phase}"
	symbol=phase_a
	[[ ${phase} != B ]] || symbol=phase_b
	# Leave a margin around the runtime's transition between phases.
	phase_rows+=("('${phase}', $((start + 50000000)), $((end - 50000000)), '${symbol}')")
done
printf -v expected_rows '%s,' "${phase_rows[@]}"

cat > "${query}" << SQL
INCLUDE PERFETTO MODULE stacks.cpu_profiling;
WITH RECURSIVE
  expected_phase(phase, start_ns, end_ns, symbol) AS (VALUES ${expected_rows%,}),
  frames(phase, symbol, sample_id, callsite_id) AS (
    SELECT e.phase, e.symbol, s.id, s.callsite_id
    FROM expected_phase e JOIN cpu_profiling_samples s
      ON s.ts BETWEEN e.start_ns AND e.end_ns
    WHERE s.tid = ${fixture_pid} AND s.cpu IS NOT NULL AND s.source = 'huatuo.oncpu'
    UNION ALL
    SELECT f.phase, f.symbol, f.sample_id, c.parent_id
    FROM frames f JOIN stack_profile_callsite c ON c.id = f.callsite_id
    WHERE c.parent_id IS NOT NULL
  ),
  counts AS (
    SELECT f.phase,
      COUNT(DISTINCT CASE WHEN name = f.symbol THEN f.sample_id END) AS expected,
      COUNT(DISTINCT CASE WHEN name != f.symbol THEN f.sample_id END) AS unexpected
    FROM frames f
    JOIN stack_profile_callsite c ON c.id = f.callsite_id
    JOIN stack_profile_frame frame ON frame.id = c.frame_id
    WHERE frame.name IN ('phase_a', 'phase_b')
    GROUP BY f.phase
  )
SELECT p.phase, COALESCE(c.expected, 0) AS expected, COALESCE(c.unexpected, 0) AS unexpected
FROM expected_phase p LEFT JOIN counts c ON c.phase = p.phase;

SELECT 'metadata' AS check_name, COUNT(*) AS matches FROM metadata
WHERE (name = 'trace_attribute.huatuo.requested_frequency_hz' AND int_value = 99)
   OR (name = 'trace_attribute.huatuo.target_sample_interval_ns' AND int_value = 10101010)
   OR (name = 'trace_attribute.huatuo.samples' AND int_value > 0)
   OR (name = 'trace_attribute.huatuo.reported_lost_samples' AND int_value >= 0);
SQL

"${processor}" query --format csv --quiet --query-file "${query}" "${trace}" > "${results}" \
	|| fatal "Perfetto could not read native timeline"
for phase in A1 B A2; do
	grep -Exq "\"${phase}\",[1-9][0-9]*,0" "${results}" \
		|| fatal "expected only ${phase} stacks in its time range: $(< "${results}")"
done
grep -Fxq '"metadata",4' "${results}" || fatal "missing sample metadata: $(< "${results}")"
log_info "Perfetto verified the native A/B/A sampling timeline: $(tr '\n' ' ' < "${results}")"
