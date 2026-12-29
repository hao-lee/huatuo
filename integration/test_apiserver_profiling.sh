#!/usr/bin/env bash
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
# Verify task limits, failure responses and sample-label queries through live services.
set -euo pipefail

source "${ROOT_DIR}/integration/lib_apiserver.sh"
source "${ROOT_DIR}/integration/lib_apiserver_query.sh"
require_commands python3

assert_sample_label_filters() {
	local job_id=$1 profile_type=process_cpu:cpu:nanoseconds:cpu:nanoseconds
	local selector request_json pid total filtered_total expression
	local result="${HUATUO_BAMAI_TEST_TMPDIR}/sample-labels.json"
	selector=$(jq -nr --arg id "$job_id" --arg type "$profile_type" '
		"{scope=\"host\",task_id=" + ($id|tojson) + ",__profile_type__=" + ($type|tojson) + "}"')
	request_json=$(jq -nc --arg selector "$selector" '{matchers:[$selector],end:"4102444800000"}')
	assert_profile_query "$APISERVER_ADDR" "$API_TOKEN" LabelNames "$request_json" "$result"
	for expression in pid comm cpu; do
		assert_eq "$(jq --arg name "$expression" '.names | index($name) != null' "$result")" \
			true "sample label $expression" || fatal "sample label $expression is missing"
	done
	request_json=$(jq -nc --arg selector "$selector" '{name:"pid",matchers:[$selector],end:"4102444800000"}')
	assert_profile_query "$APISERVER_ADDR" "$API_TOKEN" LabelValues "$request_json" "$result"
	pid=$(jq -r '.names[0] // empty' "$result")
	assert_eq "$(jq '.names | length > 0' "$result")" true "sample PID values" || fatal "PID label has no values"
	total=$(jq -er '.flamegraph.total' "${HUATUO_BAMAI_TEST_TMPDIR}/flamegraph-${job_id}.json")
	for expression in "pid=\"${pid}\"" 'future_label="unrecorded"'; do
		request_json=$(jq -nc --arg type "$profile_type" --arg id "$job_id" --arg filter "$expression" '
			{profileTypeID:$type,labelSelector:("{scope=\"host\",task_id="+($id|tojson)+","+$filter+"}"),end:"4102444800000"}')
		assert_profile_query "$APISERVER_ADDR" "$API_TOKEN" SelectMergeStacktraces "$request_json" "$result"
		filtered_total=$(jq -er '.flamegraph.total' "$result")
		assert_eq "$(jq -n --argjson total "$total" --argjson filtered "$filtered_total" \
			'$filtered >= 0 and $filtered <= $total')" true "filtered sample weight" \
			|| fatal "filtered weight exceeds the unfiltered weight"
		if [[ $expression == future_label=* ]]; then
			assert_eq "$filtered_total" 0 "unknown sample label" || fatal "unknown label matched samples"
		else
			assert_eq "$(jq --argjson total "$filtered_total" -n '$total > 0')" true "selected PID sample weight" || fatal "selected PID has no samples"
		fi
	done
}

# Direct ES writes bypass SaveSync. CPU samples without timestamps use the
# upload time for both bounds, including when a test moves a window in time.
untimed_cpu_window() {
	jq -c --arg upload "$1" '.[0] |
	    .uploaded_timestamp=$upload | .observed_timestamp=$upload | .started_timestamp=$upload |
	    .profile_data.first_ms=($upload | fromdateiso8601 * 1000) |
	    .profile_data.last_ms=.profile_data.first_ms' \
		"$ROOT_DIR/integration/testdata/test_apiserver_profile_samples.json"
}

assert_raw_profile_page_bytes() {
	local completed=$1 index=$2
	local -a CURL_TIMEOUT=(--connect-timeout 2 --max-time 60)
	local i large_profile="${HUATUO_BAMAI_TEST_TMPDIR}/large-window.json" merge_request
	untimed_cpu_window "2099-02-01T00:00:00Z" |
		untimed_cpu_window "2099-12-01T00:00:00Z" |
		jq -c --arg task "$completed" 'range(1;4) as $i | {index:{}}, (
		    .task_id=(if $i==3 then "other-task" else $task end) |
		    .id=("window-"+($i|tostring)) | .tracer_id=.id)' > "$fixtures"
	storage_request "$response" -X POST -H 'Content-Type: application/x-ndjson' --data-binary "@$fixtures" \
		"$STORAGE_ADDR/$index/_bulk?refresh=true" || fatal "cannot seed independent windows"
	jq -e '.errors==false' "$response" > /dev/null || fatal "window fixture was rejected"
	request GET "/v1/profiling/$completed/raw?limit=2" 200
	jq -e '[.data.items[].tracer_id]==["window-1","window-2"]' "$RESPONSE" > /dev/null || fatal "task windows are missing or out of order"
	for selector in "task_id=\"$completed\"" 'tracer_id="window-1"'; do
		body=$(jq -nc --arg selector "$selector" '{profileTypeID:"process_cpu:cpu:nanoseconds:cpu:nanoseconds",
		    labelSelector:("{scope=\"host\","+ $selector +"}"), start:"4097088000000",end:"4102444800000"}')
		assert_profile_query "$APISERVER_ADDR" "$API_TOKEN" SelectMergeStacktraces "$body" "$response"
		local weight=14
		if [[ $selector == tracer_id=* ]]; then weight=7; fi
		jq -e --arg weight "$weight" '.flamegraph.total==$weight' "$response" > /dev/null || fatal "wrong sample total for $selector"
	done
	pass

	CURRENT_CASE=damaged-profile-lookahead
	window=$(jq -nc --arg task "$completed" '{task_id:$task,tracer_type:"profiling",tracer_id:"damaged",
	    uploaded_timestamp:"2099-11-01T00:00:00Z"}')
	storage_request "$response" -X POST -H 'Content-Type: application/json' --data-binary "$window" \
		"$STORAGE_ADDR/$index/_doc?refresh=true" || fatal "cannot seed damaged window"
	request GET "/v1/profiling/$completed/raw?limit=2" 200
	jq -e '.data.has_more and (.data.items|length)==2' "$RESPONSE" > /dev/null || fatal "damaged probe affected profile page"
	request GET "/v1/profiling/$completed/raw?limit=1&offset=2" 503
	pass

	CURRENT_CASE=unknown-without-publication
	storage_request "$response" -X DELETE "$STORAGE_ADDR/$index/_doc/profiling-publication:$completed?refresh=true" \
		|| fatal "cannot remove test task publication"
	request GET "/v1/profiling/$completed/raw" 404
	assert_error_code result_not_found
	pass
}

CURRENT_CASE=stack-startup
start_test_storage
start_node
start_server
continuous_profiling_start_native_cpu_fixture TARGET_PID "${ROOT_DIR}/integration/testdata/test_profiling_workload.c"
functional_cases
assert_no_runtime_panics || fatal "service runtime log validation failed"
cat "$SUMMARY"
