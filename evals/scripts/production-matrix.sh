#!/usr/bin/env bash
# Run from evals/ with a fresh database pair for each combination.
set -euo pipefail
services=(frontend history matching worker)
registered=()
unported=()
manual=()
for service in "${services[@]}"; do
  if grep -Fxq "$service" "$RESULTS/registered.txt"; then
    registered+=("$service")
    implementation=rust
  else
    unported+=("$service")
    implementation=go
  fi
  selection=${!service:-auto}
  if [[ "$selection" != auto ]]; then implementation=$selection; fi
  if [[ "$implementation" == rust ]]; then manual+=("$service"); fi
done
(IFS=,; echo "unported=${unported[*]}") >> "$GITHUB_OUTPUT"

verify_processes() {
  local label=$1 service expected binary
  shift
  echo "### $label" >> "$GITHUB_STEP_SUMMARY"
  for service in "${services[@]}"; do
    expected=go
    binary=$GO_SERVER
    if [[ " $* " == *" $service "* ]]; then
      expected=rust
      binary=$RUST_SERVER
    fi
    jq -er --arg service "$service" --arg impl "$expected" --arg exe "$(realpath "$binary")" '
      .services[$service] | select(.impl == $impl and .pid > 0 and .executable == $exe)
      | "- \($service) \(.impl) PID \(.pid) \(.executable)"
    ' "$RESULTS/$label.json" >> "$GITHUB_STEP_SUMMARY"
  done
}

run_flags=()
run_candidate() {
  local label=$1 service
  shift
  export DBNAME="temporal_$label" VISIBILITY_DBNAME="temporal_visibility_$label"
  bash scripts/setup-evals.sh "$DBNAME" "$VISIBILITY_DBNAME"
  for service in "${services[@]}"; do export "${service^^}_IMPL=go"; done
  for service in "$@"; do export "${service^^}_IMPL=rust"; done
  local status=0
  ../bin/evals run "${run_flags[@]}" -label "$label" -iterations "$ITERATIONS" \
    -out "$RESULTS/$label.json" -logs "$RESULTS/$label-logs" || status=$?
  if ((status != 0)); then
    if [[ ${SCHEDULER_MATCHING_PAIR:-} == true ]]; then verify_processes "$label" "$@"; fi
    return "$status"
  fi
  verify_processes "$label" "$@"
  ../bin/evals compare "$RESULTS/baseline.json" "$RESULTS/$label.json" | tee -a "$GITHUB_STEP_SUMMARY"
}

# One lane of evals-matrix.yml: the baseline and at most one combination of Rust services.
if [[ ${1:-} == lane ]]; then
  label=$2
  shift 2
  # The lanes are a fixed list. If the registry changes, change them too, or combinations go untested.
  if [[ "${registered[*]}" != "frontend history matching" ]]; then
    echo "::error::The server registers '${registered[*]}'. Update the lanes in evals-matrix.yml."
    exit 1
  fi
  [[ ! "$GO_SERVER" -ef "$RUST_SERVER" ]] || { echo "Go and Rust binaries are identical"; exit 1; }
  verify_processes baseline
  if (($# > 0)); then run_candidate "$label" "$@"; fi
  exit 0
fi

# This mode only runs after the production guard and all Go Worker controls.
# Each invocation has a fresh pair of databases and fails independently.
if [[ ${1:-} == isolated-worker ]]; then
  shift
  control=$1
  shift
  label="worker_$control"
  run_flags=(-isolated-worker)
  run_candidate "$label" worker "$@"
  jq -er '.services.worker | select(.impl == "rust" and .replacement_pid > 0 and .replacement_pid != .pid)
    | select(.batch_owner | startswith("temporal-system@rust-worker-"))
    | "- Replacement PID \(.replacement_pid), batch owner \(.batch_owner)"' "$RESULTS/$label.json" >> "$GITHUB_STEP_SUMMARY"
  ../bin/evals compare "$RESULTS/$control.json" "$RESULTS/$label.json" >> "$GITHUB_STEP_SUMMARY"
  exit 0
fi

if [[ ${1:-} == application-worker ]]; then
  export APPLICATION_IMPL=go
  run_candidate app_go frontend history matching worker
  export APPLICATION_IMPL=rust
  run_candidate app_rust frontend history matching worker
  ../bin/evals compare "$RESULTS/app_go.json" "$RESULTS/app_rust.json" >> "$GITHUB_STEP_SUMMARY"
  jq -er --arg exe "$(realpath "$RUST_APPLICATION")" '.application_worker | select(.pid > 0 and .executable == $exe and .workflow_tasks > 0 and .activity_tasks > 0) | "- Verified \(.identity) at \(.executable), \(.workflow_tasks) workflow tasks and \(.activity_tasks) activity tasks"' "$RESULTS/app_rust.json" >> "$GITHUB_STEP_SUMMARY"
  export APPLICATION_DRIVER=rust
  # One bit per service in the order declared above. Preserve the original all-Rust label.
  for ((mask=15; mask>=0; mask--)); do
    swaps=()
    for i in "${!services[@]}"; do
      if ((mask & (1 << i))); then swaps+=("${services[i]}"); fi
    done
    label=app_rust_driver_$mask
    if ((mask == 15)); then label=app_rust_driver; fi
    run_candidate "$label" "${swaps[@]}"
    ../bin/evals compare "$RESULTS/app_rust.json" "$RESULTS/$label.json" >> "$GITHUB_STEP_SUMMARY"
    jq -er --arg exe "$(realpath "$RUST_APPLICATION")" '
      select(([.services[].pid, .application_driver.pid, .application_worker.pid] | unique | length) == 6)
      | select(.application_driver.executable == $exe and .application_worker.executable == $exe)
      | "- Verified \(.application_driver.identity) with \(.application_worker.identity), \(.application_driver.runs) workflow starts and \(.application_driver.signals) signals",
        (.application_driver.visibility | "- Visibility totals in microseconds: \(.sleep_us) poll sleep, \(.rpc_us) across \(.calls) list/count calls, \(.throttles) throttles")
    ' "$RESULTS/$label.json" >> "$GITHUB_STEP_SUMMARY"
  done
  exit 0
fi

verify_processes baseline
if [[ ${EVALS_SCENARIO:-} == matching_hosts && ${MATCHING_DISPATCH_RAW:-} == legacy ]]; then
  for mode in legacy bytes; do
    export MATCHING_DISPATCH_RAW="$mode" MATCHING_PEER=go
    control=baseline
    if [[ $mode == bytes ]]; then
      control=go_go_bytes
      run_candidate "$control"
    fi
    run_candidate "rust_go_$mode" matching
    export MATCHING_PEER=rust
    run_candidate "go_rust_$mode"
    run_candidate "rust_rust_$mode" matching
    for pair in rust_go go_rust rust_rust; do
      ../bin/evals compare "$RESULTS/$control.json" "$RESULTS/${pair}_$mode.json" >> "$GITHUB_STEP_SUMMARY"
    done
  done
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == matching_dispatch && ${MATCHING_DISPATCH_RAW:-} == legacy ]]; then
  failed=0
  bash "$0" lane rust_matching matching || failed=1
  export MATCHING_DISPATCH_RAW=bytes
  run_candidate go_bytes
  bash "$0" lane rust_bytes matching || failed=1
  if ((failed == 0)); then
    ../bin/evals compare "$RESULTS/go_bytes.json" "$RESULTS/rust_bytes.json" >> "$GITHUB_STEP_SUMMARY"
  fi
  exit "$failed"
fi
if [[ ${EVALS_SCENARIO:-} == matching_query && ${MATCHING_QUERY_PAGES:-} == true &&
      ${frontend:-auto} == rust && ${history:-auto} == rust && ${matching:-auto} == rust && ${worker:-auto} == go ]]; then
  # Isolate each continuation service before testing the complete path. Run
  # each lane in its own shell so a failing arm keeps its strict error checks.
  failed=0
  bash "$0" lane rust_frontend_matching frontend matching || failed=1
  bash "$0" lane rust_history_matching history matching || failed=1
  bash "$0" lane rust_together frontend history matching || failed=1
  exit "$failed"
fi
if [[ ${SCHEDULER_MATCHING_PAIR:-} == true ]]; then
  [[ $EVALS_SCENARIO == scheduler_to_workflow_drain && $SCHEDULER_LONG_OUTAGE == true ]]
  run_candidate rust_matching matching
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == history_eager_lost_combined ]]; then
  run_candidate rust_history history
  for label in baseline rust_history; do
    jq -e '.status == "passed" and
      (.scenarios | map(.name)) == ["history_eager_lost", "history_eager_lost_swap", "history_eager_lost_cancel"] and
      all(.scenarios[]; .status == "passed" and (.latencies_ms | length) == 1)' "$RESULTS/$label.json"
  done
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == scheduler_transfer_limit || ${EVALS_SCENARIO:-} == scheduler_closed_target || ${EVALS_SCENARIO:-} == scheduler_handoff_ready || ${EVALS_SCENARIO:-} == scheduler_missing_target || ${EVALS_SCENARIO:-} == scheduler_permit_handoff || ${EVALS_SCENARIO:-} == scheduler_permit_recovery || ${EVALS_SCENARIO:-} == scheduler_transfer_retry || ${EVALS_SCENARIO:-} == scheduler_predispatch || ${EVALS_SCENARIO:-} == scheduler_pending_patch || ${EVALS_SCENARIO:-} == scheduler_timer_cancel_restart || ${EVALS_SCENARIO:-} == scheduler_timer_cancel_pending || ${EVALS_SCENARIO:-} == scheduler_timer_terminate || ${EVALS_SCENARIO:-} == scheduler_timer_terminate_restart || ${EVALS_SCENARIO:-} == scheduler_timer_skip || ${EVALS_SCENARIO:-} == scheduler_delivery_retry || ${EVALS_SCENARIO:-} == scheduler_delivery_lost_ack || ${EVALS_SCENARIO:-} == scheduler_delivery_terminal || ${EVALS_SCENARIO:-} == scheduler_delivery_repeated || ${EVALS_SCENARIO:-} == scheduler_timer_allow_all || ${EVALS_SCENARIO:-} == scheduler_timer_cancel || ${EVALS_SCENARIO:-} == scheduler_timer_all_mixed || ${EVALS_SCENARIO:-} == scheduler_timer_all_limited || ${EVALS_SCENARIO:-} == scheduler_timer_all || ${EVALS_SCENARIO:-} == scheduler_timer_queued || ${EVALS_SCENARIO:-} == scheduler_timer_full || ${EVALS_SCENARIO:-} == scheduler_timer_overlap || ${EVALS_SCENARIO:-} == scheduler_timer_restart || ${EVALS_SCENARIO:-} == scheduler_pending_timers || ${EVALS_SCENARIO:-} == scheduler_pending_hourly || ${EVALS_SCENARIO:-} == scheduler_pending_due || ${EVALS_SCENARIO:-} == scheduler_pending_budget || ${EVALS_SCENARIO:-} == history_eager_lost || ${EVALS_SCENARIO:-} == history_eager_lost_swap || ${EVALS_SCENARIO:-} == history_eager_lost_cancel || ${EVALS_SCENARIO:-} == history_eager_completion_loss || ${EVALS_SCENARIO:-} == history_eager_failure_loss || ${EVALS_SCENARIO:-} == history_eager_cancel || ${EVALS_SCENARIO:-} == history_activity_by_id || ${EVALS_SCENARIO:-} == history_activity_terminal || ${EVALS_SCENARIO:-} == history_activity_force || ${EVALS_SCENARIO:-} == history_activity_start || ${EVALS_SCENARIO:-} == nexus_backoff || ${EVALS_SCENARIO:-} == nexus_overdue || ${EVALS_SCENARIO:-} == nexus_cancel_pending || ${EVALS_SCENARIO:-} == nexus_cancel_swap ]]; then
  run_candidate rust_history history
  if [[ ${EVALS_SCENARIO:-} == scheduler_transfer_retry ]]; then
    if [[ ${SCHEDULER_FIRST_GRANT:-} == 1 ]]; then
      if [[ ${SCHEDULER_CLAIM_COMMITTED:-} == 1 ]]; then
        grep -rh '^scheduler history receipt ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-history-receipt.txt" |
          awk -v expected="$SCHEDULER_RECEIPT_EVENTS" -v outcome="${SCHEDULER_RECEIPT_OUTCOME:-}" 'BEGIN {
                 if (outcome ~ /^timeout_retry_timeout-/) expected += 13
                 else if (outcome ~ /^(timeout_retry_|retry_failure-retry-can-retry)/) expected += 15
                 else if (outcome == "continue" || outcome ~ /^retry_/) expected += 10
               }
               { if (NF != 8 || $6 <= 0 || $7 != expected || $8 < 2 || $8 > 65) bad=1; receipts[$4,$5,$6,$7]++ }
               END { exit (bad || NR < 7 || length(receipts) != 1) }'
        grep -rh '^scheduler reconciled ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-reconciled.txt" |
          awk 'END { exit (NR != 1 || NF != 5 || $3 == $4 || $3 <= 0 || $4 <= 0) }'
        grep -rh '^scheduler publication fenced ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-publication.txt" |
          awk 'NF != 8 { bad=1 }
               { phases[$4]++; sources[$5,$8]++; ranges[$4]=$6; versions[$4]=$7 }
               END { exit (bad || NR != 2 || phases["false"] != 1 || phases["true"] != 1 ||
                           length(sources) != 1 || ranges["true"] <= ranges["false"] ||
                           versions["true"] < versions["false"]) }'
        grep -rh '^scheduler lease ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-lease.txt" |
          awk '$3 == "race" && $4 != $5 { race++; runs[$6]++ }
               $3 == "fenced" && $4 != $5 { fenced++; runs[$6]++ }
               END { exit (NR != 2 || race != 1 || fenced != 1 || length(runs) != 1) }'
      fi
      if [[ ${SCHEDULER_CLAIM_RECOVERY:-} == 1 ]]; then
        if [[ ${SCHEDULER_CLAIM_ADVANCE:-} == 1 ]]; then
          grep -rh '^scheduler recovery versions ' "$RESULTS/rust_history-logs" |
            tee "$RESULTS/scheduler-claim-versions.txt" |
            awk 'END { exit (NR != 1 || NF != 5 || $4 <= 0 || $5 <= $4) }'
        fi
        # One process fences one transfer. It may only repeat that after it
        # refused to publish because the source had changed meanwhile.
        awk '/^scheduler recovery fenced / { fenced[FILENAME]++; ids[$4,$5]++ }
             /"error":"scheduler source changed before publication"/ { refused[FILENAME]++ }
             END { for (file in fenced) if (fenced[file] != 1 + refused[file]) bad=1
                   exit (bad || length(fenced) != 1 || length(ids) != 1) }' "$RESULTS"/rust_history-logs/*-history-rust.log
      fi
      grep -rh '^scheduler grant ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-grant.txt" |
        awk -v committed="${SCHEDULER_CLAIM_COMMITTED:-0}" -v native="${SCHEDULER_GO_TARGET:-0}" '$3 == "rejected" { rejected++; ids[$6]++ }
             $3 == "created" { created++; ids[$4]++; runs[$5]++ }
             $3 == "adopted" { adopted++; ids[$4]++; runs[$5]++ }
             $3 == "replay" { replay++; ids[$4]++; runs[$5]++ }
             END { exit (rejected != 1 || created != 1-native || adopted+0 != native+0 || replay != 2 + committed ||
                         length(ids) != 1 || length(runs) != 1) }'
    fi
    if [[ ${SCHEDULER_GO_TARGET:-} == 1 ]]; then
      # The issuing and recovering processes each check the persisted Go run
      # and refuse missing or mismatched targets before continuing.
      grep -rh '^scheduler adoption ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-adoption.txt" |
        awk '$3 == "checked" { if (NF != 6 || $6 != 8) bad=1; checked++; ids[$4]++; runs[$5]++ }
             $3 == "refused" { if (NF != 5 || $5 != 2) bad=1; refused++; ids[$4]++ }
             END { exit (bad || checked < 2 || refused != 2 || length(ids) != 1 || length(runs) != 1) }'
    fi
    # Both Rust owners must send from a fresh record and reject the same
    # transfer after committing backoff. Log files may arrive out of order.
    grep -rhE '^scheduler source (bound|revoked) ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-source.txt" |
      awk '/scheduler source/ {
        if (NF != 7 || ($6 != 2 && $6 != 3)) bad = 1
        ids[$4, $5]++
        if ($3 == "bound") bound[$6] = $7
        if ($3 == "revoked") revoked[$6] = $7
      } END {
        exit (bad || NR != 4 || length(ids) != 1 ||
          bound[2] <= 0 || revoked[2] <= bound[2] ||
          bound[3] <= revoked[2] || revoked[3] <= bound[3])
      }'
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_closed_target ]]; then
    # Success, timeout and exhausted retries are proven once each. The deleted
    # and the reused target are refused by both Rust processes, and no Rust
    # process sends a start.
    grep -rh '^scheduler reconcile ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-reconcile.txt" |
      awk '$3 == "proven" { if (NF != 7 || $6 != "closed" || $7 != 8) bad=1; proven[$4]++; total++ }
           $3 == "refused" { if (NF != 6 || $6 != 2) bad=1; refused[$4]=$5 }
           END { for (id in refused) { reasons[refused[id]]++; if (id in proven) bad=1 }
                 exit (bad || total != 3 || length(proven) != 3 || length(refused) != 2 ||
                       reasons["missing"] != 1 || reasons["unmatched"] != 1) }'
    if grep -rh '^scheduler configured Frontend start ' "$RESULTS/rust_history-logs"; then exit 1; fi
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_handoff_ready ]]; then
    # Every run is bound to a durable record. The two ordinary targets need no
    # evidence. The others are left unresolved first, then reject one wrong
    # proof each, and are resolved again after a lost acknowledgment.
    grep -rh '^scheduler handoff ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-handoff.txt" |
      awk '$4 == "resolved" { if (NF != 6) bad=1; if (($3 in run) && run[$3] != $5) bad=1
                              run[$3]=$5; origin[$3]=$6; resolved[$3]++ }
           $4 == "unresolved" { if (NF != 6) bad=1; unresolved[$3]++ }
           $4 == "rejected" { if (NF != 6) bad=1; rejected[$3]++; why[$6]++ }
           END { for (id in run) { origins[origin[id]]++
                   if (origin[id] == "history") { if (resolved[id] != 1 || (id in unresolved) || (id in rejected)) bad=1 }
                   else if (resolved[id] < 2 || !(id in unresolved) || rejected[id] != 1) bad=1 }
                 exit (bad || length(run) != 5 || origins["history"] != 2 || origins["export"] != 2 ||
                       origins["live"] != 1 || length(unresolved) != 3 || length(rejected) != 3 ||
                       why["disagrees"] != 1 || why["unmatched"] != 1 || why["running"] != 1) }'
    if grep -rh '^scheduler configured Frontend start ' "$RESULTS/rust_history-logs"; then exit 1; fi
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_missing_target ]]; then
    # Rust makes ten starts sendable and uses nine permits, each of them once.
    # The tenth was overtaken by Go. One permit is lost before the call and one
    # call finds another workflow, which leaves seven targets made by Rust. No
    # start is sent without a permit, and none is sent twice.
    grep -rhE '^scheduler (permit|configured Frontend start) ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-permit.txt" |
      awk '$2 == "configured" { if (NF != 6) bad=1; sent[$5]++; next }
           NF != 6 { bad=1 }
           $3 == "fresh" { fresh[$4]++ }
           $3 == "issued" { issued[$4]++ }
           $3 == "refused" { refused[$4]=$5 }
           $3 == "dropped" { dropped[$4]++ }
           END { for (id in issued) if (issued[id] != 1 || !(id in fresh) || (id in refused)) bad=1
                 for (id in sent) if (sent[id] != 1 || !(id in issued) || (id in dropped)) bad=1
                 for (id in dropped) if (!(id in issued)) bad=1
                 for (id in refused) { reasons[refused[id]]++
                   if ((refused[id] == "gap") != (id in fresh)) bad=1 }
                 exit (bad || length(fresh) != 10 || length(issued) != 9 || length(sent) != 7 ||
                       length(dropped) != 1 || length(refused) != 2 ||
                       reasons["gap"] != 1 || reasons["unwitnessed"] != 1) }'
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_permit_handoff ]]; then
    # One request ID is used by a deleted schedule and by its successor, so it
    # has two permits but only one call. The overtaken start and the one that Go
    # made sendable never get a call from Rust. Every start has one outcome.
    grep -rhE '^scheduler (permit|configured Frontend start) ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-permit.txt" |
      awk '$2 == "configured" { if (NF != 6) bad=1; sent[$5]++; created[$5]=$6; next }
           NF != 6 { bad=1 }
           $3 == "fresh" { fresh[$4]++ }
           $3 == "issued" { issued[$4]++ }
           $3 == "refused" { refused[$4]=$5 }
           $3 == "dropped" { dropped[$4]++ }
           $3 == "settled" { if (($4 in run) && run[$4] != $5) bad=1; run[$4]=$5 }
           END { for (id in issued) { if (!(id in fresh) || (id in refused)) bad=1
                   if (issued[id] == 2) twice++; else if (issued[id] != 1) bad=1 }
                 for (id in sent) if (sent[id] != 1 || !(id in issued) || run[id] != created[id]) bad=1
                 for (id in run) if ((run[id] == "-") != (id in dropped)) bad=1
                 for (id in refused) { reasons[refused[id]]++
                   if ((refused[id] == "gap") != (id in fresh)) bad=1 }
                 exit (bad || twice != 1 || length(fresh) != 6 || length(issued) != 5 || length(sent) != 3 ||
                       length(dropped) != 1 || length(run) != 7 || length(refused) != 2 ||
                       reasons["gap"] != 1 || reasons["unwitnessed"] != 1) }'
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_permit_recovery ]]; then
    # Only two confirmed conflicts may retry in the immediately following range.
    grep -rhE '^scheduler (permit|configured Frontend start|commit failed) ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-permit.txt" |
      awk '$2 == "commit" { if (NF != 5) bad=1; failed[$5]++; points[$4]++; next }
           $2 == "configured" { if (NF != 6) bad=1; sent[$5]++; created[$5]=$6; next }
           NF != 6 { bad=1 }
           $3 == "fresh" { fresh[$4]++ }
           $3 == "issued" { issued[$4]++; owner[$4]=$6 }
           $3 == "reissued" { if (retry[$4]++) bad=1; replacement[$4]=$6 }
           $3 == "refused" { refused[$4]++; if ($5 != "gap") bad=1 }
           $3 == "dropped" { dropped[$4]++ }
           $3 == "recovered" { if (recovered[$4]++) bad=1; if ($5 == "-") retired++ }
           $3 == "settled" { if ($5 == "-") none[$4]++
                             else { if (($4 in run) && run[$4] != $5) bad=1; run[$4]=$5 } }
           END { for (id in issued) if (issued[id] != 1 || !(id in fresh) || (id in recovered)) bad=1
                 for (id in retry) if (!(id in issued) || replacement[id] != owner[id]+1 ||
                     !((none[id] == 1 && sent[id] == 1) || (none[id] == 2 && dropped[id] == 1))) bad=1
                 for (id in sent) if (sent[id] != 1 || !(id in issued) || run[id] != created[id] || ((id in none) && !(id in retry))) bad=1
                 for (id in dropped) if (!(id in none) || (id in run)) bad=1
                 for (id in recovered) if (!(id in fresh) || (id in run)) bad=1
                 for (id in refused) if (!(id in run) || (id in sent)) bad=1
                 exit (bad || length(failed) != 11 || length(points) != 4 || length(fresh) != 11 ||
                       length(issued) != 8 || length(retry) != 2 || length(sent) != 5 || length(none) != 4 || length(dropped) != 1 ||
                       length(recovered) != 2 || retired != 1 || length(refused) != 2 || length(run) != 7) }'
  fi
  if [[ ${EVALS_SCENARIO:-} == scheduler_timer_queued ]]; then
    # One Rust leader and one Rust replacement across the two owner pairs.
    # A blocked sender may see its transfer more than once.
    grep -rh 'scheduler shadow ' "$RESULTS/rust_history-logs" | tee "$RESULTS/scheduler-shadow.txt" |
      awk -v expected="$((2 * ITERATIONS))" '/scheduler shadow/ {
        if ($4 != "true") bad = 1
        if ($3 == "waiting") waiting++
        if ($3 == "transfer") sent[$5]++
        if ($3 == "retired") retired[$5]++
      } END {
        for (id in sent) if (retired[id] != 1) bad = 1
        exit (bad || !waiting || length(sent) != expected || length(retired) != expected)
      }'
  fi
  for label in baseline rust_history; do
    jq -e --arg scenario "$EVALS_SCENARIO" '.status == "passed" and (.scenarios | map(.name)) == [$scenario]' "$RESULTS/$label.json"
  done
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == scheduler_update_handoff || ${EVALS_SCENARIO:-} == scheduler_update_times || ${EVALS_SCENARIO:-} == scheduler_delete_guards || ${EVALS_SCENARIO:-} == scheduler_id_reuse || ${EVALS_SCENARIO:-} == scheduler_to_workflow || ${EVALS_SCENARIO:-} == scheduler_to_workflow_cross || ${EVALS_SCENARIO:-} == scheduler_to_workflow_active || ${EVALS_SCENARIO:-} == scheduler_to_workflow_drain ]]; then
  run_candidate rust_history history
  exit 0
fi
if [[ ${HISTORY_TRACE:-} == true ]]; then
  run_candidate rust_history history
  if [[ ${EVALS_SCENARIO:-} == nexus_standalone ]]; then
    for owner in go rust; do
      trace="$RESULTS/history-peers/$owner/nexus.jsonl"
      jq -c 'if .code == "AlreadyExists" then .message |= sub("run_id=[0-9a-f-]+$"; "run_id=<verified>") else . end' "$trace" > "$trace.comparable"
    done
    diff -u "$RESULTS/history-peers/"{go,rust}/nexus.jsonl.comparable
    exit 0
  fi
  if [[ ${EVALS_SCENARIO:-} == history_eager_peers ]]; then
    python3 scripts/history-eager.py "$RESULTS"
    exit 0
  fi
  if [[ ${EVALS_SCENARIO:-} != history_peer_sidecars ]]; then
    python3 scripts/history-peers.py report "$RESULTS"
  fi
  if [[ ${EVALS_SCENARIO:-} == all || ${EVALS_SCENARIO:-} == history_peer_sidecars ]]; then
    python3 scripts/history-describe-check.py "$RESULTS"
    python3 scripts/history-child-check.py "$RESULTS"
  fi
  exit 0
fi
if [[ ( ${EVALS_SCENARIO:-} == history_handoff || ${EVALS_SCENARIO:-} == history_sync ) && $frontend == go && $history == rust && $matching == go && $worker == go ]]; then
  run_candidate rust_history history
  python3 scripts/history-baseline.py report
  if [[ "$EVALS_SCENARIO" == history_sync ]]; then exit 0; fi
  export LEGACY_DLQ_CONFIG="$RESULTS/legacy-dlq.yaml"
  export DYNAMIC_CONFIG=config/replication-poll.yaml
  sed 's/enableGlobalNamespace: false/enableGlobalNamespace: true/' ../rust/crates/temporal-config/src/config_template_embedded.yaml > "$LEGACY_DLQ_CONFIG"
  grep -q 'enableGlobalNamespace: true' "$LEGACY_DLQ_CONFIG"
  run_candidate dlq_go
  run_candidate dlq_rust history
  python3 scripts/history-baseline.py report
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == matching_eviction && ${MATCHING_POLL_METRICS:-} == true && ${MATCHING_RECONNECT_TRIAL:-} == 1 ]]; then
  [[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && ( ( $ITERATIONS == 1 && ${MATCHING_RECONNECT_CLEANUP:-} == true && ${MATCHING_RECONNECT_BACKLOG:-} == true ) || ( $ITERATIONS == 2 && ${MATCHING_RECONNECT_BACKLOG:-} == true ) || $ITERATIONS == 4 || ( $ITERATIONS == 3 && ${MATCHING_RECONNECT_DIRECT:-} == true ) ) ]]
  # The workflow already ran the first Go/Go control. Each additional trial
  # starts fresh processes and storage, and compares against its own Go pair.
  trials=$ITERATIONS
  if [[ ${MATCHING_COLD_KEYS:-} == true ]]; then trials=2; fi
  for ((trial=1; trial<=trials; trial++)); do
    export MATCHING_RECONNECT_TRIAL="$trial" MATCHING_PEER=go
    if [[ $trial != 1 ]]; then run_candidate "go_go_$trial"; fi
    run_candidate "rust_go_$trial" matching
    export MATCHING_PEER=rust
    run_candidate "go_rust_$trial"
    run_candidate "rust_rust_$trial" matching
  done
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == matching_hosts || ${EVALS_SCENARIO:-} == matching_eviction || ${EVALS_SCENARIO:-} == matching_nexus_hosts ]]; then
  export MATCHING_PEER=rust
  run_candidate rust_matching matching
  if [[ -n ${MATCHING_TRACE_DIR:-} ]]; then export MATCHING_TRACE_DIR="$RESULTS/trace/go_rust"; fi
  run_candidate go_rust
  export MATCHING_PEER=go
  if [[ -n ${MATCHING_TRACE_DIR:-} ]]; then export MATCHING_TRACE_DIR="$RESULTS/trace/rust_go"; fi
  run_candidate rust_go matching
  exit 0
fi
if [[ -n ${MATCHING_TRACE_DIR:-} || ${EVALS_SCENARIO:-} == matching_force ]]; then
  run_candidate rust_matching matching
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == application_worker ]]; then exit 0; fi
if [[ ${EVALS_SCENARIO:-} == matching_recovery || ${EVALS_SCENARIO:-} == matching_stream || ${EVALS_SCENARIO:-} == matching_nexus || ${EVALS_SCENARIO:-} == matching_dispatch || ${EVALS_SCENARIO:-} == matching_poll_restart || ${EVALS_SCENARIO:-} == matching_polls || ${EVALS_SCENARIO:-} == matching_replication || ${EVALS_SCENARIO:-} == matching_query || ${EVALS_SCENARIO:-} == build_handoff || ${EVALS_SCENARIO:-} == build_crash || ${EVALS_SCENARIO:-} == build_ack || ${EVALS_SCENARIO:-} == build_redirect || ${EVALS_SCENARIO:-} == build_forward || ${EVALS_SCENARIO:-} == build_child || ${EVALS_SCENARIO:-} == build_fair ]]; then
  run_candidate rust_matching matching
  exit 0
fi
if [[ ${EVALS_SCENARIO:-} == official_sdk || ${EVALS_SCENARIO:-} == frontend_updates || ${EVALS_SCENARIO:-} == frontend_start || ${EVALS_SCENARIO:-} == frontend_gateway || ${EVALS_SCENARIO:-} == frontend_nexus || ${EVALS_SCENARIO:-} == frontend_archive ]]; then
  run_candidate rust_frontend frontend
  exit 0
fi
if (( ${#registered[@]} == 0 )); then
  echo 'No registered Rust services. Zero production swaps. Only Go baseline and negative checks apply.' | tee -a "$GITHUB_STEP_SUMMARY"
else
  [[ ! "$GO_SERVER" -ef "$RUST_SERVER" ]] || { echo "Go and Rust binaries are identical"; exit 1; }
  for service in "${registered[@]}"; do run_candidate "rust_$service" "$service"; done
  # The pairs, so that baseline, single swaps, pairs and rust_together are all eight combinations.
  if [[ "${registered[*]}" == "frontend history matching" ]]; then
    run_candidate rust_frontend_history frontend history
    run_candidate rust_frontend_matching frontend matching
    run_candidate rust_history_matching history matching
  fi
  run_candidate rust_together "${registered[@]}"
fi
if [[ "${manual[*]}" != "${registered[*]}" ]]; then
  run_candidate manual "${manual[@]}"
fi
