#!/usr/bin/env bash
# End-to-end acceptance for examples/verification/*.yaml against a live cluster.
#
# Needs a cluster with the operator, Kubeflow Trainer, JobSet and (for 05/06) Kueue.
# KUBECONFIG has no default on purpose: the script must never run against an
# unintended cluster. Not wired into CI; run it through `make test-e2e`.
#
#   KUBECONFIG=... make test-e2e                 # all scenarios
#   KUBECONFIG=... E2E_ONLY=02 make test-e2e     # one scenario
set -euo pipefail
cd "$(dirname "$0")/../.."

: "${KUBECONFIG:?set KUBECONFIG to the target cluster}"
NS=${E2E_NS:-trainjob-demo}
ONLY=${E2E_ONLY:-}
V=examples/verification
FAILS=0

k() { kubectl -n "$NS" "$@"; }
field() { k get traintask "$1" -o "jsonpath=$2" 2>/dev/null || true; }
has_phase() { [[ "$(field "$1" '{.status.phase}')" == "$2" ]]; }
not_queued() { local p; p=$(field "$1" '{.status.phase}'); [[ -n "$p" && "$p" != "Queued" ]]; }
# Not `grep -q`: it exits on the first match, which SIGPIPEs kubectl and, under
# pipefail, turns a found line into a failed check.
logs_have() { k logs -l "trainjob.scclabs.dev/task=$1" --tail=-1 2>/dev/null | grep -- "$2" >/dev/null; }

# wait_for TIMEOUT CMD...: poll CMD until it succeeds or the timeout passes.
wait_for() {
  local timeout=$1; shift
  local end=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 3
  done
}

# check DESC CMD...: record one assertion.
check() {
  local desc=$1; shift
  if "$@"; then
    echo "  PASS $desc"
  else
    echo "  FAIL $desc"
    FAILS=$((FAILS + 1))
  fi
}

# expect TASK DESC TIMEOUT CMD...: wait for CMD, then record it as an assertion.
expect() {
  local task=$1 desc=$2 timeout=$3; shift 3
  if wait_for "$timeout" "$@"; then
    echo "  PASS $task: $desc"
  else
    echo "  FAIL $task: $desc (timed out after ${timeout}s, phase=$(field "$task" '{.status.phase}'))"
    FAILS=$((FAILS + 1))
    return 1
  fi
}

delete_tasks() { k delete traintask "$@" --ignore-not-found --wait=false >/dev/null; }

# reset_namespace: start each scenario from an empty namespace. Same-named child
# objects still terminating from an earlier run make the operator observe a
# round it did not start and charge it as a preemption.
reset_namespace() {
  k delete traintask --all --wait=true --timeout=180s >/dev/null 2>&1 || true
  local left
  for _ in $(seq 1 60); do
    left=$(k get trainjob,jobset,job,pod,workloads.kueue.x-k8s.io --no-headers 2>/dev/null | wc -l | tr -d ' ')
    [[ "$left" == 0 ]] && return 0
    sleep 5
  done
  echo "  WARN namespace $NS still has $left objects after reset"
}

selected() { [[ -z "$ONLY" || "$1" == "$ONLY" ]]; }

ensure_namespace() {
  kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS" >/dev/null
}

s01_basic() {
  echo "== 01 basic: 2 workers exit cleanly"
  k apply -f "$V/01-basic.yaml" >/dev/null
  if expect verify-basic "Succeeded" 300 has_phase verify-basic Succeeded; then
    check "meteredSeconds > 0" test "$(field verify-basic '{.status.meteredSeconds}')" -gt 0
    check "worker 0 got NODE_RANK=0" logs_have verify-basic "node_rank=0"
    check "worker 1 got NODE_RANK=1" logs_have verify-basic "node_rank=1"
  fi
  delete_tasks verify-basic
}

s02_restart() {
  echo "== 02 restart: round 1 fails, round 2 succeeds"
  k apply -f "$V/02-restart.yaml" >/dev/null
  if expect verify-restart "Succeeded" 600 has_phase verify-restart Succeeded; then
    check "restartCount = 1" test "$(field verify-restart '{.status.restartCount}')" = 1
    check "round = 2" test "$(field verify-restart '{.status.round}')" = 2
    check "runID unchanged (1)" test "$(field verify-restart '{.spec.runID}')" = 1
  fi
  delete_tasks verify-restart
}

s03_budget() {
  echo "== 03 budget: maxRestarts=2 exhausted"
  k apply -f "$V/03-budget.yaml" >/dev/null
  if expect verify-budget "Failed" 600 has_phase verify-budget Failed; then
    check "reason = RestartsExhausted" test "$(field verify-budget '{.status.reason}')" = RestartsExhausted
    check "restartCount = 3" test "$(field verify-budget '{.status.restartCount}')" = 3
  fi
  delete_tasks verify-budget
}

s04_max_runtime() {
  echo "== 04 max runtime: maxRuntimeSeconds=120"
  k apply -f "$V/04-max-runtime.yaml" >/dev/null
  if expect verify-max-runtime "Failed" 600 has_phase verify-max-runtime Failed; then
    check "reason = MaxRuntimeExceeded" test "$(field verify-max-runtime '{.status.reason}')" = MaxRuntimeExceeded
    check "meteredSeconds >= 120" test "$(field verify-max-runtime '{.status.meteredSeconds}')" -ge 120
  fi
  delete_tasks verify-max-runtime
}

# Gang queueing: the first task is admitted, the others stay Queued until a
# slot frees. Kueue admits on quota, so this holds even on clusters without GPU
# nodes; pods of an admitted GPU task then stay Pending and the phase stops at
# Starting. Admission is what is asserted here, not Running.
queue_scenario() { # queue_scenario LABEL QUEUE_FILE TASK1 TASK2 TASK3
  local label=$1 file=$2 t1=$3 t2=$4 t3=$5
  echo "== $label: gang queueing through Kueue"
  kubectl apply -f "$file" >/dev/null
  k apply -f "$V/$label.yaml" >/dev/null
  if expect "$t1" "admitted (not Queued)" 300 not_queued "$t1"; then
    # Wait for the others to reach Queued first: their status may not be
    # reconciled yet at the moment the first task is admitted.
    expect "$t2" "Queued while $t1 holds quota" 120 has_phase "$t2" Queued || true
    expect "$t3" "Queued while $t1 holds quota" 120 has_phase "$t3" Queued || true
    sleep 15
    check "$t2 still Queued after settling" has_phase "$t2" Queued
    check "$t3 still Queued after settling" has_phase "$t3" Queued
  fi
  k delete traintask "$t1" --wait=false >/dev/null
  expect "$t2" "admitted after $t1 released quota" 300 not_queued "$t2" || true
  delete_tasks "$t2" "$t3"
}

s05_queue() { queue_scenario 05-queue examples/kueue/queues-gpu-small.yaml verify-queue-1 verify-queue-2 verify-queue-3; }
s06_queue_cpu() { queue_scenario 06-queue-cpu examples/kueue/queues-cpu.yaml verify-queue-cpu-1 verify-queue-cpu-2 verify-queue-cpu-3; }

main() {
  ensure_namespace
  selected 01 && { reset_namespace; s01_basic; }
  selected 02 && { reset_namespace; s02_restart; }
  selected 03 && { reset_namespace; s03_budget; }
  selected 04 && { reset_namespace; s04_max_runtime; }
  selected 05 && { reset_namespace; s05_queue; }
  selected 06 && { reset_namespace; s06_queue_cpu; }
  echo
  if ((FAILS > 0)); then
    echo "RESULT: $FAILS assertion(s) failed"
    exit 1
  fi
  echo "RESULT: all assertions passed"
}

main "$@"
