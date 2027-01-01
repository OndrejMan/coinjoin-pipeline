#!/usr/bin/env bash
# Control cases of the PBS job that drives an S3 full-run, on the rig that
# test-kubernetes-s3-minio.sh built: k3d, MinIO and the local PBS container. Sourced by
# that script after its own run, which is the plain case (launch, follow, report).
#
# Every case checks the run where it lives (S3, PBS, Kubernetes), not a command's exit code:
#
#   interrupted  a detached launch; a second launch and a resume are refused while the job
#                lives; PBS runs the job again; the job is cancelled during the emulation and
#                again once the stages are queued, each time continued with --resume-run. The
#                run still ends with its report, after one emulation and each stage once.
#   retried      the job is cancelled, the emulation then fails with nobody driving the run,
#                and the continued run starts the second attempt under the same run ID with the
#                first one archived. It is then stopped while its stages are queued, with their
#                job IDs known only to S3.
#   stopped      stop during the emulation leaves nothing of the run in Kubernetes or PBS.
#
# The runs share the cluster and a short scenario; at most two of them run at the same time.

CONTROL_RUN_IDS=()
CONTROL_STAGES=(blocksci coinjoin-analysis unified-report)

cjp() {
  (
    cd "${PROJECT_DIR}"
    PYTHONPATH="${PROJECT_DIR}/src:${PROJECT_DIR}/pipeline${PYTHONPATH:+:${PYTHONPATH}}" \
      timeout --foreground "${CJP_TIMEOUT:-600}" python3 -m coinjoin_pipeline.cli "$@"
  )
}

kube() {
  kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" "$@"
}

step() {
  echo "[$(date +%H:%M:%S)] $*"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# wait_for SECONDS DESCRIPTION COMMAND...: poll until the command succeeds.
wait_for() {
  local deadline=$((SECONDS + $1)) description="$2"
  shift 2
  until "$@"; do
    (( SECONDS < deadline )) || fail "timed out waiting for ${description}"
    sleep 5
  done
}

s3_has() {
  s5 ls "$1" >/dev/null 2>&1
}

conductor_uri() {
  echo "${ARTIFACT_URI}/$1/.pipeline/conductor/$2"
}

s3_text() {
  s5 cat "$1" 2>/dev/null | tr -d '[:space:]'
}

conductor_job() {
  s3_text "$(conductor_uri "$1" jobid)"
}

emulation_attempt() {
  s3_text "$(conductor_uri "$1" emulation-attempt)"
}

job_gone() {
  # A failed query is not evidence that PBS finished or purged the job.
  local reply
  [[ -n "$1" ]] || return 1
  if reply="$(qstat -x -f "$1" 2>&1)"; then
    grep -Eq '^[[:space:]]*job_state[[:space:]]*=[[:space:]]*[CFX][[:space:]]*$' <<<"${reply}"
  else
    grep -Eiq 'unknown job id|job has finished' <<<"${reply}"
  fi
}

job_uid() {
  kube get job -l "app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=$1" \
    -o jsonpath='{.items[0].metadata.uid}' 2>/dev/null || true
}

emulation_running() {
  local pods
  [[ -n "$(job_uid "$1")" ]] || return 1
  pods="$(kube get pod -l "app.kubernetes.io/managed-by=coinjoin-emulator,coinjoin.run-id=$1" -o name 2>/dev/null | wc -l)"
  (( pods >= 2 ))
}

run_objects_gone() {
  local objects
  objects="$(kube get jobs,pods,services,configmaps,serviceaccounts,secrets -l "coinjoin.run-id=$1" -o name)" || return 1
  [[ -z "${objects}" ]]
}

conductor_starts() {
  s5 cat "$(conductor_uri "$1" log)" 2>/dev/null | grep -c "drives run $1" || true
}

conductor_started_times() {
  (( $(conductor_starts "$1") >= $2 ))
}

stage_jobs() {
  local stage
  for stage in "${CONTROL_STAGES[@]}"; do
    echo "${stage}=$(s3_text "${ARTIFACT_URI}/$1/.pbs/${stage}.jobid")"
  done
}

stages_recorded() {
  local stage
  for stage in "${CONTROL_STAGES[@]}"; do
    s3_has "${ARTIFACT_URI}/$1/.pbs/${stage}.jobid" || return 1
  done
}

# The run ended, or nothing drives it any more: either way waiting longer is pointless.
conductor_settled() {
  s3_has "$(conductor_uri "$1" done)" || s3_has "$(conductor_uri "$1" failed)" || job_gone "$(conductor_job "$1")"
}

no_conductor_marker() {
  ! s3_has "$(conductor_uri "$1" done)" && ! s3_has "$(conductor_uri "$1" failed)"
}

launch_detached() {  # <run> <experiment> <log> [--resume-run]
  local run="$1" experiment="$2" log="$3" started=${SECONDS}
  shift 3
  cjp run "${experiment}" --run-id "${run}" --detach "$@" >"${log}" 2>&1 || {
    cat "${log}" >&2
    fail "the detached launch of ${run} failed"
  }
  grep -q "Detached; PBS job" "${log}" || fail "the launch of ${run} did not detach: $(tail -n 3 "${log}")"
  # A launch that waits for the run would take the emulation's time; this one only submits.
  (( SECONDS - started < 300 )) || fail "the detached launch of ${run} took $((SECONDS - started)) s"
}

cancel_conductor() {  # <run> <job>: qdel, then the job must leave PBS without a terminal marker
  qdel "$2"
  wait_for 120 "conductor job $2 to leave PBS" job_gone "$2"
  no_conductor_marker "$1" || fail "the cancelled conductor job $2 left a terminal marker, so $1 is not resumable"
}

stop_run() {  # <run> <directory>: writes stop.json
  cjp stop --run-id "$1" --namespace "${NAMESPACE}" --kubeconfig "${HOST_KUBECONFIG}" \
    --save-pod-logs "$2/stop-pods.log" --json --artifact-uri "${ARTIFACT_URI}" \
    --s3-endpoint-url "${S3_ENDPOINT_URL}" --s3-credentials-file "${CREDENTIALS_FILE}" \
    --s3-profile "${S3_PROFILE}" >"$2/stop.json" || {
    cat "$2/stop.json" >&2
    fail "stop of $1 reported an incomplete stop"
  }
}

stopped_jobs() {  # <stop.json> <expected stage>...: prints the cancelled job IDs
  python3 - "$@" <<'STOPPED'
import json
import sys

result = json.load(open(sys.argv[1]))
expected = set(sys.argv[2:])
if not result["complete"] or set(result["cancelled"]) != expected:
    sys.exit(f"FAIL: stop cancelled {result['cancelled']} (complete={result['complete']}), expected {sorted(expected)}")
print("\n".join(result["cancelled"].values()))
STOPPED
}

case_interrupted() {
  local run="$1" out="${WORK_ROOT}/$1-case" prefix="${ARTIFACT_URI}/$1"
  local first second third uid stages
  mkdir -p "${out}"

  step "interrupted: launching ${run} detached"
  launch_detached "${run}" "${WORK_ROOT}/control-full.yaml" "${out}/launch.log"
  first="$(conductor_job "${run}")"
  [[ -n "${first}" && "${first}" == "$(tr -d '[:space:]' <"${LOGS_ROOT}/${run}/.pbs/conductor.jobid")" ]] \
    || fail "the conductor job of ${run} is not recorded alike in S3 (${first}) and in the run directory"
  # The jobs belong to the PBS container's user, which status lists by name.
  USER=pbsuser cjp status --run-id "${run}" --no-kubernetes --json >"${out}/status.json"
  python3 - "${out}/status.json" "${run}" "${first}" <<'STATUS' || exit 1
import json
import sys

entry = json.load(open(sys.argv[1]))["runs"][sys.argv[2]]
if entry["jobIds"].get("conductor") != sys.argv[3] or entry["pbs"].get("conductor") not in {"queued", "running"}:
    sys.exit(f"FAIL: status does not show the driving job as active: {entry}")
STATUS

  step "interrupted: a second launch and a resume are refused while job ${first} drives the run"
  if cjp run "${WORK_ROOT}/control-full.yaml" --run-id "${run}" --resume-run --detach >"${out}/refused-resume.log" 2>&1 \
    || ! grep -q "still driven by PBS job ${first}" "${out}/refused-resume.log"; then
    cat "${out}/refused-resume.log" >&2
    fail "a resume of ${run} was not refused while its conductor job is alive"
  fi
  # Another frontend: its runs root knows nothing of the run, and no emulation Job exists yet.
  if EMULATION_LOGS_DIR="${WORK_ROOT}/second-frontend-runs" \
    cjp run "${WORK_ROOT}/control-full.yaml" --run-id "${run}" --detach >"${out}/refused-launch.log" 2>&1 \
    || ! grep -q "already handed to a conductor job" "${out}/refused-launch.log"; then
    cat "${out}/refused-launch.log" >&2
    fail "a second launch under run ID ${run} was not refused"
  fi
  [[ "$(conductor_job "${run}")" == "${first}" ]] || fail "a refused command replaced the conductor job of ${run}"

  wait_for 2700 "the emulation of ${run}" emulation_running "${run}"
  uid="$(job_uid "${run}")"

  step "interrupted: PBS runs job ${first} again"
  docker exec -u root "${PBS_CONTAINER_NAME}" bash -lc "qrerun ${first}"
  wait_for 600 "the second start of job ${first}" conductor_started_times "${run}" 2
  [[ "$(job_uid "${run}")" == "${uid}" && "$(emulation_attempt "${run}")" == 1 ]] \
    || fail "the rerun conductor job started the emulation of ${run} again"

  step "interrupted: cancelling job ${first} during the emulation and continuing"
  cancel_conductor "${run}" "${first}"
  launch_detached "${run}" "${WORK_ROOT}/control-full.yaml" "${out}/resume-1.log" --resume-run
  second="$(conductor_job "${run}")"
  [[ -n "${second}" && "${second}" != "${first}" ]] || fail "the resume of ${run} recorded no new conductor job"
  wait_for 600 "the continuing job ${second} to start" conductor_started_times "${run}" 3
  [[ "$(job_uid "${run}")" == "${uid}" && "$(emulation_attempt "${run}")" == 1 ]] \
    || fail "the continuing conductor job started the emulation of ${run} again"

  wait_for 5400 "the stage jobs of ${run}" stages_recorded "${run}"
  stages="$(stage_jobs "${run}")"

  step "interrupted: cancelling job ${second} with the stages queued and continuing"
  cancel_conductor "${run}" "${second}"
  launch_detached "${run}" "${WORK_ROOT}/control-full.yaml" "${out}/resume-2.log" --resume-run
  third="$(conductor_job "${run}")"
  wait_for 3600 "the end of ${run}" conductor_settled "${run}"
  s5 cat "$(conductor_uri "${run}" log)" >"${out}/conductor.log" 2>/dev/null || true
  s3_has "$(conductor_uri "${run}" done)" || {
    tail -n 60 "${out}/conductor.log" >&2
    fail "${run} did not end with the conductor's done marker (job ${third})"
  }
  [[ "$(stage_jobs "${run}")" == "${stages}" ]] \
    || fail "a stage of ${run} was submitted again: before $(echo ${stages}), after $(stage_jobs "${run}" | tr '\n' ' ')"
  local stage
  for stage in "${CONTROL_STAGES[@]}"; do
    [[ "$(grep -c "\[pbs\] Submitted ${stage} PBS job" "${out}/conductor.log")" == 1 ]] \
      || fail "stage ${stage} of ${run} was not submitted exactly once"
    s3_has "${prefix}/.pbs/${stage}.done" || fail "${run} has no ${stage} done marker"
  done
  [[ "$(emulation_attempt "${run}")" == 1 ]] || fail "${run} needed more than one emulation attempt"
  s3_has "${prefix}/coinjoinPipeline_data/unified_report.json" || fail "${run} has no unified report"
  # The record holds every command over the run: the launch and the first resume, whose jobs
  # were cancelled, the refused resume between them, and the last resume with the outcome its
  # job wrote. A cancelled job records the interruption (exit code 130) when PBS leaves it the
  # time to; killed sooner, its launch stays as the launcher wrote it.
  s5 cat "${prefix}/research_manifest.json" | python3 -c '
import json, sys
record = json.load(sys.stdin)
launch, earlier = record["host_launcher"], record.get("earlier_host_launchers", [])
outcomes = [(item.get("status"), item.get("exit_code")) for item in earlier]
cancelled = {("prepared", None), ("failed", 130)}
assert len(outcomes) == 3 and outcomes[0] in cancelled and outcomes[2] in cancelled, outcomes
assert outcomes[1][0] == "failed" and outcomes[1][1] not in (None, 0, 130), outcomes
assert launch["status"] == "completed" and launch["exit_code"] == 0, launch["status"]
assert "--resume-run" in launch["user_arguments"], launch["user_arguments"]
' || fail "the launch record of ${run} does not hold its launches and the outcome"
  step "interrupted: PASS"
}

case_retried() {
  local run="$1" out="${WORK_ROOT}/$1-case" prefix="${ARTIFACT_URI}/$1"
  local first second uid pod job
  mkdir -p "${out}"

  step "retried: launching ${run} detached with one emulation retry"
  launch_detached "${run}" "${WORK_ROOT}/control-retry.yaml" "${out}/launch.log"
  first="$(conductor_job "${run}")"
  wait_for 2700 "the emulation of ${run}" emulation_running "${run}"
  uid="$(job_uid "${run}")"

  step "retried: cancelling job ${first}, then failing the emulation"
  cancel_conductor "${run}" "${first}"
  pod="$(kube get pod -l "app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=${run}" -o jsonpath='{.items[0].metadata.name}')"
  # What the emulator's own failure leaves for the uploader, which then reports the failed upload.
  kube exec "${pod}" -c uploader -- sh -c 'printf "failed\n" >/artifacts/.controller.failed'
  wait_for 900 "the failed-upload marker of ${run}" s3_has "${prefix}/.k8s/upload.failed"

  step "retried: continuing ${run}, which must start the second attempt"
  launch_detached "${run}" "${WORK_ROOT}/control-retry.yaml" "${out}/resume.log" --resume-run
  second="$(conductor_job "${run}")"
  second_attempt() {
    local current
    current="$(job_uid "${run}")"
    [[ "$(emulation_attempt "${run}")" == 2 && -n "${current}" && "${current}" != "${uid}" ]]
  }
  wait_for 1800 "the second emulation attempt of ${run}" second_attempt
  s3_has "${prefix}/.pipeline/attempts/1/.k8s/upload.failed" || fail "the first attempt of ${run} was not archived"
  ! s3_has "${prefix}/.k8s/upload.failed" || fail "the failed marker of the first attempt of ${run} is still in place"
  local name
  for name in bundle.tar.gz jobid log; do
    s3_has "$(conductor_uri "${run}" "${name}")" || fail "archiving the first attempt of ${run} removed the conductor's ${name}"
  done

  # The second attempt passed the in-cluster prefix check, or no stage would ever be submitted.
  wait_for 5400 "the stage jobs of ${run}" stages_recorded "${run}"
  [[ "$(emulation_attempt "${run}")" == 2 ]] || fail "${run} ran more attempts than emulation_retries allows"

  step "retried: stopping ${run} with its stages queued"
  if compgen -G "${LOGS_ROOT}/${run}/.pbs/unified-report.jobid" >/dev/null; then
    fail "the launching host already knows the stage jobs of ${run}, so the stop would not prove it reads S3"
  fi
  stop_run "${run}" "${out}"
  stopped_jobs "${out}/stop.json" conductor "${CONTROL_STAGES[@]}" >"${out}/stopped-jobs" || exit 1
  while IFS= read -r job; do
    wait_for 180 "cancelled job ${job} to leave PBS" job_gone "${job}"
  done <"${out}/stopped-jobs"
  grep -qx "${second}" "${out}/stopped-jobs" || fail "the stop of ${run} did not cancel its conductor job ${second}"
  no_conductor_marker "${run}" || fail "the stopped run ${run} has a terminal conductor marker"
  ! s3_has "${prefix}/.pbs/unified-report.done" || fail "the report of the stopped run ${run} was still produced"
  step "retried: PASS"
}

case_stopped() {
  local run="$1" out="${WORK_ROOT}/$1-case" prefix="${ARTIFACT_URI}/$1"
  local first
  mkdir -p "${out}"

  step "stopped: launching ${run} detached"
  launch_detached "${run}" "${WORK_ROOT}/control-full.yaml" "${out}/launch.log"
  first="$(conductor_job "${run}")"
  wait_for 2700 "the emulation of ${run}" emulation_running "${run}"

  step "stopped: stopping ${run} during the emulation"
  stop_run "${run}" "${out}"
  stopped_jobs "${out}/stop.json" conductor >"${out}/stopped-jobs" || exit 1
  grep -qx "${first}" "${out}/stopped-jobs" || fail "the stop of ${run} did not cancel its conductor job ${first}"
  # stop returns only once the driving job left PBS, so nothing can submit a stage after it.
  wait_for 120 "the conductor job ${first} of ${run} to leave PBS" job_gone "${first}"
  wait_for 600 "the Kubernetes objects of ${run} to disappear" run_objects_gone "${run}"
  ! s3_has "${prefix}/.pbs/*" || fail "the stopped run ${run} submitted a stage"
  no_conductor_marker "${run}" || fail "the stopped run ${run} has a terminal conductor marker"
  [[ -n "$(s5 cat "$(conductor_uri "${run}" stop-pods.log)" 2>/dev/null | head -c 1)" ]] \
    || fail "the pod logs saved by the stop of ${run} are not in S3"
  step "stopped: PASS"
}

run_conductor_cases() {
  local stamp name run batch failed=0
  local -A pids=()
  stamp="$(TZ=Europe/Prague date +%Y%m%dt%H%M%S)-$$"

  # The same engine and wallet version as the main run, so no further image is needed: fewer
  # wallets and rounds, because these runs are judged by how they are driven, not by what they mix.
  # A 2.6.0 wallet registers one fresh coin per round, so ten wallets never reach the scenario's
  # minimum of 12 inputs (100 x 0.12) and no round would start; 0.06 asks for six.
  python3 - "${PROJECT_DIR}/scenarios/overactive-k8s-small.json" "${WORK_ROOT}/control-scenario.json" <<'SCENARIO'
import json
import sys

scenario = json.load(open(sys.argv[1]))
scenario.update(name="e2e-control", rounds=3)
scenario["backend"]["MinInputCountByRoundMultiplier"] = 0.06
json.dump(scenario, open(sys.argv[2], "w"), indent=2)
SCENARIO
  local settings=(
    action=full-run "${S3_EMULATION_SETTINGS[@]}" "scenario=${WORK_ROOT}/control-scenario.json"
    "${EMULATION_JOB_ARGS[@]}" stages.analysis=true stages.blocksci=true min_input_count=5
    "${PBS_IMAGE_ARGS[@]}" stages.dumplings=false
    pbs.ncpus=1 pbs.mem=2gb pbs.scratch=2gb pbs.walltime=00:30:00 emulation_timeout=5400
  )
  python3 "${PROJECT_DIR}/tests/support/experiment.py" "${WORK_ROOT}/control-full.yaml" "${settings[@]}"
  python3 "${PROJECT_DIR}/tests/support/experiment.py" "${WORK_ROOT}/control-retry.yaml" "${settings[@]}" emulation_retries=1

  # One Wasabi run requests about 16 CPUs of the cluster, so at most two run at once: the
  # stop first (it ends within minutes), then the two cases that need a whole emulation.
  for batch in "stopped" "interrupted retried"; do
    pids=()
    for name in ${batch}; do
      run="e2e-${name}-${stamp}"
      CONTROL_RUN_IDS+=("${run}")
      (
        set -euo pipefail
        "case_${name}" "${run}"
      ) >"${WORK_ROOT}/case-${name}.log" 2>&1 &
      pids[${name}]=$!
    done
    for name in ${batch}; do
      if wait "${pids[${name}]}"; then
        echo "PASS: conductor case ${name}"
      else
        failed=1
        echo "FAIL: conductor case ${name}; its log follows" >&2
        cat "${WORK_ROOT}/case-${name}.log" >&2
        # Its run must not keep the cluster from the cases after it.
        mkdir -p "${WORK_ROOT}/failed-${name}"
        stop_run "e2e-${name}-${stamp}" "${WORK_ROOT}/failed-${name}" >/dev/null 2>&1 || true
      fi
    done
  done
  (( failed == 0 ))
}
