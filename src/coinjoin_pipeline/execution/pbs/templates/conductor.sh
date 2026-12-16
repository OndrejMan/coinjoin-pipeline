# Drives one S3 full-run. The lines above come from execution/conductor.py: the PBS
# header, the run's S3 coordinates and the launcher's source record.
#
# The job downloads the bundle its launcher uploaded and runs the pipeline from it with
# --drive, with the node's own Python, s5cmd and qsub after loading CONDUCTOR_MODULES for
# what the node lacks (MetaCentrum's oven: kubectl). The site names its modules without a
# version, so a job takes the newest one installed; tools-<job>.json in S3 records which. Its
# log goes to S3 every five minutes (±30 s) and at exit, continuing the previous conductor's log.
# A terminal marker is written only when the pipeline itself
# ended: a job that was cancelled, hit its walltime or lost its node leaves none, so the
# run stays resumable with --resume-run.
#
# The pipeline exits with RETRYABLE_EXIT when S3, Kubernetes or PBS failed the run rather
# than the run itself or its setup (a missing kubeconfig, credentials Kubernetes rejects:
# markers.is_setup_error). The job then drives the run again after DRIVE_RETRY_SECONDS, at most
# DRIVE_RETRIES times (the run's emulation_retries); each attempt starts from the run's
# records in S3 in a directory of its own, as a job after --resume-run does.
set -uo pipefail

# console.EXIT_RETRYABLE
RETRYABLE_EXIT=75
DRIVE_RETRY_SECONDS="${DRIVE_RETRY_SECONDS:-300}"
DRIVE_ATTEMPT=1

WORK="${SCRATCHDIR:-${TMPDIR:-/tmp}}/coinjoin-conductor.$$"
BUNDLE="$WORK/bundle"
LOG="$WORK/conductor.log"
mkdir -p "$BUNDLE" "$WORK/runs" || exit 1

s5() {
  s5cmd --credentials-file "$S3_CREDENTIALS_FILE" --profile "$S3_PROFILE" --endpoint-url "$S3_ENDPOINT_URL" "$@"
}

# A job that continues a run (--resume-run, or PBS running this one again) continues its log.
s5 cp "$CONDUCTOR_PREFIX/log" "$LOG" >/dev/null 2>&1 || : >"$LOG"

upload_log() {
  s5 cp "$LOG" "$CONDUCTOR_PREFIX/log" >/dev/null 2>&1
}

# Interrupt the timer on exit and let any in-flight upload finish before the final copy.
upload_periodically() {
  local timer
  while true; do
    sleep "$((300 + RANDOM % 61 - 30))" &
    timer=$!
    trap 'kill "$timer" 2>/dev/null; exit 0' TERM
    wait "$timer" || return
    trap 'exit 0' TERM
    upload_log
  done
}

load_modules() {
  # The site's environment modules (pbs.conductor.modules), MetaCentrum's kubectl among them. A
  # module that does not load only says so; the pipeline's own check then names what is missing.
  [ -n "$CONDUCTOR_MODULES" ] || return 0
  set +u
  type module >/dev/null 2>&1 || source /etc/profile >/dev/null 2>&1
  local name
  for name in $CONDUCTOR_MODULES; do
    module add "$name" || echo "[conductor] Module $name did not load"
  done
  set -u
}

record_tools() {
  # Which modules and kubectl this job got, as the site may name its modules without a version.
  local path version="" modules="${LOADEDMODULES:-}"
  path=$(command -v kubectl || echo none)
  if [ "$path" != none ]; then
    version=$(kubectl version --client -o json 2>/dev/null | grep -o '"gitVersion": *"[^"]*"' | head -n 1 | sed 's/.*"\([^"]*\)"$/\1/')
  fi
  echo "[conductor] kubectl: $path${version:+ ($version)}; modules: ${modules:-none}"
  printf '{"pbs_job": "%s", "host": "%s", "time": "%s", "modules": "%s", "kubectl": "%s", "kubectl_version": "%s"}\n' \
    "${PBS_JOBID:-}" "$(hostname)" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$modules" "$path" "$version" >"$WORK/tools.json"
  s5 cp "$WORK/tools.json" "$CONDUCTOR_PREFIX/tools-${PBS_JOBID:-local}.json" >/dev/null 2>&1 ||
    echo "[conductor] Could not upload the record of its tools"
}

node_python() {
  # The node's default python3 may predate the pipeline (3.9 on RHEL 9) with a newer one beside it.
  local candidate
  for candidate in python3 python3.13 python3.12 python3.11 python3.10; do
    if "$candidate" -c 'import sys, yaml; sys.exit(sys.version_info < (3, 10))' >/dev/null 2>&1; then
      PYTHON="$candidate"
      return 0
    fi
  done
  echo "[conductor] This node has no Python 3.10 or newer with PyYAML"
  return 1
}

drive() {
  echo "[conductor] PBS job ${PBS_JOBID:-<none>} on $(hostname) drives run $RUN_ID"
  s5 cp "$CONDUCTOR_PREFIX/bundle.tar.gz" "$WORK/bundle.tar.gz" >/dev/null || return 1
  tar -xzf "$WORK/bundle.tar.gz" -C "$BUNDLE" || return 1
  cd "$BUNDLE" || return 1
  export PYTHONPATH="$BUNDLE/src:$BUNDLE/pipeline" PYTHONDONTWRITEBYTECODE=1
  mkdir -p "$WORK/runs/$DRIVE_ATTEMPT" || return 1
  set -- -m coinjoin_pipeline.cli run experiment.yaml --drive --runs-root "$WORK/runs/$DRIVE_ATTEMPT"
  node_python || return 1
  "$PYTHON" "$@"
}

KILLED=0
trap 'KILLED=1' TERM INT
upload_periodically &
UPLOADER=$!

load_modules >>"$LOG" 2>&1
record_tools >>"$LOG" 2>&1

drive >>"$LOG" 2>&1
code=$?
while [ "$code" -eq "$RETRYABLE_EXIT" ] && [ "$KILLED" = 0 ] && [ "$DRIVE_ATTEMPT" -le "$DRIVE_RETRIES" ]; do
  echo "[conductor] S3, Kubernetes or PBS failed the run; driving it again in ${DRIVE_RETRY_SECONDS} s" \
    "(retry $DRIVE_ATTEMPT of $DRIVE_RETRIES)" >>"$LOG"
  upload_log
  # In the background, so that a cancelled job stops waiting at once.
  sleep "$DRIVE_RETRY_SECONDS" &
  sleeper=$!
  wait "$sleeper"
  kill "$sleeper" 2>/dev/null
  [ "$KILLED" = 1 ] && break
  DRIVE_ATTEMPT=$((DRIVE_ATTEMPT + 1))
  drive >>"$LOG" 2>&1
  code=$?
done
kill "$UPLOADER" 2>/dev/null
wait "$UPLOADER" 2>/dev/null || true

if [ "$KILLED" = 1 ]; then
  echo "[conductor] Terminated before the run ended; continue it with --resume-run" >>"$LOG"
  upload_log
  exit 143
fi
marker=failed
[ "$code" -eq 0 ] && marker=done
echo "[conductor] The pipeline ended with exit code $code; writing the $marker marker" >>"$LOG"
upload_log
date -u +%Y-%m-%dT%H:%M:%SZ >"$WORK/$marker"
if ! s5 cp "$WORK/$marker" "$CONDUCTOR_PREFIX/$marker" >>"$LOG" 2>&1; then
  upload_log
  exit 1
fi
rm -rf "$WORK"
exit "$code"
