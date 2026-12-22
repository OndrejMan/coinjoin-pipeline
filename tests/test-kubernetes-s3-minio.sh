#!/usr/bin/env bash
# End-to-end S3-compatible full-run: the launching command hands the run to a PBS
# job, which starts the Kubernetes emulation, waits for its upload to a local MinIO
# bucket and submits the PBS analyzers, which download and upload through the same
# bucket. MinIO and the cluster's API are reached through the Docker bridge gateway,
# so one endpoint URL and one kubeconfig work from the host (the launch, the checks),
# from k3d pods (uploader egress) and from the PBS container (the driving job, s5cmd).
#
# After the plain run come the control cases of support/s3-conductor-cases.sh
# (detach, cancel and resume, a retried emulation, stop); E2E_CONDUCTOR_CASES=0 skips them.
# Before them, compare-versions compares the analyzers with themselves over the run.
# E2E_LAB_SCRIPT adds the Scenario Lab's test over the same rig, E2E_LAB_ONLY=1 runs only that.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
# shellcheck source=tests/support/local-images.sh
source "${SCRIPT_DIR}/support/local-images.sh"
# shellcheck source=tests/support/pbs-images.sh
source "${SCRIPT_DIR}/support/pbs-images.sh"
# shellcheck source=tests/support/s3-conductor-cases.sh
source "${SCRIPT_DIR}/support/s3-conductor-cases.sh"
PBS_SUPPORT_ROOT="${PBS_SUPPORT_ROOT:-${SCRIPT_DIR}/support/pbs}"
PBS_HELPER="${PBS_HELPER:-${PBS_SUPPORT_ROOT}/local-pbs.sh}"
PBS_ENV="${PBS_ENV:-${PBS_SUPPORT_ROOT}/pbs-env.sh}"
ENGINE="${1:-wasabi}"

if [[ "${ENGINE}" != "wasabi" ]]; then
  echo "Usage: $0 [wasabi]  (the S3-compatible e2e currently runs the Wasabi scenario only)" >&2
  exit 2
fi

for command in docker k3d kubectl python3 timeout; do
  command -v "${command}" >/dev/null 2>&1 || {
    echo "FAIL: required command not found: ${command}" >&2
    exit 2
  }
done
docker info >/dev/null 2>&1 || {
  echo "FAIL: Docker daemon is not reachable by the current user." >&2
  exit 2
}
[[ -x "${PBS_HELPER}" ]] || { echo "FAIL: PBS helper not found: ${PBS_HELPER}" >&2; exit 2; }
[[ -f "${PBS_ENV}" ]] || { echo "FAIL: PBS environment not found: ${PBS_ENV}" >&2; exit 2; }

RUN_TOKEN="$(TZ=Europe/Prague date +%Y%m%dT%H%M%S%Z)-$$-${RANDOM}"
RESOURCE_ID="${GITHUB_RUN_ID:-$$}"
STORAGE_BASE="${PBS_TEST_STORAGE_ROOT:-/storage/github-runner}"
[[ -d "${STORAGE_BASE}" && -w "${STORAGE_BASE}" ]] || {
  echo "FAIL: pre-provisioned writable storage is required: ${STORAGE_BASE}" >&2
  exit 2
}
WORK_ROOT="$(mktemp -d "${STORAGE_BASE}/k3d-s3-${ENGINE}-${RUN_TOKEN}.XXXXXX")"
LOGS_ROOT="${WORK_ROOT}/emulation_logs"
CLUSTER_NAME="${CLUSTER_NAME:-cj-s3-${RESOURCE_ID}}"
NAMESPACE="${NAMESPACE:-cj-s3-$$}"
PBS_CONTAINER_NAME="${PBS_CONTAINER_NAME:-pbs-s3-itest-${RESOURCE_ID}}"
MINIO_CONTAINER_NAME="${MINIO_CONTAINER_NAME:-minio-s3-itest-${RESOURCE_ID}}"
HOST_KUBECONFIG="${WORK_ROOT}/kubeconfig-host.yaml"
IMAGE_PREFIX="${IMAGE_PREFIX:-ghcr.io/ondrejman/}"
# Locally built pods are imported into k3d. Never substitute a public
# manifest for a local build that happens to carry the published tag.
if [[ -z "${SKIP_LOCAL_IMAGE_BUILD:-}" && "${IMAGE_PREFIX}" == ghcr.io/* ]]; then
  IMAGE_PREFIX="localhost/coinjoin-test/"
fi
UPLOADER_IMAGE="${UPLOADER_IMAGE:-}"
COINJOIN_EMULATOR_IMAGE="${COINJOIN_EMULATOR_IMAGE:-ghcr.io/ondrejman/emulator-manager:latest}"
# support/local-images.sh reads COINJOIN_EMULATOR_SOURCE_DIR; COINJOIN_EMULATOR_ROOT
# is the older name for the same checkout and is still honoured.
COINJOIN_EMULATOR_SOURCE_DIR="${COINJOIN_EMULATOR_SOURCE_DIR:-${COINJOIN_EMULATOR_ROOT:-${PROJECT_DIR}/../coinjoin-emulator}}"
export COINJOIN_EMULATOR_SOURCE_DIR
BTC_NODE_SOURCE_IMAGE="${BTC_NODE_IMAGE:-}"
# minio/minio is gone from Docker Hub and quay.io/minio/minio needs a login;
# pgsty/minio is the community rebuild with the same entrypoint and CLI.
MINIO_IMAGE="${MINIO_IMAGE:-pgsty/minio:RELEASE.2026-08-04T00-00-00Z}"
RESULT_DIR="${TEST_RESULT_DIR:-${PROJECT_DIR}/emulation_logs/_test-results/kubernetes-s3-minio-${RUN_TOKEN}}"
KEEP_WORK="${KEEP_TEST_WORK:-0}"
KUBERNETES_S3_TIMEOUT="${KUBERNETES_S3_TIMEOUT:-240m}"
# A Wasabi wallet creates only after it has downloaded the complete filter
# chain. A loaded k3d node can take longer than the emulator's 900-second
# default, so give this intentionally heavyweight integration test headroom.
COINJOIN_DISTRIBUTOR_STARTUP_TIMEOUT="${COINJOIN_DISTRIBUTOR_STARTUP_TIMEOUT:-1800}"
# Keep the test chain at the historical main-branch depth.  Wasabi downloads
# its complete filter chain before creating the distributor wallet; 201 blocks
# provide mature coinbases without consuming the distributor timeout on ~1000
# initial filters.
COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT="${COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT:-201}"
KUBERNETES_DIAGNOSTICS_FILE="${WORK_ROOT}/kubernetes-diagnostics.txt"
PIPELINE_OUTPUT_FILE="${WORK_ROOT}/pipeline-output.log"
# The work root is deleted on exit, so a failed run would otherwise leave no
# trace of why the pipeline exited - the frontend's "[ERROR] ..." line lives in
# the pipeline output, not in the Kubernetes diagnostics. Keep both outside it.
# Resolved before EMULATION_LOGS_DIR is repointed at the run-local LOGS_ROOT.
FAILED_LOGS_DIR="${TEST_FAILED_LOGS_DIR:-${EMULATION_LOGS_DIR:-${PROJECT_DIR}/emulation_logs}/_failed}"
S3_ENDPOINT_URL=""
COINJOIN_EMULATOR_SOURCE_IMAGE="${COINJOIN_EMULATOR_IMAGE}"
K3D_UPLOADER_IMAGE="coinjoin-pipeline-uploader-s3-e2e:${RUN_TOKEN}"
K3D_COINJOIN_EMULATOR_IMAGE="coinjoin-emulator-s3-e2e:${RUN_TOKEN}"
K3D_BTC_NODE_IMAGE="coinjoin-btc-node-s3-e2e:${RUN_TOKEN}"
# Optional offline mode for analyzer images. Apptainer cannot see Docker's
# local tag store, so local images are exported into the PBS shared workspace.
PBS_BLOCKSCI_LOCAL_IMAGE="${PBS_BLOCKSCI_LOCAL_IMAGE:-}"
PBS_COINJOIN_ANALYSIS_LOCAL_IMAGE="${PBS_COINJOIN_ANALYSIS_LOCAL_IMAGE:-}"
# The Dumplings stage runs only when both of its images are local builds: the published
# Dumplings image may predate its regtest options.
PBS_DUMPLINGS_LOCAL_IMAGE="${PBS_DUMPLINGS_LOCAL_IMAGE:-}"
PBS_DUMPLINGS_CORE_LOCAL_IMAGE="${PBS_DUMPLINGS_CORE_LOCAL_IMAGE:-}"
DUMPLINGS_STAGE=0
[[ -n "${PBS_DUMPLINGS_LOCAL_IMAGE}" && -n "${PBS_DUMPLINGS_CORE_LOCAL_IMAGE}" ]] && DUMPLINGS_STAGE=1
# The report job runs in a stock public Python image. Unlike the two analyzers
# it has no local build here, so pull it once on the host and hand Apptainer a
# docker-archive: otherwise every run of this test depends on a Docker Hub pull
# from inside the PBS container, rate limits included.
PBS_UNIFIED_REPORT_LOCAL_IMAGE="${PBS_UNIFIED_REPORT_LOCAL_IMAGE:-$(tr -d '[:space:]' <"${PROJECT_DIR}/container/unified-report.image")}"
PBS_IMAGE_ARGS=()

SCENARIO="${SCENARIO:-overactive-local.json}"
# The report names the run after the scenario's own "name" field.
EXPECTED_SCENARIO="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["name"])' "${PROJECT_DIR}/scenarios/${SCENARIO}")"
EXPECTED_COINJOIN_TYPE="wasabi2"
RUN_ID="e2e-$(TZ=Europe/Prague date +%Y%m%dt%H%M%S%Z)-$$"
BUCKET="coinjoin-e2e"
ARTIFACT_URI="s3://${BUCKET}/runs"
S3_PROFILE="coinjoin"
MINIO_ROOT_USER="e2e-access-key"
MINIO_ROOT_PASSWORD="e2e-secret-key-${RUN_TOKEN}"
CREDENTIALS_FILE="${WORK_ROOT}/s3-credentials"
# The run is launched as the Lab launches it: with an owner and a planned quota on its Job.
E2E_OWNER="e2e-owner"
E2E_PLANNED_QUOTA='{"requests.cpu":"4","requests.memory":"8589934592","pods":"20"}'
OUR_SELECTOR="app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=${RUN_ID},coinjoin.owner=${E2E_OWNER}"
# A Secret of another owner under the same run ID, planted while the run is on: the race that
# the occupied-run-ID preflight cannot catch. The run's cleanup must leave it alone.
FOREIGN_SECRET="e2e-foreign-${RESOURCE_ID}"
OBSERVED_DIR="${WORK_ROOT}/observed"
OBSERVER_PID=""

s5() {
  s5cmd --credentials-file "${CREDENTIALS_FILE}" --profile "${S3_PROFILE}" \
    --endpoint-url "${S3_ENDPOINT_URL}" "$@"
}

ensure_source_image() {
  local image="$1"
  if docker image inspect "${image}" >/dev/null 2>&1; then
    echo "Using existing source image ${image}."
    return 0
  fi

  echo "Pulling missing source image ${image}..."
  docker pull "${image}"
}

dump_kubernetes_diagnostics() {
  {
    echo "Kubernetes S3 workflow failed; collecting diagnostics for namespace ${NAMESPACE}..."
    if [[ ! -s "${HOST_KUBECONFIG}" ]]; then
      echo "Kubeconfig is unavailable: ${HOST_KUBECONFIG}"
    else
      kubectl --kubeconfig "${HOST_KUBECONFIG}" get jobs,pods -n "${NAMESPACE}" -o wide || true
      echo "===== namespace events ====="
      kubectl --kubeconfig "${HOST_KUBECONFIG}" get events -n "${NAMESPACE}" \
        --sort-by=.metadata.creationTimestamp || true
      local pod
      while IFS= read -r pod; do
        [[ -n "${pod}" ]] || continue
        echo "===== description: ${pod} ====="
        kubectl --kubeconfig "${HOST_KUBECONFIG}" describe -n "${NAMESPACE}" "${pod}" || true
        echo "===== final 200 log lines: ${pod} ====="
        kubectl --kubeconfig "${HOST_KUBECONFIG}" logs -n "${NAMESPACE}" \
          "${pod}" --all-containers --tail=200 --timestamps || true
      done < <(kubectl --kubeconfig "${HOST_KUBECONFIG}" get pods -n "${NAMESPACE}" \
        -o name 2>/dev/null || true)
    fi
    # The bucket disappears with MinIO at exit, and with it the logs of the driving and analyzer jobs.
    local run stage
    for run in "${RUN_ID}" "${CONTROL_RUN_IDS[@]}"; do
      echo "===== bucket contents of ${run} ====="
      s5 ls "${ARTIFACT_URI}/${run}/*" || true
      echo "===== last 150 lines of the conductor log of ${run} ====="
      s5 cat "${ARTIFACT_URI}/${run}/.pipeline/conductor/log" 2>/dev/null | tail -n 150 || true
      for stage in coinjoin-analysis blocksci unified-report; do
        echo "===== last 150 lines of logs/${stage}.pbs.log of ${run} ====="
        s5 cat "${ARTIFACT_URI}/${run}/logs/${stage}.pbs.log" 2>/dev/null | tail -n 150 || true
      done
    done
    echo "===== PBS job history ====="
    qstat -x 2>/dev/null || true
  } >"${KUBERNETES_DIAGNOSTICS_FILE}" 2>&1
  cat "${KUBERNETES_DIAGNOSTICS_FILE}" >&2
}

archive_failure_artifacts() {
  local timestamp
  timestamp="$(TZ=UTC date +%Y%m%dT%H%M%S.%NZ)"
  mkdir -p "${FAILED_LOGS_DIR}" || return 0
  [[ -s "${PIPELINE_OUTPUT_FILE}" ]] && cp "${PIPELINE_OUTPUT_FILE}" \
    "${FAILED_LOGS_DIR}/${timestamp}-kubernetes-s3-pipeline.log"
  [[ -s "${KUBERNETES_DIAGNOSTICS_FILE}" ]] && cp "${KUBERNETES_DIAGNOSTICS_FILE}" \
    "${FAILED_LOGS_DIR}/${timestamp}-kubernetes-s3-diagnostics.log"
  return 0
}

cleanup() {
  local status=$?
  trap - EXIT
  [[ -z "${OBSERVER_PID}" ]] || kill "${OBSERVER_PID}" 2>/dev/null || true
  if (( status != 0 )); then
    dump_kubernetes_diagnostics || true
    archive_failure_artifacts || true
  fi
  if [[ -n "${RESULT_DIR}" ]]; then
    mkdir -p "${RESULT_DIR}/${ENGINE}"
    for artifact in unified_report.json coinjoin_tx_info.json liquidity_dataset.json liquidity_events.csv; do
      [[ -s "${WORK_ROOT}/results/${artifact}" ]] \
        && cp "${WORK_ROOT}/results/${artifact}" "${RESULT_DIR}/${ENGINE}/"
    done
    [[ -s "${KUBERNETES_DIAGNOSTICS_FILE}" ]] \
      && cp "${KUBERNETES_DIAGNOSTICS_FILE}" "${RESULT_DIR}/${ENGINE}/"
    [[ -s "${PIPELINE_OUTPUT_FILE}" ]] \
      && cp "${PIPELINE_OUTPUT_FILE}" "${RESULT_DIR}/${ENGINE}/"
    for artifact in "${WORK_ROOT}"/case-*.log; do
      [[ -s "${artifact}" ]] && cp "${artifact}" "${RESULT_DIR}/${ENGINE}/"
    done
    find "${RESULT_DIR}" -type d -empty -delete 2>/dev/null || true
  fi
  docker rm -f "${PBS_CONTAINER_NAME}" >/dev/null 2>&1 || true
  docker rm -f "${MINIO_CONTAINER_NAME}" >/dev/null 2>&1 || true
  if [[ "${KEEP_CLUSTER:-0}" != 1 ]]; then
    k3d cluster delete "${CLUSTER_NAME}" >/dev/null 2>&1 || true
  fi
  docker image rm "${K3D_UPLOADER_IMAGE}" "${K3D_COINJOIN_EMULATOR_IMAGE}" "${K3D_BTC_NODE_IMAGE}" \
    >/dev/null 2>&1 || true
  if [[ "${KEEP_WORK}" != 1 ]]; then
    rm -rf "${WORK_ROOT}"
  else
    echo "Keeping test work directory: ${WORK_ROOT}" >&2
  fi
  exit "${status}"
}
trap cleanup EXIT

# Recover from an interrupted previous run without touching unrelated resources.
k3d cluster delete "${CLUSTER_NAME}" >/dev/null 2>&1 || true
docker rm -f "${PBS_CONTAINER_NAME}" "${MINIO_CONTAINER_NAME}" >/dev/null 2>&1 || true

mkdir -p "${LOGS_ROOT}" "${WORK_ROOT}/bin" "${WORK_ROOT}/results"
chmod 0777 "${WORK_ROOT}" "${LOGS_ROOT}"

ensure_source_image "${COINJOIN_EMULATOR_SOURCE_IMAGE}"
if ! docker run --rm --entrypoint sh "${COINJOIN_EMULATOR_SOURCE_IMAGE}" -c \
  'grep -q COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT /app/manager/engine/engine_base.py && grep -q "ports.get(container_port, container_port)" /app/manager/engine/engine_base.py && grep -q KUBERNETES_IMAGE_PULL_POLICY /app/manager/driver/kubernetes.py'; then
  echo "FAIL: emulator image ${COINJOIN_EMULATOR_SOURCE_IMAGE} is stale for this S3 test." >&2
  echo "      Rebuild it from ${COINJOIN_EMULATOR_SOURCE_DIR}:" >&2
  echo "      docker build -t ${COINJOIN_EMULATOR_SOURCE_IMAGE} ${COINJOIN_EMULATOR_SOURCE_DIR}" >&2
  exit 2
fi

# The uploader image replaces the retired wrapper image in the cluster: it
# backs both the prefix-preflight and uploader containers of the emulation Job.
if [[ -z "${UPLOADER_IMAGE}" ]]; then
  UPLOADER_IMAGE="coinjoin-pipeline-uploader:${RUN_TOKEN}"
  echo "Building the uploader image ${UPLOADER_IMAGE}..."
  docker build -t "${UPLOADER_IMAGE}" \
    -f "${PROJECT_DIR}/container/uploader.Dockerfile" "${PROJECT_DIR}/container"
else
  ensure_source_image "${UPLOADER_IMAGE}"
fi
if [[ -n "${BTC_NODE_SOURCE_IMAGE}" ]]; then
  ensure_source_image "${BTC_NODE_SOURCE_IMAGE}"
  docker tag "${BTC_NODE_SOURCE_IMAGE}" "${K3D_BTC_NODE_IMAGE}"
else
  [[ -f "${COINJOIN_EMULATOR_SOURCE_DIR}/containers/btc-node/Dockerfile" ]] || {
    echo "FAIL: btc-node Dockerfile not found under ${COINJOIN_EMULATOR_SOURCE_DIR}" >&2
    exit 2
  }
  echo "Building the current local btc-node image ${K3D_BTC_NODE_IMAGE}..."
  docker build -t "${K3D_BTC_NODE_IMAGE}" "${COINJOIN_EMULATOR_SOURCE_DIR}/containers/btc-node"
fi
if ! docker run --rm --entrypoint sh "${K3D_BTC_NODE_IMAGE}" -c \
  'grep -q COINJOIN_INITIAL_BLOCK_COUNT /home/bitcoin/mine.sh'; then
  echo "FAIL: btc-node image ${K3D_BTC_NODE_IMAGE} lacks the S3 test startup controls." >&2
  exit 2
fi
docker tag "${UPLOADER_IMAGE}" "${K3D_UPLOADER_IMAGE}"
docker tag "${COINJOIN_EMULATOR_SOURCE_IMAGE}" "${K3D_COINJOIN_EMULATOR_IMAGE}"

if [[ -n "${PBS_BLOCKSCI_LOCAL_IMAGE}" ]]; then
  export_pbs_docker_archive "${PBS_BLOCKSCI_LOCAL_IMAGE}" blocksci images.blocksci
fi
if [[ -n "${PBS_COINJOIN_ANALYSIS_LOCAL_IMAGE}" ]]; then
  export_pbs_docker_archive \
    "${PBS_COINJOIN_ANALYSIS_LOCAL_IMAGE}" coinjoin-analysis images.coinjoin_analysis
fi
if (( DUMPLINGS_STAGE )); then
  export_pbs_docker_archive "${PBS_DUMPLINGS_LOCAL_IMAGE}" dumplings dumplings.image
  export_pbs_docker_archive "${PBS_DUMPLINGS_CORE_LOCAL_IMAGE}" dumplings-core dumplings.core_image
  PBS_IMAGE_ARGS+=(stages.dumplings=true)
else
  # A full-run over S3 scans with Dumplings by default; without both local images it is left out.
  PBS_IMAGE_ARGS+=(stages.dumplings=false)
fi
if [[ -n "${PBS_UNIFIED_REPORT_LOCAL_IMAGE}" ]]; then
  docker image inspect "${PBS_UNIFIED_REPORT_LOCAL_IMAGE}" >/dev/null 2>&1 \
    || docker pull "${PBS_UNIFIED_REPORT_LOCAL_IMAGE}"
  export_pbs_docker_archive \
    "${PBS_UNIFIED_REPORT_LOCAL_IMAGE}" unified-report images.unified_report
fi

echo "Extracting s5cmd from ${UPLOADER_IMAGE} for the host and the PBS container..."
S5CMD_SOURCE_CONTAINER="$(docker create "${UPLOADER_IMAGE}")"
docker cp "${S5CMD_SOURCE_CONTAINER}:/usr/local/bin/s5cmd" "${WORK_ROOT}/bin/s5cmd"
docker rm -f "${S5CMD_SOURCE_CONTAINER}" >/dev/null
chmod 0755 "${WORK_ROOT}/bin/s5cmd"
export PATH="${WORK_ROOT}/bin:${PATH}"

GATEWAY="${CONTAINER_KUBE_HOST:-$(docker network inspect bridge --format '{{(index .IPAM.Config 0).Gateway}}')}"
echo "Starting MinIO ${MINIO_CONTAINER_NAME} published on the bridge gateway ${GATEWAY}..."
docker run -d --name "${MINIO_CONTAINER_NAME}" \
  -e MINIO_ROOT_USER="${MINIO_ROOT_USER}" \
  -e MINIO_ROOT_PASSWORD="${MINIO_ROOT_PASSWORD}" \
  -p 9000 "${MINIO_IMAGE}" server /data >/dev/null
MINIO_PORT="$(docker port "${MINIO_CONTAINER_NAME}" 9000/tcp | head -n 1 | awk -F: '{print $NF}')"
S3_ENDPOINT_URL="http://${GATEWAY}:${MINIO_PORT}"

# 0644: the PBS jobs run as pbsuser inside the rig container; the credentials
# are throwaway test values scoped to this MinIO instance.
umask 022
printf '[%s]\naws_access_key_id = %s\naws_secret_access_key = %s\n' \
  "${S3_PROFILE}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >"${CREDENTIALS_FILE}"

echo "Waiting for MinIO readiness at ${S3_ENDPOINT_URL}..."
for _ in $(seq 1 60); do
  if s5 ls >/dev/null 2>&1; then break; fi
  sleep 2
done
s5 ls >/dev/null || { echo "FAIL: MinIO did not become ready" >&2; exit 1; }
s5 mb "s3://${BUCKET}" >/dev/null

echo "Creating k3d cluster ${CLUSTER_NAME} (no shared storage needed in S3 mode)..."
local_images_build "${ENGINE}" "${PROJECT_DIR}/scenarios/${SCENARIO}"

# The job that drives the run reaches the API server from the PBS container, through the
# bridge gateway, so the server's certificate has to name that address too. Three agents:
# every node offers the host's CPUs, and two of the control runs request more than three
# nodes do (support/s3-conductor-cases.sh).
k3d cluster create "${CLUSTER_NAME}" \
  --servers 1 --agents "${K3D_AGENTS:-3}" --wait --timeout "${K3D_WAIT_TIMEOUT:-240s}" \
  --k3s-arg "--tls-san=${GATEWAY}@server:*"
echo "Importing wrapper, emulator, and btc-node images into ${CLUSTER_NAME}..."
k3d image import --cluster "${CLUSTER_NAME}" \
  "${K3D_UPLOADER_IMAGE}" "${K3D_COINJOIN_EMULATOR_IMAGE}" "${K3D_BTC_NODE_IMAGE}"
# k3d exits 0 even when containerd rejects the tarball (e.g. "content digest
# ... not found" when Docker's containerd image store is enabled). Verify the
# images actually landed on a node, otherwise the job pod would hang in
# Init:ImagePullBackOff until the outer timeout fires ~90 min later.
SERVER_NODE="k3d-${CLUSTER_NAME}-server-0"
for image in "${K3D_UPLOADER_IMAGE}" "${K3D_COINJOIN_EMULATOR_IMAGE}" "${K3D_BTC_NODE_IMAGE}"; do
  if ! docker exec "${SERVER_NODE}" crictl images 2>/dev/null | grep -qF "${image%:*}"; then
    echo "FAIL: image ${image} was not imported into ${CLUSTER_NAME} (k3d import silently failed)." >&2
    echo "      If Docker uses the containerd image store, disable it: set" >&2
    echo "      '{\"features\":{\"containerd-snapshotter\":false}}' in /etc/docker/daemon.json and restart docker." >&2
    exit 1
  fi
done
UPLOADER_IMAGE="${K3D_UPLOADER_IMAGE}"
COINJOIN_EMULATOR_IMAGE="${K3D_COINJOIN_EMULATOR_IMAGE}"
COINJOIN_BTC_NODE_IMAGE="${K3D_BTC_NODE_IMAGE}"
KUBERNETES_IMAGE_PULL_POLICY="${KUBERNETES_IMAGE_PULL_POLICY:-IfNotPresent}"
# One kubeconfig for the host and the PBS container: k3d publishes the API port on every
# host address, and its own file names 0.0.0.0, which inside a container is the container.
k3d kubeconfig get "${CLUSTER_NAME}" | sed "s#https://0\.0\.0\.0:#https://${GATEWAY}:#" >"${HOST_KUBECONFIG}"
grep -q "server: https://${GATEWAY}:" "${HOST_KUBECONFIG}" || {
  echo "FAIL: the k3d kubeconfig does not name the API server as expected" >&2
  exit 1
}
local_images_import "${CLUSTER_NAME}"
kubectl --kubeconfig "${HOST_KUBECONFIG}" wait node --all --for=condition=Ready --timeout=240s

# No Secret is provisioned: without artifacts.secret_name the frontend creates the run's
# own from the credentials file and deletes it after the upload, as on MetaCentrum.
kubectl --kubeconfig "${HOST_KUBECONFIG}" create namespace "${NAMESPACE}"

export PBS_CONTAINER_NAME PBS_WORKDIR_HOST="${WORK_ROOT}" PBS_WORKDIR_CONTAINER="${WORK_ROOT}"
"${PBS_HELPER}" start
source "${PBS_ENV}"
# OpenPBS jobs run with a minimal PATH that includes /usr/bin but not
# necessarily /usr/local/bin, even though the container's interactive shell
# sees both. Install the local test binary where compute jobs can resolve it.
docker cp "${WORK_ROOT}/bin/s5cmd" "${PBS_CONTAINER_NAME}:/usr/bin/s5cmd"
docker exec -u root "${PBS_CONTAINER_NAME}" chmod 0755 /usr/bin/s5cmd
# The job that drives the run runs the pipeline on the node and talks to the cluster from there.
docker exec -u pbsuser "${PBS_CONTAINER_NAME}" bash -lc \
  "python3.12 -c 'import yaml' && kubectl --kubeconfig '${HOST_KUBECONFIG}' -n '${NAMESPACE}' auth can-i create jobs >/dev/null" || {
  echo "FAIL: the PBS container cannot drive a run: it needs Python 3.12 with PyYAML and kubectl" >&2
  echo "      (rebuild the image with ${PBS_HELPER} build) and a route to the cluster's API server." >&2
  exit 1
}

export PBS_CLIENT_WORKDIR="${WORK_ROOT}"
export EMULATION_LOGS_DIR="${LOGS_ROOT}"
export COINJOIN_EMULATOR_IMAGE
EMULATION_JOB_ARGS=(
  "kubernetes.distributor_startup_timeout=${COINJOIN_DISTRIBUTOR_STARTUP_TIMEOUT}"
  "kubernetes.btc_node_image=${COINJOIN_BTC_NODE_IMAGE}"
  "kubernetes.image_pull_policy=${KUBERNETES_IMAGE_PULL_POLICY}"
)
if [[ -n "${COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT:-}" ]]; then
  EMULATION_JOB_ARGS+=("kubernetes.btc_node_initial_block_count=${COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT}")
fi

# The Scenario Lab's own end-to-end test over this rig: its frontend program and its queue
# job drive runs through the pipeline here. E2E_LAB_SCRIPT is that test's entry point in a
# scenario-lab checkout (scripts/e2e-rig.sh); it reads the rig from the environment.
run_lab_script() {
  echo "Running the Scenario Lab's end-to-end test over this rig..."
  export E2E_RIG_WORK_ROOT="${WORK_ROOT}" E2E_RIG_KUBECONFIG="${HOST_KUBECONFIG}" E2E_RIG_NAMESPACE="${NAMESPACE}"
  export E2E_RIG_ARTIFACT_URI="${ARTIFACT_URI}" E2E_RIG_ENDPOINT="${S3_ENDPOINT_URL}" E2E_RIG_PROFILE="${S3_PROFILE}"
  export E2E_RIG_CREDENTIALS="${CREDENTIALS_FILE}" E2E_RIG_PBS_CONTAINER="${PBS_CONTAINER_NAME}"
  export E2E_RIG_PIPELINE="${PROJECT_DIR}" E2E_RIG_IMAGE_PREFIX="${IMAGE_PREFIX}"
  export E2E_RIG_SETTINGS="$(printf '%s\n' "${EMULATION_JOB_ARGS[@]}" "${PBS_IMAGE_ARGS[@]}" "images.uploader=${UPLOADER_IMAGE}" "images.emulator=${COINJOIN_EMULATOR_IMAGE}")"
  bash "${E2E_LAB_SCRIPT}"
}
# E2E_LAB_ONLY=1 runs that test alone over the rig, for work on the Lab's side.
if [[ "${E2E_LAB_ONLY:-0}" == 1 ]]; then
  run_lab_script
  exit 0
fi

# Records the run's objects while it is on, each once it is complete: the Job, the temporary
# Secret once the Job owns it, and the emulator's pods. Then it plants the foreign Secret.
kubernetes_get() {
  kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" get "$@" -o json 2>/dev/null
}
capture_once() {  # <file> <python condition on the list "items"> <kubectl get arguments...>
  local file="$1" condition="$2"
  shift 2
  [[ -s "${file}" ]] && return 0
  kubernetes_get "$@" >"${file}.tmp" || return 1
  if python3 -c "import json, sys; items = json.load(open(sys.argv[1]))['items']; sys.exit(0 if (${condition}) else 1)" \
    "${file}.tmp"; then
    mv "${file}.tmp" "${file}"
  else
    rm -f "${file}.tmp"
    return 1
  fi
}
observe_run_objects() {
  mkdir -p "${OBSERVED_DIR}"
  local deadline=$((SECONDS + 5400))
  while (( SECONDS < deadline )); do
    capture_once "${OBSERVED_DIR}/job.json" "items" job -l "${OUR_SELECTOR}" || true
    capture_once "${OBSERVED_DIR}/secret.json" "items and items[0]['metadata'].get('ownerReferences')" \
      secret -l "${OUR_SELECTOR}" || true
    capture_once "${OBSERVED_DIR}/emulator-pods.json" "len(items) >= 2" \
      pod -l "app.kubernetes.io/managed-by=coinjoin-emulator,coinjoin.run-id=${RUN_ID}" || true
    if [[ -s "${OBSERVED_DIR}/secret.json" && ! -e "${OBSERVED_DIR}/foreign-planted" ]]; then
      kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" create secret generic "${FOREIGN_SECRET}" \
        --from-literal=owner=someone-else >/dev/null \
        && kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" label secret "${FOREIGN_SECRET}" \
          app.kubernetes.io/name=coinjoin-s3 "coinjoin.run-id=${RUN_ID}" coinjoin.owner=someone-else >/dev/null \
        && touch "${OBSERVED_DIR}/foreign-planted"
    fi
    [[ -s "${OBSERVED_DIR}/job.json" && -s "${OBSERVED_DIR}/emulator-pods.json" \
      && -e "${OBSERVED_DIR}/foreign-planted" ]] && return 0
    sleep 5
  done
}
observe_run_objects &
OBSERVER_PID=$!

echo "Running the S3-compatible full-run for run ${RUN_ID}..."
# The S3 emulation settings both launches share; the second one emulates only.
S3_EMULATION_SETTINGS=(
  "engine=${ENGINE}" "scenario=${SCENARIO}"
  "kubernetes.namespace=${NAMESPACE}"
  "kubernetes.kubeconfig=${HOST_KUBECONFIG}" "kubernetes.image_prefix=${IMAGE_PREFIX}"
  "artifacts.uri=${ARTIFACT_URI}" "artifacts.endpoint_url=${S3_ENDPOINT_URL}"
  "artifacts.credentials_file=${CREDENTIALS_FILE}" "artifacts.profile=${S3_PROFILE}"
  "images.uploader=${UPLOADER_IMAGE}" "kubernetes.owner=${E2E_OWNER}"
)
python3 "${PROJECT_DIR}/tests/support/experiment.py" "${WORK_ROOT}/full-run.yaml" \
  action=full-run "${S3_EMULATION_SETTINGS[@]}" "kubernetes.planned_quota=${E2E_PLANNED_QUOTA}" \
  "${EMULATION_JOB_ARGS[@]}" stages.analysis=true stages.blocksci=true min_input_count=15 \
  "${PBS_IMAGE_ARGS[@]}" pbs.ncpus=2 pbs.mem=4gb pbs.scratch=2gb pbs.walltime=00:30:00 emulation_timeout=10800
python3 "${PROJECT_DIR}/tests/support/experiment.py" "${WORK_ROOT}/emulate.yaml" \
  action=emulate "${S3_EMULATION_SETTINGS[@]}"
set +e
(
  cd "${PROJECT_DIR}"
  PYTHONPATH="${PROJECT_DIR}/src:${PROJECT_DIR}/pipeline${PYTHONPATH:+:${PYTHONPATH}}" \
    timeout --foreground "${KUBERNETES_S3_TIMEOUT}" \
    python3 -m coinjoin_pipeline.cli run "${WORK_ROOT}/full-run.yaml" --run-id "${RUN_ID}"
) 2>&1 | tee "${PIPELINE_OUTPUT_FILE}"
PIPELINE_STATUS=${PIPESTATUS[0]}
set -e
(( PIPELINE_STATUS == 0 )) || exit "${PIPELINE_STATUS}"

wait "${OBSERVER_PID}" 2>/dev/null || true
OBSERVER_PID=""

echo "Verifying the run's Kubernetes objects..."
leftover="$(kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" get secret -l "${OUR_SELECTOR}" -o name)"
[[ -z "${leftover}" ]] || {
  echo "FAIL: the run's temporary S3 Secret outlived the upload: ${leftover}" >&2
  exit 1
}
[[ -e "${OBSERVED_DIR}/foreign-planted" ]] || {
  echo "FAIL: the observer never saw the run's Job and owned Secret, so no foreign Secret was planted" >&2
  exit 1
}
kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" get secret "${FOREIGN_SECRET}" -o name >/dev/null || {
  echo "FAIL: the run's cleanup deleted another owner's Secret that carries the same run ID" >&2
  exit 1
}
# The published emulator gains the owner label with its next release; check it where it exists.
EMULATOR_LABELS_OWNER=0
if docker run --rm --entrypoint grep "${COINJOIN_EMULATOR_SOURCE_IMAGE}" -q COINJOIN_RUN_OWNER \
  /app/manager/driver/kubernetes.py; then
  EMULATOR_LABELS_OWNER=1
else
  echo "NOTE: ${COINJOIN_EMULATOR_SOURCE_IMAGE} predates the owner label; its pods are not checked for it"
fi
python3 - "${OBSERVED_DIR}" "${E2E_OWNER}" "${E2E_PLANNED_QUOTA}" "${EMULATOR_LABELS_OWNER}" <<'OBSERVED' || exit 1
import json
import pathlib
import sys

observed, owner, planned = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
emulator_labels = sys.argv[4] == "1"


def items(name):
    path = observed / f"{name}.json"
    if not path.is_file():
        sys.exit(f"FAIL: the observer recorded no {name} of the run")
    return json.loads(path.read_text())["items"]


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL: {message}")


job = items("job")[0]
meta = job["metadata"]
check(meta["labels"].get("coinjoin.owner") == owner, f"Job labels {meta['labels']}")
annotation = (meta.get("annotations") or {}).get("coinjoin.io/planned-quota")
check(annotation and json.loads(annotation) == json.loads(planned), f"planned-quota annotation {annotation!r}")
template = job["spec"]["template"]
check(template["metadata"]["labels"].get("coinjoin.owner") == owner, "the Job's pod lacks the owner label")
controller = next(c for c in template["spec"]["containers"] if c["name"] == "controller")
env = {e["name"]: e.get("value") for e in controller.get("env", [])}
check(env.get("COINJOIN_RUN_OWNER") == owner, "the controller does not get COINJOIN_RUN_OWNER")

secret = items("secret")[0]
reference = secret["metadata"]["ownerReferences"][0]
check((reference["kind"], reference["name"]) == ("Job", meta["name"]), f"Secret owner {reference}")
annotations = secret["metadata"].get("annotations") or {}
check("kubectl.kubernetes.io/last-applied-configuration" not in annotations, "the Secret keeps a copy of its key")

if emulator_labels:
    pods = items("emulator-pods")
    unlabelled = [p["metadata"]["name"] for p in pods if p["metadata"]["labels"].get("coinjoin.owner") != owner]
    check(not unlabelled, f"emulator pods without the owner label: {unlabelled}")
print("The run's Job, Secret and pods carry the owner, the plan and the ownership as expected")
OBSERVED

echo "Verifying that a second launch under the same run ID is refused before it creates anything..."
set +e
(
  cd "${PROJECT_DIR}"
  # A second frontend, as another Lab would be: its own runs root has no record of this run,
  # so only the namespace can tell that the run ID is taken.
  EMULATION_LOGS_DIR="${WORK_ROOT}/second-frontend-runs" \
    PYTHONPATH="${PROJECT_DIR}/src:${PROJECT_DIR}/pipeline${PYTHONPATH:+:${PYTHONPATH}}" \
    python3 -m coinjoin_pipeline.cli run "${WORK_ROOT}/emulate.yaml" --run-id "${RUN_ID}"
) >"${WORK_ROOT}/second-launch.log" 2>&1
SECOND_STATUS=$?
set -e
if (( SECOND_STATUS == 0 )) \
  || ! grep -q "run ID ${RUN_ID} is already in use in namespace ${NAMESPACE}" "${WORK_ROOT}/second-launch.log"; then
  cat "${WORK_ROOT}/second-launch.log" >&2
  echo "FAIL: a second launch under run ID ${RUN_ID} was not refused by the occupied-run-ID preflight" >&2
  exit 1
fi
[[ -z "$(kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" get secret -l "${OUR_SELECTOR}" -o name)" ]] || {
  echo "FAIL: the refused launch still created a temporary S3 Secret" >&2
  exit 1
}
kubectl --kubeconfig "${HOST_KUBECONFIG}" -n "${NAMESPACE}" delete secret "${FOREIGN_SECRET}" >/dev/null

echo "Verifying completion markers and results in the bucket..."
for marker in .k8s/upload.done .pbs/coinjoin-analysis.done .pbs/blocksci.done .pbs/unified-report.done; do
  s5 ls "${ARTIFACT_URI}/${RUN_ID}/${marker}" >/dev/null || {
    echo "FAIL: missing completion marker ${marker}" >&2
    exit 1
  }
done
for marker in .k8s/upload.failed .pbs/coinjoin-analysis.failed .pbs/blocksci.failed .pbs/unified-report.failed; do
  if s5 ls "${ARTIFACT_URI}/${RUN_ID}/${marker}" >/dev/null 2>&1; then
    echo "FAIL: failure marker present: ${marker}" >&2
    exit 1
  fi
done
# The uploader leaves out emulation_logs.zip, a copy of coinjoin_emulator_data, and nothing else.
s5 ls "${ARTIFACT_URI}/${RUN_ID}/coinjoin_emulator_data/scenario.json" >/dev/null || {
  echo "FAIL: coinjoin_emulator_data/scenario.json was not uploaded" >&2
  exit 1
}
if s5 ls "${ARTIFACT_URI}/${RUN_ID}/coinjoin_emulator_data/emulation_logs.zip" >/dev/null 2>&1; then
  echo "FAIL: the uploader uploaded coinjoin_emulator_data/emulation_logs.zip" >&2
  exit 1
fi
# The launch record: uploaded by the launching command before it submits the driving job,
# which writes the run's outcome into it.
s5 cat "${ARTIFACT_URI}/${RUN_ID}/research_manifest.json" | python3 -c '
import json, sys
launch = json.load(sys.stdin)["host_launcher"]
assert launch["status"] == "completed" and launch["exit_code"] == 0, launch
assert launch["configuration"]["run_id"] == sys.argv[1], launch["configuration"]["run_id"]
assert any(argument.endswith("full-run.yaml") for argument in launch["user_arguments"]), launch["user_arguments"]
' "${RUN_ID}" || {
  echo "FAIL: the bucket holds no finished launch record of ${RUN_ID}" >&2
  exit 1
}

echo "Verifying the records of the job that drove the run..."
CONDUCTOR_PREFIX="${ARTIFACT_URI}/${RUN_ID}/.pipeline/conductor"
CONDUCTOR_JOB="$(conductor_job "${RUN_ID}")"
[[ -n "${CONDUCTOR_JOB}" && "${CONDUCTOR_JOB}" == "$(tr -d '[:space:]' <"${LOGS_ROOT}/${RUN_ID}/.pbs/conductor.jobid")" ]] || {
  echo "FAIL: the driving job is not recorded alike in S3 (${CONDUCTOR_JOB}) and in the run directory" >&2
  exit 1
}
s3_has "${CONDUCTOR_PREFIX}/done" && ! s3_has "${CONDUCTOR_PREFIX}/failed" || {
  echo "FAIL: the driving job ${CONDUCTOR_JOB} did not leave exactly its done marker" >&2
  exit 1
}
qstat -x -f "${CONDUCTOR_JOB}" | grep -q "Exit_status = 0" || {
  echo "FAIL: PBS does not record the driving job ${CONDUCTOR_JOB} as finished with exit status 0" >&2
  exit 1
}
s5 cat "${CONDUCTOR_PREFIX}/log" | grep -q "\[conductor\] The pipeline ended with exit code 0" || {
  echo "FAIL: the driving job's log in S3 does not hold its end" >&2
  exit 1
}
[[ "$(emulation_attempt "${RUN_ID}")" == 1 ]] || {
  echo "FAIL: the run does not record exactly one emulation attempt" >&2
  exit 1
}
# The stages were submitted from the PBS node, so only S3 tells the launching host their job IDs.
for stage in coinjoin-analysis blocksci unified-report; do
  s3_has "${ARTIFACT_URI}/${RUN_ID}/.pbs/${stage}.jobid" || {
    echo "FAIL: the job ID of stage ${stage} is not in S3" >&2
    exit 1
  }
done
# The bundle decides what the job runs: the launcher's images and scenario, not the node's defaults.
mkdir -p "${WORK_ROOT}/bundle"
s5 cp "${CONDUCTOR_PREFIX}/bundle.tar.gz" "${WORK_ROOT}/bundle.tar.gz" >/dev/null
tar -xzf "${WORK_ROOT}/bundle.tar.gz" -C "${WORK_ROOT}/bundle"
python3 - "${WORK_ROOT}/bundle" "${RUN_ID}" "${COINJOIN_EMULATOR_IMAGE}" "${UPLOADER_IMAGE}" "${EXPECTED_SCENARIO}" <<'BUNDLE' || exit 1
import json
import pathlib
import sys

bundle, run_id, emulator, uploader, scenario = pathlib.Path(sys.argv[1]), *sys.argv[2:]
experiment = json.loads((bundle / "experiment.yaml").read_text())
images = experiment["images"]
problems = [
    message
    for condition, message in (
        (experiment["run_id"] == run_id, f"run_id {experiment['run_id']!r}"),
        (experiment["scenario"] == "scenario.json", f"scenario {experiment['scenario']!r}"),
        (json.loads((bundle / "scenario.json").read_text())["name"] == scenario, "another scenario"),
        (images.get("emulator", "").startswith(emulator), f"emulator image {images.get('emulator')!r}"),
        (images.get("uploader", "").startswith(uploader), f"uploader image {images.get('uploader')!r}"),
        ((bundle / "src/coinjoin_pipeline/cli.py").is_file(), "no pipeline source"),
        ((bundle / "pipeline/exporters").is_dir(), "no exporters"),
        (json.loads((bundle / "source.json").read_text()).get("origin") == "checkout", "no source record"),
    )
    if not condition
]
if problems:
    sys.exit(f"FAIL: the conductor bundle is not what the launcher resolved: {'; '.join(problems)}")
print("The driving job ran the launcher's source, images and scenario from the bundle")
BUNDLE

s5 cp "${ARTIFACT_URI}/${RUN_ID}/coinjoinPipeline_data/unified_report.json" \
  "${WORK_ROOT}/results/unified_report.json" >/dev/null
s5 cp "${ARTIFACT_URI}/${RUN_ID}/coinjoin-analysis_data/coinjoin_tx_info.json" \
  "${WORK_ROOT}/results/coinjoin_tx_info.json" >/dev/null
for artifact in liquidity_dataset.json liquidity_events.csv; do
  s5 cp "${ARTIFACT_URI}/${RUN_ID}/coinjoinPipeline_data/${artifact}" "${WORK_ROOT}/results/${artifact}" >/dev/null
done

python3 - "${WORK_ROOT}/results" "${EXPECTED_SCENARIO}" "${EXPECTED_COINJOIN_TYPE}" "${DUMPLINGS_STAGE}" <<'PY'
import json
import math
import sys
from pathlib import Path

results = Path(sys.argv[1])
expected_scenario, expected_type, dumplings_stage = sys.argv[2:]
report = json.loads((results / "unified_report.json").read_text())
baseline = json.loads((results / "coinjoin_tx_info.json").read_text())
run = report.get("run") or {}
summary = report.get("summary") or {}
if run.get("scenario_name") != expected_scenario:
    raise SystemExit(f"FAIL: scenario {run.get('scenario_name')!r} != {expected_scenario!r}")
if run.get("coinjoin_type") != expected_type:
    raise SystemExit(f"FAIL: coinjoin type {run.get('coinjoin_type')!r} != {expected_type!r}")
if report.get("evaluation_scope") != "emulator_ground_truth":
    raise SystemExit(f"FAIL: independent emulator labels unavailable: {report.get('evaluation_scope')!r}")
label_provenance = (report.get("emulator_data") or {}).get("label_provenance") or {}
manifest = label_provenance.get("manifest")
if label_provenance.get("independent") is not True or not isinstance(manifest, str) or not manifest:
    raise SystemExit(f"FAIL: producer-label manifest was not verified: {label_provenance!r}")
chain = (report.get("integration_diagnostics") or {}).get("chain") or {}
if chain.get("status") != "ok":
    raise SystemExit(f"FAIL: BlockSci chain diagnostics are not ok: {chain!r}")
evaluations = report.get("detector_evaluations") or {}
for detector in ("blocksci", "coinjoin_analysis"):
    evaluation = evaluations.get(detector)
    if not isinstance(evaluation, dict):
        raise SystemExit(f"FAIL: {detector} has no ground-truth evaluation")
    for metric in ("precision", "recall", "f1"):
        value = evaluation.get(metric)
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not math.isfinite(value) or not 0 <= value <= 1):
            raise SystemExit(f"FAIL: {detector} has no valid {metric}: {value!r}")
baseline_coinjoins = baseline.get("coinjoins") or {}
if not baseline_coinjoins:
    raise SystemExit("FAIL: coinjoin-analysis produced no CoinJoin transactions")
if summary.get("coinjoin_analysis_coinjoins") != len(baseline_coinjoins):
    raise SystemExit(
        "FAIL: report baseline count "
        f"{summary.get('coinjoin_analysis_coinjoins')!r} != "
        f"{len(baseline_coinjoins)} CoinJoins in coinjoin_tx_info.json"
    )
if summary.get("blocksci_detected_coinjoins", 0) < 1:
    raise SystemExit("FAIL: BlockSci detected no CoinJoin transactions")
if "blocksci_agreement_rate" not in summary:
    raise SystemExit("FAIL: report has no analyzer agreement metrics")
if dumplings_stage == "1":
    dumplings = evaluations.get("dumplings")
    comparison = report.get("dumplings") or {}
    if not isinstance(dumplings, dict) or not comparison:
        raise SystemExit("FAIL: the Dumplings stage left no evaluation in the report")
    if dumplings.get("false_positives") != 0 or dumplings.get("true_positives", 0) < 1:
        raise SystemExit(f"FAIL: Dumplings over the exported chain: {dumplings!r}")
    print(
        f"PASS: Dumplings found {dumplings['true_positives']} CoinJoins, "
        f"{comparison.get('matched_by_blocksci')} of them also BlockSci"
    )
print(
    f"PASS: {expected_type} via Kubernetes→S3 (MinIO)→PBS full-run; "
    f"baseline={len(baseline_coinjoins)}, blocksci={summary['blocksci_detected_coinjoins']}"
)
PY

# Analyzers exported from local images carry the checked-out liquidity
# classification; published ones may lag behind.
LIQUIDITY_CHECKS=()
[[ -n "${PBS_BLOCKSCI_LOCAL_IMAGE}" ]] && LIQUIDITY_CHECKS+=(--require-blocksci)
[[ -n "${PBS_COINJOIN_ANALYSIS_LOCAL_IMAGE}" ]] && LIQUIDITY_CHECKS+=(--exact-baseline)
python3 "${SCRIPT_DIR}/support/check_liquidity.py" "${WORK_ROOT}/results" "${LIQUIDITY_CHECKS[@]}"

# Compare versions of the analyzers over the run just made. The second version is the same
# image under another name, so every difference would be the comparison's own.
compare_versions() {
  local id="compare-${RUN_ID}" setting key reference versions=() plain=()
  for setting in "${PBS_IMAGE_ARGS[@]}"; do
    key="${setting%%=*}" reference="${setting#*=}"
    case "${key}" in
      images.coinjoin_analysis|images.blocksci|dumplings.image)
        ln -f "${reference#docker-archive:}" "${reference#docker-archive:}.second.tar"
        key="${key#images.}" key="${key%.image}"
        versions+=("versions.${key}=[\"${reference}\", \"${reference}.second.tar\"]") ;;
      images.*|dumplings.core_image) plain+=("${setting}") ;;
    esac
  done
  (( ${#versions[@]} )) || { echo "SKIP: no local analyzer image to compare versions with"; return; }
  # The two archives are one file, so the report image stays the only further setting.
  python3 "${PROJECT_DIR}/tests/support/experiment.py" "${WORK_ROOT}/compare.yaml" \
    action=compare-versions "run_id=${id}" "engine=${ENGINE}" "coinjoin_type=${EXPECTED_COINJOIN_TYPE}" \
    "versions.source_run_id=${RUN_ID}" "${versions[@]}" "${plain[@]}" min_input_count=15 \
    "artifacts.uri=${ARTIFACT_URI}" "artifacts.endpoint_url=${S3_ENDPOINT_URL}" \
    "artifacts.credentials_file=${CREDENTIALS_FILE}" "artifacts.profile=${S3_PROFILE}" \
    pbs.ncpus=2 pbs.mem=4gb pbs.scratch=2gb pbs.walltime=00:30:00
  CJP_TIMEOUT=7200 cjp run "${WORK_ROOT}/compare.yaml"
  s5 cat "${ARTIFACT_URI}/${id}/versionComparison_data/version_comparison.json" >"${WORK_ROOT}/version_comparison.json"
  python3 - "${WORK_ROOT}/version_comparison.json" "${#versions[@]}" <<'PY_COMPARE'
import json, sys
report = json.load(open(sys.argv[1]))
assert report["result"] == "identical", report["summary"]
assert len(report["components"]) == int(sys.argv[2]), sorted(report["components"])
assert report["labels"]["available"], report["labels"]
for name, section in report["components"].items():
    for version in section["versions"]:
        assert version["coinjoins"] > 0, (name, version)
        assert version["against_labels"]["true_positives"] > 0, (name, version)
print("PASS: compare-versions over the run: " + "; ".join(report["summary"]))
PY_COMPARE
}
echo "Comparing analyzer versions over the run..."
compare_versions

if [[ "${E2E_CONDUCTOR_CASES:-1}" != 0 ]]; then
  echo "Running the control cases of the driving job..."
  run_conductor_cases
fi

if [[ -n "${E2E_LAB_SCRIPT:-}" ]]; then
  run_lab_script
fi
