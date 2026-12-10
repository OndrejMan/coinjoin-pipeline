# shellcheck shell=bash
# A host without PBS, Singularity and S3 on which `cjp run` compares versions: qsub runs each job
# at once, Docker stands in for Singularity and a directory for S3 (support/persistent-index).
# Sourced by the test-compare-versions scripts, which set $repo, $work, $engine, and $source and
# $mainnet, the YAML lines that name what is compared over.

mkdir -p "$work/bin" "$work/runs"
export FAKE_S3="$work/s3" WORK="$work" PATH="$work/bin:$repo/tests/support/persistent-index:$PATH"

cat >"$work/bin/qsub" <<'QSUB'
#!/usr/bin/env bash
# Runs the job at once; a dependency that failed leaves the job out, as PBS does.
number=$(( $(cat "$WORK/jobs" 2>/dev/null || echo 0) + 1 ))
echo "$number" >"$WORK/jobs"
echo "$number.local"
for job in $(printf '%s' "$*" | grep -o '[0-9]*\.local' || true); do
    [ -e "$WORK/ended/$job" ] || exit 0
done
mkdir -p "$WORK/scratch-$number" "$WORK/ended"
script="$WORK/job-$number.sh"
cat >"$script"
if SCRATCHDIR="$WORK/scratch-$number" PBS_JOBID="$number.local" bash "$script" >"$WORK/job-$number.out" 2>&1; then
    touch "$WORK/ended/$number.local"
fi
QSUB
printf '#!/usr/bin/env bash\necho "qstat: Unknown Job Id" >&2; exit 153\n' >"$work/bin/qstat"
printf '#!/usr/bin/env bash\nexit 0\n' >"$work/bin/qdel"
chmod +x "$work/bin/"*
touch "$work/credentials"

# compare <run id> <versions as YAML>: the command's exit status, its output in <run id>.out
compare() {
    local id=$1 versions=$2
    cat >"$work/$id.yaml" <<YAML
action: compare-versions
run_id: $id
engine: $engine
coinjoin_type: $([ "$engine" = wasabi ] && echo wasabi2 || echo joinmarket)
${COMPARE_MIN_INPUTS:+min_input_count: $COMPARE_MIN_INPUTS}
artifacts: {uri: "s3://bucket/runs", endpoint_url: "https://s3.example.invalid", credentials_file: "$work/credentials", profile: test}
images: {unified_report: "$REPORT_IMAGE"}
versions:
$versions
$source
$mainnet
YAML
    (cd "$repo" && uv run --frozen cjp run "$work/$id.yaml" --runs-root "$work/runs" --detach) >"$work/$id.out" 2>&1
}

report() { echo "$FAKE_S3/bucket/runs/$1/versionComparison_data/version_comparison.json"; }
marker() { [ -e "$FAKE_S3/bucket/runs/$1/.pbs/version-comparison.$2" ]; }
fail() {
    echo "FAIL: $*"
    for log in "$work"/*.out; do echo "== $log"; tail -n 25 "$log"; done
    exit 1
}
