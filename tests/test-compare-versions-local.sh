#!/usr/bin/env bash
# Run a whole compare-versions on this host: `cjp run` submits its jobs to a qsub that runs them
# at once, with Docker in place of Singularity and a directory in place of S3
# (tests/support/persistent-index). The versions read a stored emulation, which is only read.
#
#   COMPARE_RUN     the stored run directory (coinjoin_emulator_data/, and bitcoin_data/ for BlockSci)
#   DUMPLINGS_SAMPLE  a Scanner/ with JoinMarket CoinJoins for the mainnet part (default: temp_dumplings/Scanner)
#   COMPARE_VERSIONS  the versions section's components as YAML; by default coinjoin-analysis:local
#                   against itself, which must pass, and a copy that calls leaving coins differently
#
# Needs Docker and the images the versions name.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
run=${COMPARE_RUN:?the directory of a stored emulation}
engine=${COMPARE_ENGINE:-wasabi}
# The report needs only Python.
export REPORT_IMAGE=${COMPARE_REPORT_IMAGE:-coinjoin-analysis:local}
work=$(mktemp -d)
source "$repo/tests/support/compare-versions-rig.sh"
trap '[ -n "${KEEP:-}" ] && echo "kept $work" || rm -rf "$work"' EXIT

source_id=$(basename "$run")
source_prefix="$FAKE_S3/bucket/runs/$source_id"
mkdir -p "$source_prefix/.k8s"
for name in coinjoin_emulator_data bitcoin_data; do
    [ -d "$run/$name" ] && ln -s "$(realpath "$run/$name")" "$source_prefix/$name"
done
touch "$source_prefix/.k8s/upload.done"

mainnet=
source="  source_run_id: $source_id"
if [ -n "${COMPARE_VERSIONS:-}" ]; then
    compare custom-1 "$COMPARE_VERSIONS" || fail "the comparison was not submitted"
    cat "${FAKE_S3}/bucket/runs/custom-1/versionComparison_data/version_comparison.md" || fail "no report"
    marker custom-1 done || fail "custom comparison failed or did not finish"
    echo "PASS: no unexpected difference"
    exit 0
fi

image=coinjoin-analysis:local
changed=coinjoin-analysis:compare-changed
# The changed version gives one output of one CoinJoin another classification after its run.
docker build -q -t "$changed" - >/dev/null <<DOCKER
FROM $image
RUN printf '%s\\n' '' 'if __name__ == "__main__":' '    import glob, json' \
    '    for path in glob.glob("/runs/emulation/selected/*/coinjoin_tx_info.json"):' \
    '        data = json.load(open(path))' \
    '        outputs = data["coinjoins"][sorted(data["coinjoins"])[0]]["outputs"]' \
    '        outputs[sorted(outputs)[0]]["mix_event_type"] = "CHANGED"' \
    '        json.dump(data, open(path, "w"))' >> /opt/coinjoin-analysis/src/cj_process/parse_cj_logs.py
DOCKER
trap 'docker image rm -f "$changed" coinjoin-analysis:compare-same coinjoin-analysis:compare-lists >/dev/null 2>&1; [ -n "${KEEP:-}" ] && echo "kept $work" || rm -rf "$work"' EXIT

docker tag "$image" coinjoin-analysis:compare-same
compare same-1 "  coinjoin_analysis: ['$image', 'coinjoin-analysis:compare-same']" || fail "not submitted"
marker same-1 done || fail "equal versions must pass"
grep -q '"result": "identical"' "$(report same-1)" || fail "equal versions must be identical"
echo "OK: a version agrees with itself"

compare changed-1 "  coinjoin_analysis: ['$image', '$changed']" || fail "not submitted"
marker changed-1 failed || fail "a changed classification must fail"
grep -q '"result": "different"' "$(report changed-1)" || fail "the report must be published although the job failed"
echo "OK: one CoinJoin classified differently fails the comparison"

compare expected-1 "  coinjoin_analysis: ['$image', '$changed']
  expected: [coins]" || fail "not submitted"
marker expected-1 done || fail "an expected difference must pass"
grep -q '"result": "expected-differences"' "$(report expected-1)" || fail "an expected difference must be reported"
echo "OK: an expected difference passes"

compare missing-1 "  coinjoin_analysis: ['$image', 'coinjoin-analysis:does-not-exist']" || fail "not submitted"
if [ -e "$(report missing-1)" ]; then fail "a version that failed must leave no report"; fi
echo "OK: a version that fails leaves no comparison"

sample=${DUMPLINGS_SAMPLE:-$repo/../temp_dumplings/Scanner}
if [ ! -f "$sample/OtherCoinJoins.txt" ]; then
    echo "SKIP: no Dumplings sample for the mainnet part"
    echo PASS
    exit 0
fi
copy="$FAKE_S3/bucket/dumplings"
mkdir -p "$copy/Scanner"
cp "$sample/OtherCoinJoins.txt" "$sample/OtherCoinJoinPostMixTxs.txt" "$copy/Scanner/"
python3 -I - "$copy/Scanner" "$copy/manifest.json" <<'MANIFEST'
import json, os, sys
files = {name: os.path.getsize(os.path.join(sys.argv[1], name)) for name in os.listdir(sys.argv[1])}
json.dump({"last_processed_height": 392400, "files": files}, open(sys.argv[2], "w"))
MANIFEST
# The changed lists reject one CoinJoin more; the code is the same.
lists=coinjoin-analysis:compare-lists
txid=$(head -c 64 "$sample/OtherCoinJoins.txt")
docker build -q -t "$lists" - >/dev/null <<DOCKER
FROM $image
RUN mkdir -p /opt/coinjoin-analysis/data/joinmarket \
 && printf '{"test": ["$txid"]}' > /opt/coinjoin-analysis/data/joinmarket/false_cjtxs.json
DOCKER
source=
mainnet="dumplings_uri: s3://bucket/dumplings"
compare mainnet-1 "  coinjoin_analysis: ['$image', '$lists']" || fail "not submitted"
marker mainnet-1 failed || fail "another list of false positives must fail"
python3 -I - "$(report mainnet-1)" <<'CHECK' || fail "the report must blame the data"
import json, sys
(comparison,) = json.load(open(sys.argv[1]))["components"]["coinjoin-analysis"]["comparisons"]
kinds = comparison["differences"]
assert set(kinds) == {"false-positives"}, kinds
assert kinds["false-positives"]["cause"] == "data", kinds
assert comparison["common"] > 0
CHECK
echo "OK: mainnet versions with other curated lists differ by their data"
echo PASS
