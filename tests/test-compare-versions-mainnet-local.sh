#!/usr/bin/env bash
# Compare BlockSci and Dumplings versions as over mainnet, on this host: the chain of a stored
# emulation stands for mainnet. The test builds what a synchronization keeps of it, a BlockSci
# index, a pruned Core checkpoint and the block archive, and compares versions that read them:
#
#   BlockSci   the first version reads the kept index, the second parses one of its own from the
#              archive, and its index is deleted once it was read
#   Dumplings  one Core rebuilds the whole chain from the checkpoint and the archive (a reindex),
#              and every version scans it; the published copy is the first one
#
#   COMPARE_RUN  the stored run (bitcoin_data/ and coinjoin_emulator_data/) with CoinJoins of at
#                least COMPARE_MIN_INPUTS inputs (default 5)
#
# Needs Docker, zstd and the images below; the index directory must be on /storage.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
run=$(realpath "${COMPARE_RUN:?the directory of a stored emulation}")
engine=wasabi
export COMPARE_MIN_INPUTS=${COMPARE_MIN_INPUTS:-5}
export REPORT_IMAGE=${COMPARE_REPORT_IMAGE:-coinjoin-analysis:local}
blocksci=${BLOCKSCI_IMAGE:-ghcr.io/ondrejman/blocksci-complete:latest}
blocksci_second=${BLOCKSCI_SECOND_IMAGE:-$blocksci}
dumplings=${DUMPLINGS_IMAGE:-dumplings:sync-local}
core=${CORE_IMAGE:-bitcoin-block-archive:sync-local}
work=$(mktemp -d -p "${PBS_TEST_STORAGE_ROOT:-/storage/github-runner}" compare-versions.XXXXXX)
source "$repo/tests/support/compare-versions-rig.sh"
trap '[ -n "${KEEP:-}" ] && echo "kept $work" || rm -rf "$work"' EXIT

datadir="$run/bitcoin_data/regtest"
[ -d "$datadir/blocks" ] || { echo "FAIL: $run has no bitcoin_data/regtest/blocks" >&2; exit 2; }

echo "Building the kept index, the pruned Core checkpoint, the block archive and the published copy..."
python3 -I - "$run" "$work" "$repo" <<'PREPARE'
import hashlib, json, os, shutil, sys
from pathlib import Path
run, work, repo = map(Path, sys.argv[1:4])
sys.path.insert(0, str(repo / "src"))
from coinjoin_pipeline.node.s5client import S5Client
blocks = run / "coinjoin_emulator_data/data/btc-node"
height = max(int(path.stem.split("_")[1]) for path in blocks.glob("block_*.json"))
tip = json.loads((blocks / f"block_{height}.json").read_text())
bucket = work / "s3/bucket/mainnet"
source = run / "bitcoin_data/regtest"
# The checkpoint lacks the block file the archive holds, as after pruning.
dataset = work / "dataset"
core = dataset / "bitcoin/regtest"
shutil.copytree(source / "blocks", core / "blocks")
shutil.copytree(source / "chainstate", core / "chainstate")
block_file = core / "blocks/blk00000.dat"
content = block_file.read_bytes()
for path in (block_file, core / "blocks/rev00000.dat"):
    path.unlink()
(bucket / "blocks").mkdir(parents=True)
(bucket / "blocks/blk00000.dat").write_bytes(content)
digest = hashlib.sha256(content).hexdigest()
shared = {"file": "blk00000.dat", "size": len(content), "sha256": digest}
sidecar = {"schema_version": 1, **shared, "height_ranges": [[0, height]]}
(bucket / "blocks/blk00000.dat.json").write_text(json.dumps(sidecar))
marker = {**shared, "destination": "s3://bucket/mainnet/blocks/blk00000.dat", "mtime_ns": 1_700_000_000 * 10**9}
state = dataset / "archive-state"
state.mkdir()
(state / "blk00000.dat.json").write_text(json.dumps(marker))
client = S5Client("https://s3.example.invalid", str(work / "credentials"), "test")
metadata = {"run_id": "sync", "height": height, "hash": tip["hash"]}
members = ["bitcoin/regtest/blocks", "bitcoin/regtest/chainstate", "archive-state"]
client.replace_backup(dataset, members, "s3://bucket/mainnet/core", "checkpoint.tar.zst", metadata, 2)
shutil.rmtree(dataset)
# The published copy: the rounds coinjoin-analysis found in the emulation.
rounds = json.loads((run / "coinjoin-analysis_data/coinjoin_tx_info.json").read_text())["coinjoins"]
scanner = bucket / "dumplings/Scanner"
scanner.mkdir(parents=True)
for name in ("WasabiCoinJoins.txt", "SamouraiCoinJoins.txt", "OtherCoinJoins.txt"):
    (scanner / name).write_text("")
line = "{}:::" + "0" * 64 + ":::7:::1:::x\n"
(scanner / "Wasabi2CoinJoins.txt").write_text("".join(line.format(txid) for txid in sorted(rounds)))
(scanner / "ChainCheckpoint.json").write_text(json.dumps({"height": height, "hash": tip["hash"]}))
manifest = {
    "last_processed_height": height, "run_id": metadata["run_id"],
    "files": {path.name: path.stat().st_size for path in scanner.iterdir()},
    "list_sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in scanner.glob("*.txt")},
}
(scanner.parent / "manifest.json").write_text(json.dumps(manifest))
(work / "facts").write_text(f"{height} {tip['hash']} {len(rounds)}\n")
PREPARE
read -r height hash rounds <"$work/facts"

# The kept index, parsed as `blocksci.task: parse` does, by the first version's image.
index="$work/kept-index"
exporters="$FAKE_S3/bucket/index-state/.pipeline/exporters"
mkdir -p "$exporters" "$work/scratch-index"
cp -r "$repo/pipeline/exporters/." "$exporters/"
(cd "$repo" && uv run --frozen python tests/support/persistent-index/render_job.py parse --run-id kept-index \
    --index-dir "$index" --state-uri s3://bucket/index-state --credentials "$work/credentials" \
    --bitcoin-datadir "$datadir" --max-block "$height" --output "$work/index.sh")
FAKE_SINGULARITY_IMAGE=$blocksci SCRATCHDIR="$work/scratch-index" PBS_JOBID=index.local \
    bash "$work/index.sh" >"$work/index.out" 2>&1 || fail "the kept index was not parsed"

source="  index_root: $work/own-index
  core_backup_uri: s3://bucket/mainnet/core"
mainnet="dumplings_uri: s3://bucket/mainnet/dumplings
dumplings: {core_image: \"$core\"}
blocksci:
  index_dir: $index
  bitcoin_blocks_uri: s3://bucket/mainnet/blocks
  network: bitcoin_regtest
  max_block: $height
  expected_block_hash: $hash"
docker tag "$blocksci_second" blocksci-complete:compare-second
compare mainnet-1 "  blocksci: ['$blocksci', 'blocksci-complete:compare-second']
  dumplings: [published, '$dumplings']" || fail "not submitted"
docker image rm blocksci-complete:compare-second >/dev/null
[ -e "$(report mainnet-1)" ] || fail "no report"
cat "$FAKE_S3/bucket/runs/mainnet-1/versionComparison_data/version_comparison.md"
marker mainnet-1 done || fail "equal versions must pass"
python3 -I - "$(report mainnet-1)" "$rounds" <<'CHECK' || fail "the report is wrong"
import json, sys
report, rounds = json.load(open(sys.argv[1])), int(sys.argv[2])
assert report["result"] == "identical", report["summary"]
assert set(report["components"]) == {"blocksci", "dumplings"}
for name, section in report["components"].items():
    for version in section["versions"]:
        assert version["coinjoins"] == rounds > 0, (name, version)
CHECK
echo "OK: both BlockSci versions and both Dumplings versions found the $rounds CoinJoins"
[ -f "$index/manifest.json" ] || fail "the kept index must stay"
[ -z "$(find "$work/own-index" -type f 2>/dev/null)" ] || fail "the comparison's own index must be deleted"
echo "OK: the kept index stayed, the comparison's own one is gone"
echo PASS
