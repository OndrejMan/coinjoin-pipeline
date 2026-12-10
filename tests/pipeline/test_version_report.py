"""What a compare-versions report says of the versions, and the lines they leave over mainnet."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from exporters import version_comparison as comparison
from exporters.common import sha256_json
from exporters.version_rows import Row, analysis_rows, load_rows, save_rows
from exporters.version_rows import main as version_rows_main


def coin(value: int, event: str, wallet: str = "w") -> dict:
    return {"value": value, "mix_event_type": event, "wallet_name": wallet}


def transaction(event: str = "MIX_ENTER") -> dict:
    return {"inputs": {"0": coin(5, event)}, "outputs": {"0": coin(4, "MIX_LEAVE"), "10": coin(1, "MIX_STAY")}}


def write_baseline(run_dir: Path, stage: str, coinjoins: dict) -> None:
    path = run_dir / "versions" / stage / "coinjoin-analysis_data" / "coinjoin_tx_info.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"coinjoins": coinjoins}))


def plan(*stages: str, component: str = "coinjoin-analysis", kind: str = "emulation", expected=()) -> dict:
    versions = [
        {"stage": stage, "version": stage, "image": "image", "source": None, "data_from": None, "of": None}
        for stage in stages
    ]
    for version in versions:
        if version["stage"].endswith("-data-v1"):
            version["of"] = version["stage"][: -len("-data-v1")]
    return {
        "run_id": "compare-1",
        "source": {"kind": kind, "run_id": "stored-1"},
        "coinjoin_type": "wasabi2",
        "expected": list(expected),
        "components": {component: versions},
    }


@pytest.fixture
def labels(monkeypatch):
    monkeypatch.setattr(comparison, "producer_labels", lambda *_: ({"a": True, "b": True, "c": False}, None))


def test_equal_versions_are_identical(tmp_path, labels):
    for stage in ("v1", "v2"):
        write_baseline(tmp_path, stage, {"a": transaction()})
    report, _ = comparison.compare(tmp_path, plan("v1", "v2"))
    assert report["result"] == "identical"
    assert comparison.summary_lines(report)[0] == "coinjoin-analysis: v1 and v2 agree on all 1 CoinJoins"
    assert report["components"]["coinjoin-analysis"]["versions"][0]["against_labels"] == {
        "true_positives": 1,
        "false_positives": 0,
        "false_negatives": 1,
        "out_of_scope_detected": 0,
        "out_of_scope_detected_txids": [],
    }


def test_unpinned_registry_image_is_visible_in_both_reports(tmp_path, labels):
    settings = plan("v1", "v2", "v3")
    versions = settings["components"]["coinjoin-analysis"]
    versions[0]["image"] = "docker://example/analysis@sha256:" + "a" * 64
    versions[1]["image"] = "docker://example/analysis:latest"
    versions[2]["image"] = "/path/to/analysis.sif"
    for version in versions:
        write_baseline(tmp_path, version["stage"], {"a": transaction()})
    report, _ = comparison.compare(tmp_path, settings)
    pinned, tagged, local = report["components"]["coinjoin-analysis"]["versions"]
    assert pinned["notes"] == local["notes"] == []
    assert "Unpinned image docker://example/analysis:latest" in tagged["notes"][0]
    assert tagged["notes"][0] in comparison.render_markdown(report)
    assert report["result"] == "identical"


def test_version_scoring_distinguishes_unknown_and_out_of_scope_from_negative(tmp_path, monkeypatch):
    labels = {"a": True, "b": False, "c": None}
    monkeypatch.setattr(comparison, "producer_labels", lambda *_: (labels, None))
    write_baseline(tmp_path, "v1", {"a": transaction()})
    write_baseline(tmp_path, "v2", {txid: transaction() for txid in ("a", "b", "c", "z")})
    report, details = comparison.compare(tmp_path, plan("v1", "v2"))
    score = report["components"]["coinjoin-analysis"]["versions"][1]["against_labels"]
    assert score == {
        "true_positives": 1,
        "false_positives": 1,
        "false_negatives": 0,
        "out_of_scope_detected": 1,
        "out_of_scope_detected_txids": ["z"],
    }
    rounds = {item["txid"]: item for item in details["v2"]["rounds"]}
    assert rounds["b"]["is_coinjoin"] is False
    assert "is_coinjoin" not in rounds["c"] and "is_coinjoin" not in rounds["z"]
    markdown = comparison.render_markdown(report)
    assert "missed | out of scope |" in markdown
    assert "| v2 | `image` | 4 | 1 | 1 | 0 | 1 |" in markdown


def test_a_missing_round_and_another_classification_differ(tmp_path, labels):
    write_baseline(tmp_path, "v1", {"a": transaction(), "b": transaction()})
    write_baseline(tmp_path, "v2", {"a": transaction("MIX_REMIX"), "c": transaction()})
    report, details = comparison.compare(tmp_path, plan("v1", "v2"))
    item = report["components"]["coinjoin-analysis"]["comparisons"][0]
    assert report["result"] == "different"
    assert item["differences"]["rounds"]["count"] == 2
    assert item["differences"]["coins"]["count"] == 1
    assert item["differences"]["coins"]["cause"] == "code"
    # The emulator's label says which version is right about each round.
    assert {(row["txid"], row["only_in"], row["is_coinjoin"]) for row in details["v2"]["rounds"]} == {
        ("b", "reference", True),
        ("c", "version", False),
    }
    assert "correct | wrong | missed" in comparison.render_markdown(report)


def test_an_expected_kind_of_difference_passes(tmp_path, labels):
    write_baseline(tmp_path, "v1", {"a": transaction()})
    write_baseline(tmp_path, "v2", {"a": transaction("MIX_REMIX")})
    assert comparison.compare(tmp_path, plan("v1", "v2", expected=["coins"]))[0]["result"] == "expected-differences"


def test_a_reference_without_coinjoins_compares_nothing(tmp_path, labels):
    for stage in ("v1", "v2"):
        write_baseline(tmp_path, stage, {})
    with pytest.raises(comparison.ComparisonError, match="nothing to compare"):
        comparison.compare(tmp_path, plan("v1", "v2"))


def test_the_command_writes_its_report_before_it_fails(tmp_path, labels):
    write_baseline(tmp_path, "v1", {"a": transaction()})
    write_baseline(tmp_path, "v2", {"b": transaction()})
    (tmp_path / comparison.PLAN_FILE).parent.mkdir()
    (tmp_path / comparison.PLAN_FILE).write_text(json.dumps(plan("v1", "v2")))
    assert comparison.main(["--run-dir", str(tmp_path)]) == comparison.EXIT_DIFFERENT
    directory = tmp_path / "versionComparison_data"
    assert json.loads((directory / "version_comparison.json").read_text())["summary"][-1] == "result: different"
    with gzip.open(directory / "v2-differences.jsonl.gz", "rt") as handle:
        assert len(handle.readlines()) == 2
    assert (directory / "version_comparison.md").is_file()


def write_rows(run_dir: Path, stage: str, rows: dict[str, Row], data: str, height: int = 9) -> None:
    directory = run_dir / "versions" / stage / "version-rows_data"
    save_rows(rows, directory / "wasabi2.tsv.gz")
    record = {
        "input": {"last_processed_height": height, "scanner_sha256": {"Wasabi2CoinJoins.txt": "a" * 64}},
        "protocols": ["wasabi2"],
        "data": {"wasabi2/false_cjtxs.json": sha256_json(data)},
    }
    (directory / "version.json").write_text(json.dumps(record))


@pytest.mark.parametrize("missing", ["scanner_sha256", "wasabi2.tsv.gz"])
def test_missing_scanner_fingerprints_or_outputs_stop_comparison(tmp_path, missing):
    for stage in ("v1", "v2"):
        write_rows(tmp_path, stage, {"a": Row("x")}, "one")
        directory = tmp_path / "versions" / stage / "version-rows_data"
        if missing == "scanner_sha256":
            (directory / "version.json").write_text('{"input": {}}')
        else:
            (directory / missing).unlink()
    with pytest.raises(comparison.ComparisonError, match="missing"):
        comparison.compare(tmp_path, plan("v1", "v2", kind="mainnet"))


def test_the_run_with_the_references_data_tells_code_from_data(tmp_path):
    write_rows(tmp_path, "v1", {"a": Row("x"), "b": Row("x")}, "one")
    # The code changes a's coins and b's coordinator; the newer lists reject b.
    write_rows(tmp_path, "v2", {"a": Row("y"), "b": Row("x", "", True, "kruw")}, "two")
    write_rows(tmp_path, "v2-data-v1", {"a": Row("y"), "b": Row("x", "", False, "kruw")}, "one")
    report, _ = comparison.compare(tmp_path, plan("v1", "v2", "v2-data-v1", kind="mainnet"))
    section = report["components"]["coinjoin-analysis"]
    assert len(section["comparisons"]) == 1
    differences = section["comparisons"][0]["differences"]
    assert {name: kind["cause"] for name, kind in differences.items()} == {
        "coins": "code",
        "false-positives": "data",
        "coordinators": "code",
    }
    assert differences["coordinators"]["by"] == {"wasabi2, unassigned → kruw": 1}
    assert section["comparisons"][0]["data_files_differ"] is True


@pytest.mark.parametrize("stage", ["v1", "v2-data-v1"])
@pytest.mark.parametrize("replacement", [
    None, {}, {"file": "bad digest"}, {"file": "b" * 64}, {"wasabi2/false_cjtxs.json": "b" * 64},
])
def test_control_must_use_the_references_curated_files(tmp_path, stage, replacement):
    for name in ("v1", "v2", "v2-data-v1"):
        write_rows(tmp_path, name, {"a": Row("x")}, "new" if name == "v2" else "reference")
    path = tmp_path / "versions" / stage / "version-rows_data/version.json"
    record = json.loads(path.read_text())
    if replacement is None:
        del record["data"]
    else:
        record["data"] = replacement
    path.write_text(json.dumps(record))
    with pytest.raises(comparison.ComparisonError, match="curated data"):
        comparison.compare(tmp_path, plan("v1", "v2", "v2-data-v1", kind="mainnet"))


def test_versions_over_different_data_are_refused(tmp_path):
    write_rows(tmp_path, "v1", {"a": Row("x")}, "one", height=9)
    write_rows(tmp_path, "v2", {"a": Row("x")}, "one", height=10)
    with pytest.raises(comparison.ComparisonError, match="read different data"):
        comparison.compare(tmp_path, plan("v1", "v2", kind="mainnet"))


@pytest.mark.parametrize("change", ["detection", "manifest", "legacy", "postmix"])
def test_scanner_inputs_are_checked_before_attributing_differences(tmp_path, monkeypatch, change):
    from unittest.mock import Mock

    from coinjoin_pipeline.node import version_jobs
    from coinjoin_pipeline.node.stage import StageFailure

    name = "Wasabi2CoinJoins.txt"
    postmix = "Wasabi2PostMixTxs.txt"
    manifest = {"run_id": "sync", "last_processed_height": 123, "files": {name: 1, postmix: 1}}
    if change != "legacy":
        manifest["list_sha256"] = {name: hashlib.sha256(b"a").hexdigest()}

    def curated(_stage, work, _settings):
        root = work / "curated"
        (root / "wasabi2").mkdir(parents=True)
        (root / "wasabi2/txid_coord.json").write_text("{}")
        return root

    monkeypatch.setattr(version_jobs, "copy_curated", curated)
    monkeypatch.setattr(version_jobs.analyzer_jobs, "parse_protocols", Mock())

    def run(version):
        stage = Mock(work=tmp_path / "versions" / version, scratch=tmp_path / version)
        stage.work.mkdir(parents=True)
        stage.settings = {"dumplings_uri": "s3://bucket/scanner"}
        stage.image_binds = []

        def download(source, destination, **_kwargs):
            if source.endswith("manifest.json"):
                Path(destination).write_text(json.dumps(manifest))
            else:
                different = version == "v2"
                (Path(destination) / name).write_bytes(b"b" if different and change in ("detection", "legacy") else b"a")
                (Path(destination) / postmix).write_bytes(b"y" if different and change == "postmix" else b"x")

        stage.storage.copy.side_effect = download
        stage.storage.cat_json.return_value = {} if change == "manifest" and version == "v2" else manifest
        output = stage.scratch / "dumplings-work/rows/wasabi2.tsv.gz"
        stage.singularity.side_effect = lambda *a, **kw: save_rows({"a": Row("x")}, output)
        version_jobs.version_rows(stage)

    run("v1")
    if change in ("detection", "manifest"):
        with pytest.raises(StageFailure, match="checksums" if change == "detection" else "changed during download"):
            run("v2")
    else:
        run("v2")
        with pytest.raises(comparison.ComparisonError, match="read different data"):
            comparison.compare(tmp_path, plan("v1", "v2", kind="mainnet"))


def write_blocksci(root: Path, stage: str, **overrides) -> None:
    path = root / "versions" / stage / "blocksci-analysis_data" / "blocksci_analysis.json"
    path.parent.mkdir(parents=True)
    artifact = {
        "mode": "emulator",
        "run_id": "stored-1",
        "parameters": {"coinjoin_type": "wasabi2"},
        "integration_diagnostics": {
            "status": "not_ok",  # image digests unavailable
            "chain": {"status": "ok", "blocksci_chain_height": 1038},
            "target_txids": {"status": "ok", "total": 2},
        },
        "records": {"a": {"inputs": [{"value": 5, "address": "x"}], "outputs": []}},
        "mix_events": {"a": {"inputs": ["MIX_ENTER"], "outputs": []}},
        "predicted_address_clusters": {"x": "1"},
        **overrides,
    }
    path.write_text(json.dumps(artifact))


@pytest.mark.parametrize("failure", ["address", "lookup", "count", "index"])
def test_failed_address_lookup_cannot_make_two_partial_cluster_maps_agree(tmp_path, labels, monkeypatch, failure):
    from exporters.blocksci_export import detector

    def read(field, address, value):
        if address == "y" and field == failure:
            raise RuntimeError("cluster read error")
        return value

    class Cluster:
        def __init__(self, address):
            self.address = address

        def address_count(self):
            return read("count", self.address, 2)

        @property
        def index(self):
            return read("index", self.address, 1)

    chain = SimpleNamespace(address_from_string=lambda a: read("address", a, a))
    manager = SimpleNamespace(cluster_with_address=lambda a: read("lookup", a, Cluster(a)))
    monkeypatch.setattr(detector, "_require_blocksci", lambda: SimpleNamespace(Blockchain=lambda _: chain))
    monkeypatch.setattr(detector, "_run_coinjoin_clustering", lambda *_: manager)
    assignments, error = detector.export_blocksci_cluster_assignments_for_addresses(
        tmp_path / "config", ["x", "y"], ["a"], tmp_path
    )
    assert assignments is None
    assert "cluster read error" in error
    for stage in ("v1", "v2"):
        write_blocksci(tmp_path, stage, predicted_address_clusters=assignments, cluster_export_error=error)
    with pytest.raises(comparison.ComparisonError, match="cluster read error"):
        comparison.compare(tmp_path, plan("v1", "v2", component="blocksci", expected=["clusters"]))


def test_blocksci_versions_compare_events_and_clusters(tmp_path, labels):
    write_blocksci(tmp_path, "v1", predicted_address_clusters={"x": "1", "y": "1", "z": "2"})
    # The same clusters under other numbers.
    write_blocksci(tmp_path, "v2", predicted_address_clusters={"x": "7", "y": "7", "z": "9"})
    assert comparison.compare(tmp_path, plan("v1", "v2", component="blocksci"))[0]["result"] == "identical"
    write_blocksci(
        tmp_path, "v3",
        mix_events={"a": {"inputs": ["MIX_REMIX"], "outputs": []}},
        predicted_address_clusters={"x": "1", "y": "2", "z": "2"},
    )
    report, _ = comparison.compare(tmp_path, plan("v1", "v3", component="blocksci"))
    differences = report["components"]["blocksci"]["comparisons"][0]["differences"]
    assert {name: kind["count"] for name, kind in differences.items()} == {"coins": 1, "clusters": 2}


def test_what_one_blocksci_version_lacks_is_not_compared(tmp_path, labels):
    reason = "This BlockSci build does not expose the binding"
    write_blocksci(tmp_path, "mine")
    write_blocksci(
        tmp_path, "upstream", mix_events=None, predicted_address_clusters=None,
        mix_events_error=reason, cluster_export_error=reason,
    )
    report, _ = comparison.compare(tmp_path, plan("upstream", "mine", component="blocksci"))
    assert report["result"] == "identical"
    assert report["components"]["blocksci"]["comparisons"][0]["not_compared"] == ["coins", "clusters"]
    assert "one of them lacks coins, clusters" in comparison.summary_lines(report)[0]


@pytest.mark.parametrize("reference", ["healthy", "unsupported", "failed"])
@pytest.mark.parametrize("field", ["mix_events_error", "cluster_export_error"])
def test_failed_blocksci_feature_invalidates_comparison(tmp_path, labels, reference, field):
    reasons = {"unsupported": "This BlockSci build does not expose the binding", "failed": "runtime failure"}
    write_blocksci(tmp_path, "v1", **{field: reasons.get(reference)})
    write_blocksci(tmp_path, "v2", **{field: "runtime failure"})
    with pytest.raises(comparison.ComparisonError, match="runtime failure"):
        comparison.compare(tmp_path, plan("v1", "v2", component="blocksci", expected=["coins", "clusters"]))


def test_no_detections_is_a_difference_not_a_classifier_error(tmp_path, labels):
    write_blocksci(tmp_path, "v1")
    write_blocksci(
        tmp_path, "v2", records={}, mix_events=None, predicted_address_clusters=None,
        mix_events_error="BlockSci detected no CoinJoins to classify.",
        cluster_export_error="BlockSci detected no CoinJoins to cluster around.",
    )
    report, _ = comparison.compare(tmp_path, plan("v1", "v2", component="blocksci"))
    assert report["result"] == "different"


@pytest.mark.parametrize("check", ["chain", "target_txids"])
def test_failed_blocksci_index_check_invalidates_even_identical_detections(tmp_path, labels, check):
    write_blocksci(tmp_path, "v1")
    diagnostics = {
        "chain": {"status": "ok", "blocksci_chain_height": 1037, "max_exported_block_height": 1038},
        "target_txids": {"status": "ok", "total": 2},
    }
    diagnostics[check]["status"] = "not_ok"
    write_blocksci(tmp_path, "v2", integration_diagnostics=diagnostics)
    with pytest.raises(comparison.ComparisonError, match=f"v2.*{check}") as error:
        comparison.compare(tmp_path, plan("v1", "v2", component="blocksci"))
    if check == "chain":
        assert "1037" in str(error.value) and "1038" in str(error.value)


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"run_id": "other"}, "expected emulation"),
        ({"integration_diagnostics": None}, "chain"),
        ({"mix_events": {}}, "incomplete"),
        ({"mix_events": {"a": {"inputs": [], "outputs": []}}}, "incomplete"),
        ({"predicted_address_clusters": None}, "missing BlockSci"),
    ],
)
def test_incomplete_or_unrelated_analysis_is_refused(tmp_path, labels, overrides, reason):
    for stage in ("v1", "v2"):
        write_blocksci(tmp_path, stage, **overrides)
    with pytest.raises(comparison.ComparisonError, match=reason):
        comparison.compare(tmp_path, plan("v1", "v2", component="blocksci"))


def test_a_round_dumplings_gives_another_protocol_is_a_difference(tmp_path, labels):
    for stage, protocol in (("v1", "wasabi2"), ("v2", "other")):
        path = tmp_path / "versions" / stage / "dumplings_data" / "dumplings_detection.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"coinjoins": {"a": protocol}}))
    report, _ = comparison.compare(tmp_path, plan("v1", "v2", component="dumplings"))
    section = report["components"]["dumplings"]
    assert section["comparisons"][0]["differences"]["rounds"]["count"] == 2
    assert [version["against_labels"]["true_positives"] for version in section["versions"]] == [1, 0]


def test_a_scanner_gives_the_rounds_outside_the_blocks_after_the_compared_one(tmp_path):
    scanner = tmp_path / "Scanner"
    scanner.mkdir()
    for name in ("Wasabi2CoinJoins", "WasabiCoinJoins", "SamouraiCoinJoins", "OtherCoinJoins"):
        (scanner / f"{name}.txt").write_text("")
    # The third field is the position in the block, which says nothing of the height.
    (scanner / "Wasabi2CoinJoins.txt").write_text("a:::old:::3992:::1:::x\nb:::later:::1:::1:::x\n")
    (tmp_path / "later").write_text("later\n")
    arguments = ["dumplings", str(scanner), str(tmp_path)]
    assert version_rows_main([*arguments, "--exclude-blocks", str(tmp_path / "later")]) == 0
    assert set(load_rows(tmp_path / "wasabi2.tsv.gz")) == {"a"}
    assert version_rows_main(arguments) == 0
    assert set(load_rows(tmp_path / "wasabi2.tsv.gz")) == {"a", "b"}
    assert load_rows(tmp_path / "other.tsv.gz") == {}


def test_shared_index_checkpoint_is_verified_before_scanning(tmp_path, monkeypatch):
    from exporters import version_blocksci

    class Chain:
        def __len__(self):
            return 8

        def __getitem__(self, height):
            return SimpleNamespace(height=height, hash="a" * 64)

        def filter_coinjoin_txes_raw(self, *_):
            pytest.fail("scan started with the wrong checkpoint")

    monkeypatch.setattr(version_blocksci, "blocksci", SimpleNamespace(Blockchain=lambda *_: Chain()))
    args = ["--run-dir", str(tmp_path), "--max-block", "7", "--expected-block-hash", "b" * 64]
    with pytest.raises(ValueError, match="does not match checkpoint"):
        version_blocksci.main(args)
    assert not (tmp_path / "version-rows_data").exists()
    monkeypatch.setattr(Chain, "filter_coinjoin_txes_raw", lambda *_: [])
    assert version_blocksci.main([*args[:-1], "a" * 64]) == 0


def test_blocksci_rows_hold_every_protocol_the_version_knows(tmp_path, monkeypatch):
    from exporters import version_blocksci

    event = SimpleNamespace(name="MIX_ENTER")

    class Transaction:
        hash, inputs, outputs = "a", [SimpleNamespace(value=5)], [SimpleNamespace(value=4)]

    tx = Transaction()

    class Chain:
        def __init__(self, _config, blocks=10):
            self.blocks = blocks

        def __len__(self):
            return self.blocks

        def __getitem__(self, height):
            return SimpleNamespace(height=height, hash=f"{height:064x}")

        def filter_coinjoin_txes_raw(self, start, stop, protocol, min_inputs=None):
            if protocol == "ashigaru":
                raise ValueError("unknown protocol")
            return [tx] if (start, stop, protocol, min_inputs) == (0, 8, "wasabi2", 15) else []

        def classify_coinjoin_mix_events(self, rounds):
            return {tx: {"inputs": [event], "outputs": [event]} for tx in rounds}

    monkeypatch.setattr(version_blocksci, "blocksci", SimpleNamespace(Blockchain=Chain))
    arguments = ["--run-dir", str(tmp_path), "--max-block", "7", "--min-input-count", "15"]
    assert version_blocksci.main(arguments) == 0
    rows = tmp_path / "version-rows_data"
    assert load_rows(rows / "wasabi2.tsv.gz")["a"].summary == "input:MIX_ENTER=5;output:MIX_ENTER=4"
    assert load_rows(rows / "joinmarket.tsv.gz") == {}
    assert load_rows(rows / "ashigaru.tsv.gz") == {}
    record = json.loads((rows / "version.json").read_text())
    expected = {"input": {"height": 7, "hash": f"{7:064x}"}, "lacks": [], "notes": ["ashigaru: unknown protocol"]}
    assert record == expected

    # The upstream BlockSci detects the same rounds but classifies no coin.
    del Chain.classify_coinjoin_mix_events
    assert version_blocksci.main(arguments) == 0
    assert load_rows(rows / "wasabi2.tsv.gz") == {"a": Row("")}
    assert json.loads((rows / "version.json").read_text())["lacks"] == ["coins"]


@pytest.mark.parametrize("error", [RuntimeError("detector failure"), ValueError("bad index"), TypeError("bad call")])
def test_one_failed_protocol_stops_the_whole_blocksci_scan(tmp_path, monkeypatch, error):
    from exporters import version_blocksci

    class Chain:
        def __len__(self):
            return 10

        def __getitem__(self, height):
            return SimpleNamespace(height=height, hash=f"{height:064x}")

        def filter_coinjoin_txes_raw(self, start, stop, protocol, min_inputs=None):
            if protocol == "joinmarket":
                raise error
            return [SimpleNamespace(hash="a")] if protocol == "wasabi2" else []

    monkeypatch.setattr(version_blocksci, "blocksci", SimpleNamespace(Blockchain=lambda _: Chain()))
    with pytest.raises(type(error), match=str(error)):
        version_blocksci.main(["--run-dir", str(tmp_path)])
    rows = tmp_path / "version-rows_data"
    assert "a" in load_rows(rows / "wasabi2.tsv.gz")
    assert not (rows / "version.json").exists()


def test_isolated_round_is_included_with_or_without_the_raw_filter():
    from exporters.version_blocksci import protocol_rows

    class Chain:
        def __len__(self):
            return 1

        def __getitem__(self, height):
            return SimpleNamespace(txes=[SimpleNamespace(hash="isolated", is_wasabi2_coinjoin_with_input_count=lambda n: n == 5)])

        def filter_coinjoin_txes(self, *args):
            return []  # No direct links.

        def filter_coinjoin_txes_raw(self, *args):
            return self[0].txes

    assert protocol_rows(Chain(), "wasabi2", 5) == {"isolated": Row("")}
    del Chain.filter_coinjoin_txes_raw
    assert protocol_rows(Chain(), "wasabi2", 5) == {"isolated": Row("")}
    assert protocol_rows(Chain(), "wasabi2", 15) == {}


def test_upstream_scans_all_protocol_properties_in_one_pass(tmp_path, monkeypatch):
    from exporters import version_blocksci

    seen = []
    tx = SimpleNamespace(
        hash="isolated",
        is_wasabi1_coinjoin=False,
        is_wasabi2_coinjoin_with_input_count=lambda n: n == 5,
        is_whirlpool_coinjoin=False,
        is_ashigaru_coinjoin=False,
        is_joinmarket_coinjoin=True,
    )

    class Chain:
        def __len__(self):
            return 2

        def __getitem__(self, height):
            seen.append(height)
            return SimpleNamespace(txes=[tx] if height else [], height=height, hash="a" * 64)

    monkeypatch.setattr(version_blocksci, "blocksci", SimpleNamespace(Blockchain=lambda _: Chain()))
    assert version_blocksci.main(["--run-dir", str(tmp_path), "--min-input-count", "5"]) == 0
    assert seen == [1, 0, 1]  # Check the tip before scanning both blocks.
    rows = tmp_path / "version-rows_data"
    assert load_rows(rows / "wasabi2.tsv.gz") == load_rows(rows / "joinmarket.tsv.gz") == {"isolated": Row("")}


@pytest.mark.parametrize("partial", [False, True])
def test_mainnet_classification_must_cover_every_detected_round_and_coin(partial):
    from exporters.version_blocksci import protocol_rows

    class Transaction:
        hash, inputs, outputs = "tx", [SimpleNamespace(value=1)], []

    class Chain:
        def __len__(self):
            return 1

        def filter_coinjoin_txes_raw(self, *args):
            return [Transaction()]

        def classify_coinjoin_mix_events(self, rounds):
            return {rounds[0]: {"inputs": [], "outputs": []}} if partial else {}

    with pytest.raises(ValueError, match="Incomplete liquidity"):
        protocol_rows(Chain(), "wasabi2", None)


def test_classifier_error_cannot_be_mistaken_for_an_unsupported_detector():
    from exporters.version_blocksci import protocol_rows

    class Chain:
        def __len__(self):
            return 1

        def filter_coinjoin_txes_raw(self, *args):
            return [object()]

        def classify_coinjoin_mix_events(self, rounds):
            raise ValueError("unknown protocol")

    with pytest.raises(ValueError, match="unknown protocol"):
        protocol_rows(Chain(), "wasabi2", None)


@pytest.mark.parametrize("component", ["blocksci", "dumplings"])
def test_comparison_refuses_two_equally_incomplete_scans(tmp_path, component):
    for stage in ("v1", "v2"):
        write_rows(tmp_path, stage, {"a": Row("x")}, "one")
    with pytest.raises(comparison.ComparisonError, match="wasabi1.tsv.gz"):
        comparison.compare(tmp_path, plan("v1", "v2", component=component, kind="mainnet", expected=["rounds"]))


def test_rows_survive_their_file(tmp_path):
    source = tmp_path / "coinjoin_tx_info.json"
    source.write_text(json.dumps({"coinjoins": {"a": transaction(), "b": transaction("MIX_REMIX")}}))
    false, coordinators = tmp_path / "false.json", tmp_path / "coordinators.json"
    false.write_text(json.dumps({"manual": ["b"]}))
    coordinators.write_text(json.dumps({"kruw": ["a"]}))
    rows = analysis_rows(source, false, coordinators)
    assert rows["a"].digest != rows["b"].digest
    assert (rows["a"].coordinator, rows["b"].false_positive) == ("kruw", True)
    assert rows["a"].summary == "input:MIX_ENTER=5;output:MIX_LEAVE=4;output:MIX_STAY=1"
    save_rows(rows, tmp_path / "rows.tsv.gz")
    assert load_rows(tmp_path / "rows.tsv.gz") == rows
