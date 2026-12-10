"""compare-versions: which configurations it accepts and the jobs it renders."""

from __future__ import annotations

from coinjoin_pipeline.node.stage import Stage


def test_only_the_emulation_comes_from_the_stored_run(tmp_path):
    settings = {
        "stage": "s",
        "run_id": "stored-1",
        "run_prefix": "s3://b/compare",
        "input_prefix": "s3://b/stored-1",
        "endpoint": "e",
        "credentials": "c",
        "profile": "p",
    }
    stage = Stage(settings, tmp_path)  # type: ignore[arg-type]
    assert stage.source("coinjoin_emulator_data/data/btc-node") == "s3://b/stored-1/coinjoin_emulator_data/data/btc-node"
    assert stage.source(".pipeline/exporters") == "s3://b/compare/.pipeline/exporters"
    assert stage.source("versions/blocksci-v1/blocksci-analysis_data").startswith("s3://b/compare/")
