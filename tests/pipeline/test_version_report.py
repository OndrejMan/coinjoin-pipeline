"""What a compare-versions report says of the versions, and the lines they leave over mainnet."""

from __future__ import annotations

import json


from exporters.version_rows import analysis_rows, load_rows, save_rows
from exporters.version_rows import main as version_rows_main


def coin(value: int, event: str, wallet: str = "w") -> dict:
    return {"value": value, "mix_event_type": event, "wallet_name": wallet}


def transaction(event: str = "MIX_ENTER") -> dict:
    return {"inputs": {"0": coin(5, event)}, "outputs": {"0": coin(4, "MIX_LEAVE"), "10": coin(1, "MIX_STAY")}}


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
