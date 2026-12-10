"""What a compare-versions report says of the versions, and the lines they leave over mainnet."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from exporters.version_rows import Row, analysis_rows, load_rows, save_rows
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
