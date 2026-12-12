"""BlockSci detector and clustering adapters."""

from __future__ import annotations

import builtins
import importlib
import os
import sys
from collections.abc import Iterable
from operator import attrgetter, methodcaller
from pathlib import Path
from typing import Protocol, cast

from exporters.common import (
    DEFAULT_CLUSTER_MAX_DISTANCE,
    NOT_EXPOSED,
    coerce_sats,
    safe_attr,
    to_json_text,
    transaction_metrics,
)
from exporters.integration_diagnostics import Blockchain
from exporters.parameters import Detector
from exporters.report_types import IORecord, SubsetMatchingAnalysis, TransactionRecord

BLOCKSCI_REQUIRED_ATTRIBUTES = ("Blockchain", "heuristics")


class BlocksciChain(Blockchain, Protocol):
    """``blocksci.Blockchain`` methods the detector and clustering call.

    The scans and the liquidity events exist only in the fork's builds, so each caller checks
    for its binding first.
    """

    def scan_coinjoins_by_subset_matching(
        self,
        start: int,
        stop: int,
        detector: str,
        min_base_fee: int,
        percentage_fee: float,
        max_depth: int,
    ) -> tuple[Iterable[object], Iterable[object]]: ...

    def filter_coinjoin_txes_raw(self, start: int, stop: int, *args: object) -> Iterable[BlocksciTransaction]: ...

    def address_from_string(self, address: str) -> object: ...

    def classify_coinjoin_mix_events(
        self, coinjoin_txes: list[object]
    ) -> dict[object, dict[str, list[BlocksciMixEvent]]]: ...

    def __getitem__(self, height: int) -> BlocksciBlock: ...


class BlocksciMixEvent(Protocol):
    """``blocksci.MixEventType``; its name is coinjoin-analysis' MIX_EVENT_TYPE value."""

    name: str


class BlocksciBlock(Protocol):
    """A block or a transaction: both expose the hash and, for transactions, the height."""

    hash: object
    block_height: int
    txes: Iterable[BlocksciTransaction]


class BlocksciTransaction(Protocol):
    """The detector of a transaction that takes an argument; the others are properties."""

    hash: object

    def is_wasabi2_coinjoin_with_input_count(self, min_input_count: int) -> bool: ...


class ClusteringHeuristic(Protocol):
    """A BlockSci change heuristic; ``&`` composes two into one."""

    def __and__(self, other: ClusteringHeuristic) -> ClusteringHeuristic: ...


class CoinjoinHeuristics(Protocol):
    one_output_consolidation_2hops: ClusteringHeuristic
    two_equal_output_consolidation_1hop: ClusteringHeuristic


class HeuristicsNamespace(Protocol):
    coinjoin: CoinjoinHeuristics


class CoinjoinCluster(Protocol):
    index: int

    def address_count(self) -> int: ...


class CoinjoinClusterer(Protocol):
    """The ``CoinjoinClusterManager`` lookup used to read cluster assignments."""

    def cluster_with_address(self, address: object) -> CoinjoinCluster: ...


class CoinjoinClusterManagerType(Protocol):
    def create_clustering_from_txes(self, **options: object) -> CoinjoinClusterer: ...


class ClusterNamespace(Protocol):
    CoinjoinClusterManager: CoinjoinClusterManagerType


class BlocksciBindings(Protocol):
    """The compiled ``blocksci`` module surface this package uses."""

    heuristics: HeuristicsNamespace
    cluster: ClusterNamespace

    def Blockchain(self, config_path: str, max_block: int = ...) -> BlocksciChain: ...


def prepare_blocksci_import() -> None:
    """Keep legacy pycrypto imports working in Python 3 BlockSci images."""
    if not hasattr(builtins, "xrange"):
        setattr(builtins, "xrange", range)


def import_blocksci_bindings() -> BlocksciBindings:
    """Import the editable BlockSci binding without source-root shadowing.

    The complete image keeps the BlockSci checkout at ``/mnt/blocksci`` and
    installs ``blockscipy`` editable.  If ``/mnt`` is on ``sys.path``, Python's
    normal path finder treats that checkout as a namespace package named
    ``blocksci`` before the editable-install finder gets a chance to resolve
    the compiled binding.  Temporarily omit only paths with that repository
    layout; restoring the original path after import keeps the rest of the
    exporter runtime unchanged.
    """
    prepare_blocksci_import()
    original_path = sys.path[:]

    def is_blocksci_source_parent(entry: str) -> bool:
        parent = Path(entry or os.getcwd())
        candidate = parent / "blocksci"
        return (
            candidate.is_dir()
            and not (candidate / "__init__.py").is_file()
            and (candidate / "blockscipy" / "blocksci" / "__init__.py").is_file()
        )

    sys.path[:] = [entry for entry in original_path if not is_blocksci_source_parent(entry)]
    try:
        return cast(BlocksciBindings, importlib.import_module("blocksci"))
    finally:
        sys.path[:] = original_path


def assert_real_blocksci(module: object) -> None:
    """Fail loudly when ``import blocksci`` resolved to a shadowing directory.

    BlockSci is installed editable in the image, and its import hook sits behind
    the regular ``sys.path`` lookup. Any directory named ``blocksci`` earlier on
    the path therefore wins silently: the exporters package itself when a script
    is run from ``/mnt/exporters``, or ``/mnt/blocksci`` when the CWD is ``/mnt``.
    Without this check the wrong module binds fine and only explodes much later
    on the first attribute access.
    """
    if module is None:
        return
    missing = [name for name in BLOCKSCI_REQUIRED_ATTRIBUTES if not hasattr(module, name)]
    if not missing:
        return
    location = getattr(module, "__file__", None) or list(getattr(module, "__path__", []) or [])
    raise ImportError(
        f"'import blocksci' resolved to {location or '<unknown location>'}, which is missing "
        f"{', '.join(missing)}. A directory named 'blocksci' earlier on sys.path is shadowing "
        f"the installed BlockSci bindings (sys.path[0]={sys.path[0]!r}). Run the exporter from "
        "a location whose sys.path entries contain no 'blocksci' directory."
    )


BLOCKSCI_IMPORT_ERROR: ImportError | None = None
blocksci: BlocksciBindings | None

try:
    blocksci = import_blocksci_bindings()
except ImportError as error:  # pragma: no cover - exercised without BlockSci.
    blocksci = None
    BLOCKSCI_IMPORT_ERROR = error
else:
    assert_real_blocksci(blocksci)


def _iter_attr(obj: object, name: str) -> Iterable[object]:
    """Return the named attribute if it is iterable, else an empty iterable."""
    value = safe_attr(obj, name, [])
    return value if isinstance(value, Iterable) else []


def _address_text(address: object) -> str | None:
    """Plain address string of a BlockSci address object.

    ``str()`` is only the bare address for the pubkey family; script-hash and
    witness-unknown (Taproot) scripts render as ``WitnessUnknownAddress(bcrt1p…)``,
    which would make every P2TR input and output mismatch the baseline. ``address_string`` is the bare form wherever BlockSci defines one.
    """
    if address is None:
        return None
    plain = safe_attr(address, "address_string")
    if isinstance(plain, str) and plain:
        return plain
    return to_json_text(address)


def _base_io_record(item: object, fallback_index: int) -> IORecord:
    """Build the fields shared by every input and output record."""
    return {
        "index": str(safe_attr(item, "index", fallback_index)),
        "value": coerce_sats(safe_attr(item, "value")),
        "address": _address_text(safe_attr(item, "address")),
    }


def _referenced_txid(item: object, tx_attr: str) -> str | None:
    """Resolve the hash of a tx referenced by ``item`` via ``tx_attr``."""
    referenced_tx = safe_attr(item, tx_attr)
    if referenced_tx is None:
        return None
    return to_json_text(safe_attr(referenced_tx, "hash"))


def _normalize_input(input_value: object, fallback_index: int) -> IORecord:
    record = _base_io_record(input_value, fallback_index)
    spent_txid = _referenced_txid(input_value, "spent_tx")
    spent_index = safe_attr(safe_attr(input_value, "spent_output"), "index")
    if spent_txid is not None and spent_index is not None:
        record["spending_tx"] = f"vout_{spent_txid}_{spent_index}"
    return record


def _normalize_output(output_value: object, fallback_index: int) -> IORecord:
    record = _base_io_record(output_value, fallback_index)
    spending_txid = _referenced_txid(output_value, "spending_tx")
    spending_index = safe_attr(safe_attr(output_value, "spending_input"), "index")
    if spending_txid is not None and spending_index is not None:
        record["spend_by_tx"] = f"vin_{spending_txid}_{spending_index}"
    return record


def _sorted_by_index(records: list[IORecord]) -> list[IORecord]:
    return sorted(records, key=lambda item: int(str(item["index"])))


def normalize_blocksci_tx(tx: object) -> TransactionRecord:
    inputs = _sorted_by_index(
        [_normalize_input(input_value, index) for index, input_value in enumerate(_iter_attr(tx, "inputs"))]
    )
    outputs = _sorted_by_index(
        [_normalize_output(output_value, index) for index, output_value in enumerate(_iter_attr(tx, "outputs"))]
    )
    return {
        "txid": to_json_text(safe_attr(tx, "hash")),
        "block_time": to_json_text(safe_attr(tx, "block_time")),
        "block_height": cast("int | None", safe_attr(tx, "block_height")),
        "inputs": inputs,
        "outputs": outputs,
        **transaction_metrics(inputs, outputs),
    }


def _require_blocksci() -> BlocksciBindings:
    if blocksci is None:
        raise RuntimeError("BlockSci Python module is required.")
    return blocksci


def _require_binding(chain: object, method: str, hint: str) -> None:
    """Fail loudly when the BlockSci build lacks the required report binding."""
    if not hasattr(chain, method):
        raise RuntimeError(f"This BlockSci build {NOT_EXPOSED} Blockchain.{method}; rebuild BlockSci with the {hint}.")


def _scan_coinjoins_by_subset_matching(
    chain: BlocksciChain, detector: Detector, window: tuple[int, int]
) -> tuple[Iterable[object], list[str]]:
    txes, skipped = chain.scan_coinjoins_by_subset_matching(
        *window,
        detector.joinmarket_detector,
        detector.joinmarket_min_base_fee,
        detector.joinmarket_percentage_fee,
        detector.joinmarket_max_depth,
    )
    skipped_txids = sorted(txid for txid in (to_json_text(safe_attr(tx, "hash")) for tx in skipped) if txid)
    return txes, skipped_txids


def filter_raw_coinjoin_txes(
    chain: BlocksciChain, detector: Detector, window: tuple[int, int]
) -> Iterable[BlocksciTransaction]:
    if not hasattr(chain, "filter_coinjoin_txes_raw"):
        return (tx for _, tx in coinjoins_by_property(chain, [detector], window))
    if detector.min_input_count is None:
        return chain.filter_coinjoin_txes_raw(*window, detector.coinjoin_type)
    return chain.filter_coinjoin_txes_raw(*window, detector.coinjoin_type, detector.min_input_count)


def coinjoins_by_property(
    chain: BlocksciChain, detectors: list[Detector], window: tuple[int, int]
) -> Iterable[tuple[str, BlocksciTransaction]]:
    """Check all requested protocols in one pass on builds without the raw range filter."""
    checks = [
        (
            detector.coinjoin_type,
            methodcaller("is_wasabi2_coinjoin_with_input_count", detector.min_input_count)
            if detector.coinjoin_type == "wasabi2" and detector.min_input_count is not None
            else attrgetter(f"is_{detector.coinjoin_type}_coinjoin"),
        )
        for detector in detectors
    ]
    for height in range(*window):
        for tx in chain[height].txes:
            for protocol, detect in checks:
                if detect(tx):
                    yield protocol, tx


def open_chain(config_path: Path, max_block: int | None = None) -> BlocksciChain:
    """Open the index, pinned to blocks [0, max_block) when given."""
    if blocksci is None:
        raise RuntimeError("BlockSci Python module is required to open an index.")
    if max_block is None:
        return blocksci.Blockchain(str(config_path))
    return blocksci.Blockchain(str(config_path), max_block)


def scan_window(chain: BlocksciChain, start_height: int | None, end_height: int | None) -> tuple[int, int]:
    """Half-open [start, end) inside the opened chain; the whole chain by default."""
    start = 0 if start_height is None else start_height
    end = len(chain) if end_height is None else end_height
    if not 0 <= start < end <= len(chain):
        raise ValueError(f"scan window [{start}, {end}) is outside the opened chain of {len(chain)} blocks")
    return start, end


def baseline_block_heights(chain: BlocksciChain, txids: Iterable[str]) -> dict[str, int | None]:
    """Height of every baseline transaction in this index; None when the index does not hold it.

    Dumplings records carry the transaction's position in its block, not the height,
    so the external comparison takes the height from BlockSci.
    """
    heights: dict[str, int | None] = {}
    for txid in txids:
        try:
            heights[txid] = int(cast("BlocksciBlock", chain.tx_with_hash(txid)).block_height)
        except Exception:  # pylint: disable=broad-exception-caught  # the binding raises a bare RuntimeError
            heights[txid] = None
    return heights


def _records_by_txid(txes: Iterable[object]) -> dict[str, TransactionRecord]:
    records = [normalize_blocksci_tx(tx) for tx in txes]
    return {txid: record for record in sorted(records, key=lambda item: item["txid"] or "") if (txid := record["txid"])}


def export_blocksci_records(
    config_path: Path,
    detector: Detector,
    *,
    max_block: int | None = None,
    start_height: int | None = None,
    end_height: int | None = None,
) -> dict[str, TransactionRecord]:
    """The selected type's protocol heuristic over the scan window, by txid."""
    if blocksci is None:
        raise RuntimeError("BlockSci Python module is required to export BlockSci records.")
    chain = open_chain(config_path, max_block)
    return _records_by_txid(filter_raw_coinjoin_txes(chain, detector, scan_window(chain, start_height, end_height)))


def export_subset_matching_records(
    config_path: Path,
    detector: Detector,
    *,
    max_block: int | None = None,
    start_height: int | None = None,
    end_height: int | None = None,
) -> SubsetMatchingAnalysis | None:
    """The deprecated input-subset-matching JoinMarket detector over the scan window.

    Kept only as a comparison with the protocol heuristic: its backtracking is
    exponential in the input count, so it never runs on an external chain. None in a
    BlockSci without its binding, as the upstream one is.
    """
    if blocksci is None:
        raise RuntimeError("BlockSci Python module is required to export BlockSci records.")
    chain = open_chain(config_path, max_block)
    window = scan_window(chain, start_height, end_height)
    if not hasattr(chain, "scan_coinjoins_by_subset_matching"):
        return None
    txes, skipped_txids = _scan_coinjoins_by_subset_matching(chain, detector, window)
    return SubsetMatchingAnalysis(records=_records_by_txid(txes), skipped_txids=skipped_txids)


def export_blocksci_mix_events(
    config_path: Path,
    coinjoin_txids: Iterable[str],
) -> tuple[dict[str, dict[str, list[str]]] | None, str | None]:
    """Liquidity event of every input and output of the detected CoinJoins, by txid.

    The detection result is the mix, as for clustering: an input spending one of
    these CoinJoins is a remix, an output spent by one of them is a remix.
    """
    coinjoin_txids = sorted(set(coinjoin_txids))
    if not coinjoin_txids:
        return None, "BlockSci detected no CoinJoins to classify."
    try:
        chain = _require_blocksci().Blockchain(str(config_path))
        _require_binding(chain, "classify_coinjoin_mix_events", "liquidity event classification binding")
        classified = chain.classify_coinjoin_mix_events([chain.tx_with_hash(txid) for txid in coinjoin_txids])
    except Exception as exc:
        return None, f"BlockSci liquidity event classification failed: {exc}"
    return {
        txid: {side: [event.name for event in events[side]] for side in ("inputs", "outputs")}
        for tx, events in classified.items()
        if (txid := to_json_text(safe_attr(tx, "hash")))
    }, None


def build_default_coinjoin_clustering_heuristic() -> ClusteringHeuristic:
    coinjoin_heuristics = _require_blocksci().heuristics.coinjoin
    return coinjoin_heuristics.one_output_consolidation_2hops & coinjoin_heuristics.two_equal_output_consolidation_1hop


def _run_coinjoin_clustering(
    chain: BlocksciChain,
    output_dir: Path,
    coinjoin_txids: Iterable[str],
    max_distance: int,
) -> CoinjoinClusterer:
    """Cluster around the CoinJoins the detection step found.

    Seeding the clustering with the detection result keeps both on one CoinJoin
    set; ``create_clustering`` would detect CoinJoins again on its own.
    """
    manager = _require_blocksci().cluster.CoinjoinClusterManager
    if not hasattr(manager, "create_clustering_from_txes"):
        raise RuntimeError(
            f"This BlockSci build {NOT_EXPOSED} CoinjoinClusterManager.create_clustering_from_txes; "
            "rebuild BlockSci with the detection-seeded clustering binding."
        )
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    return manager.create_clustering_from_txes(
        chain=chain,
        start=0,
        stop=-1,
        coinjoin_txes=[chain.tx_with_hash(txid) for txid in sorted(set(coinjoin_txids))],
        heuristic_func=build_default_coinjoin_clustering_heuristic(),
        output_path=str(output_dir),
        overwrite=True,
        max_distance=max_distance,
    )


def _cluster_index_for_address(chain: BlocksciChain, clusterer: CoinjoinClusterer, address_text: str) -> str | None:
    """Return the cluster index for ``address_text``, or None if it is not comparable."""
    address = chain.address_from_string(address_text)
    if not address:
        return None
    cluster = clusterer.cluster_with_address(address)
    if cluster.address_count() == 0:
        return None
    return str(cluster.index)


def export_blocksci_cluster_assignments_for_addresses(
    config_path: Path,
    addresses: Iterable[str],
    coinjoin_txids: Iterable[str],
    output_dir: Path,
    max_distance: int = DEFAULT_CLUSTER_MAX_DISTANCE,
) -> tuple[dict[str, str] | None, str | None]:
    """Cluster the chain and return assignments for the requested addresses."""
    requested_addresses = sorted({str(address) for address in addresses if address})
    if not requested_addresses:
        return None, "No addresses were supplied for BlockSci clustering."
    coinjoin_txids = list(coinjoin_txids)
    if not coinjoin_txids:
        return None, "BlockSci detected no CoinJoins to cluster around."

    try:
        chain = _require_blocksci().Blockchain(str(config_path))
        clusterer = _run_coinjoin_clustering(chain, output_dir, coinjoin_txids, max_distance)
    except Exception as exc:
        return None, f"BlockSci cluster assignment export failed: {exc}"

    predicted: dict[str, str] = {}
    skipped = 0
    for address_text in requested_addresses:
        try:
            cluster_index = _cluster_index_for_address(chain, clusterer, address_text)
        except Exception as exc:
            return None, f"BlockSci cluster lookup failed for {address_text}: {exc}"
        if cluster_index is None:
            skipped += 1
            continue
        predicted[address_text] = cluster_index

    if not predicted:
        return None, f"BlockSci clustering produced no comparable address labels; skipped {skipped} addresses."
    return predicted, None
