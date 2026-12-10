"""PBS defaults shared by rendering, submission, and command builders."""

from dataclasses import dataclass
from typing import Literal, get_args


# MetaCentrum's scratch_local is a spinning disk on most nodes; the SSD scratch keeps
# downloading, checksumming and unpacking from bounding every stage.
PBSScratchType = Literal["ssd", "local"]
# MetaCentrum multijob scratch locations (`-l select=...:multijob=<location>`).
PBSMultijob = Literal["brno", "plzen", "global"]
# The configuration takes both literals from here, so this module never imports it back.
PBS_SCRATCH_TYPES: tuple[str, ...] = get_args(PBSScratchType)
PBS_MULTIJOB_LOCATIONS: tuple[str, ...] = get_args(PBSMultijob)


@dataclass(frozen=True)
class PBSResources:
    """Scheduler resources of one PBS job."""

    ncpus: int
    mem: str
    scratch: str
    walltime: str
    scratch_type: str = "ssd"


# Keyed by resource group: the PBS budget every stage of that group is drawn from.
DEFAULT_RESOURCES = {
    "blocksci": PBSResources(8, "64gb", "100gb", "24:00:00"),
    "analysis": PBSResources(4, "16gb", "50gb", "04:00:00"),
    "mappings": PBSResources(4, "16gb", "50gb", "04:00:00"),
    # Core and Dumplings over a regtest chain of a few thousand blocks.
    "dumplings": PBSResources(2, "8gb", "10gb", "02:00:00"),
    "unified_report": PBSResources(2, "8gb", "10gb", "01:00:00"),
    # A whole mainnet index parsed from the archive (28.6 h, at least 128 GiB); the blocks are
    # unpacked on scratch and the index goes to the multijob.
    "blocksci_parse": PBSResources(4, "160gb", "900gb", "72:00:00"),
    # The whole chain in Core on scratch (790 GB of blocks, undo data, chainstate): its reindex,
    # then one Dumplings scan per version at once. Neither was measured on mainnet from block 0.
    "chain_scan": PBSResources(8, "64gb", "1100gb", "168:00:00"),
}

# mainnet-sync's jobs in submission order, resolved like a stage through `pbs.<job>`; every
# list of the jobs derives from this one. The checkpoint job compresses with one zstd
# thread per CPU but needs little memory. The Scenario Lab keeps the same values.
MAINNET_SYNC_RESOURCES = {
    # A real restore peaked at 0.5 GB (job 25654654); download and unpack share the CPUs.
    "restore": PBSResources(2, "2gb", "20gb", "12:00:00"),
    # Submitted only with mainnet.rebuild (a reanalysis): Core reindexes the block files the
    # restore job brought back from the archive, with three quarters of the memory as cache.
    "reindex": PBSResources(8, "32gb", "20gb", "48:00:00"),
    # Core and Dumplings share it: job 25654655 exceeded 8 GB with mainnet.dbcache_mb 4096,
    # so the cache stays at 4096 MB and the rest is Dumplings' headroom.
    "producer": PBSResources(2, "16gb", "20gb", "24:00:00"),
    # The parser kept one core busy (100k blocks in 6.2 h). PBS reported the whole 160 GB as
    # used in every long catch-up because it counts the page cache of the mapped index; the
    # job records its anonymous peak in the index manifest to size this further.
    "blocksci": PBSResources(2, "96gb", "20gb", "24:00:00"),
    "checkpoint": PBSResources(4, "4gb", "20gb", "12:00:00"),
    # One file per CPU at zstd -19: slow, but each file needs well under 1 GB.
    "pack": PBSResources(4, "3gb", "20gb", "24:00:00"),
    "clear": PBSResources(1, "2gb", "1gb", "02:00:00"),
}

BLOCKSCI_IMAGE_PYTHON_COMMAND = (
    "PYTHONPATH=/blocksci/.venv/lib/python3.8/site-packages:/mnt/blocksci/blockscipy /usr/bin/python3"
)

# qstat job_state values; status.job_phase classifies every state by them. "X" marks
# finished subjobs (and, in some PBS Pro builds, expired jobs), so it is terminal.
PBS_TERMINAL_STATES = {"C", "F", "X"}
PBS_QUEUED_STATES = {"H", "Q", "W"}
PBS_ACTIVE_STATES = {"B", "E", "M", "R", "S", "T", "U"} | PBS_QUEUED_STATES
PBS_QUEUE_MARGIN_SECONDS = 60 * 60
