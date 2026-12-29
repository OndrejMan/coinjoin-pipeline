from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.execution.pbs.commands import blocksci_script_pbs_command, detector_arguments


def test_only_explicit_overrides_travel_to_the_worker():
    config = PipelineConfiguration.from_paths({"coinjoin_type": "joinmarket", "joinmarket.min_base_fee": 0}).experiment
    arguments = detector_arguments(config)
    assert [arg for arg in arguments if arg.startswith("--joinmarket-")] == ["--joinmarket-min-base-fee"]
    assert arguments[arguments.index("--joinmarket-min-base-fee") + 1] == "0"
    command = blocksci_script_pbs_command("example", config)
    assert "JOINMARKET_MIN_BASE_FEE=" in command
    assert "JOINMARKET_MAX_DEPTH" not in command
