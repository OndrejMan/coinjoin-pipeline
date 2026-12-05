from pathlib import Path
from unittest import mock

from coinjoin_pipeline.doctor import Capability, check


def test_doctor_names_each_missing_tool_of_the_action(tmp_path):
    with mock.patch("coinjoin_pipeline.doctor.shutil.which", side_effect=lambda name: None if name == "qsub" else name):
        assert check(Path(tmp_path), capabilities={Capability.QSUB, Capability.KUBECTL}) == [
            "qsub command not found for PBS execution"
        ]


def test_cjp_doctor_checks_every_tool(tmp_path):
    with mock.patch("coinjoin_pipeline.doctor.shutil.which", return_value=None):
        errors = check(Path(tmp_path))
    assert [error.split()[0] for error in errors] == ["kubectl", "qsub", "qstat", "qdel", "s5cmd"]


def test_an_unwritable_runs_root_is_an_error(tmp_path):
    with mock.patch("coinjoin_pipeline.doctor.shutil.which", return_value="/bin/tool"):
        assert check(tmp_path / "missing" / "runs", capabilities=set()) == [
            f"output directory is not writable: {tmp_path / 'missing' / 'runs'}"
        ]
