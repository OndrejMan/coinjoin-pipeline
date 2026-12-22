"""Every module a PBS job ships to a compute node lives in the node package and keeps its rules."""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

from coinjoin_pipeline.execution.mainnet_sync import MAINNET_RUNTIME_MODULES
from coinjoin_pipeline.execution.pbs.scripts import ARTIFACT_PATHS, NODE, STAGE_RUNTIME_MODULES
from coinjoin_pipeline.execution.pbs.renderers import (
    BLOCK_ARCHIVE,
    DUMPLINGS_JOBS,
    EXPLORER_OUTPUT,
    NOTEBOOK_SERVER,
    REPRODUCTION,
    VERSION_JOBS,
    VERSION_SCAN,
)

REPO = Path(__file__).resolve().parents[2]
SHIPPED = (
    *STAGE_RUNTIME_MODULES,
    BLOCK_ARCHIVE,
    NOTEBOOK_SERVER,
    REPRODUCTION,
    EXPLORER_OUTPUT,
    DUMPLINGS_JOBS,
    VERSION_JOBS,
    *VERSION_SCAN,
    *MAINNET_RUNTIME_MODULES,
)
# What a node module may import besides the standard library. The notebook server runs
# inside the BlockSci image, which has Jupyter.
ALLOWED_PACKAGES = {"coinjoin_pipeline.node", "exporters.artifact_paths"}
IMAGE_PACKAGES = {"blocksci_notebook.py": {"ipykernel", "jupyter_client", "jupyter_server", "jupyterlab", "nbformat", "nbclient"}}


def test_every_shipped_module_is_in_the_node_package() -> None:
    outside = sorted(str(module.relative_to(REPO)) for module in SHIPPED if module not in (ARTIFACT_PATHS,) and module.parent != NODE)
    assert not outside, f"move into src/coinjoin_pipeline/node/: {outside}"
    assert all(module.is_file() for module in SHIPPED)


def test_the_node_package_is_linted_for_python_38() -> None:
    text = (REPO / "pyproject.toml").read_text(encoding="utf-8")
    section = text.split("[tool.ruff.per-file-target-version]\n", 1)[1].split("\n[", 1)[0]
    targets = set(re.findall(r'^"([^"]+)" = "py38"$', section, flags=re.MULTILINE))
    assert {"src/coinjoin_pipeline/node/**/*.py", "pipeline/exporters/**/*.py"} <= targets


def imported_modules(path: Path) -> set[str]:
    """Absolute names of everything the module imports, relative imports resolved."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add("coinjoin_pipeline.node" if node.level else node.module or "")
    return names


def test_node_modules_import_only_the_standard_library_and_each_other() -> None:
    foreign = {}
    for path in sorted(NODE.glob("*.py")):
        allowed = IMAGE_PACKAGES.get(path.name, set())
        extra = {
            name
            for name in imported_modules(path)
            if name.split(".")[0] not in sys.stdlib_module_names
            and not any(name == package or name.startswith(package + ".") for package in ALLOWED_PACKAGES)
            and name.split(".")[0] not in allowed
        }
        if extra:
            foreign[path.name] = sorted(extra)
    assert not foreign, f"node modules must stay stdlib-only: {foreign}"
