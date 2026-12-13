from __future__ import annotations

import os
from pathlib import Path
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[2]
TEXT_SUFFIXES = {".md", ".py", ".sh", ".yaml", ".yml", ".toml", ".json"}
GENERATED_DIRS = {
    "build",
    ".venv",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "__pycache__",
    "coinjoin-runs",
    "emulation_logs",
    "github-test-results",
}
FORBIDDEN = (
    "../bitcoinAnalysis",
    "../blocksciEmulatorAnalysis",
    "/bitcoinAnalysis/",
    "/blocksciEmulatorAnalysis/",
    "ghcr.io/ondrejman/blocksciemulatoranalysis",
    "ghcr.io/ondrejman/bitcoin-analysis-pipeline",
)


class RepositoryIndependenceTests(unittest.TestCase):
    def test_no_runtime_or_test_dependency_on_original_controller_repositories(self) -> None:
        violations: list[str] = []
        for root, dirs, names in os.walk(PROJECT_ROOT):
            # Prune before visiting millions of generated block and wallet files.
            dirs[:] = [name for name in dirs if name != ".git" and name not in GENERATED_DIRS]
            for name in names:
                path = Path(root) / name
                if name in {".git", "MIGRATION.md"} or path.suffix not in TEXT_SUFFIXES or not path.is_file():
                    continue
                if path.resolve() == Path(__file__).resolve():
                    continue
                content = path.read_text(encoding="utf-8", errors="replace")
                for forbidden in FORBIDDEN:
                    if forbidden in content:
                        violations.append(f"{path.relative_to(PROJECT_ROOT)}: {forbidden}")
        self.assertEqual(violations, [], "Original controller dependency found:\n" + "\n".join(violations))


if __name__ == "__main__":
    unittest.main()
