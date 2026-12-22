"""Shared pytest setup."""

import pytest

from coinjoin_pipeline import registry


@pytest.fixture(autouse=True)
def offline_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep tests off the network: every tag stays unpinned unless a test supplies digests."""

    def unreachable(reference: str, timeout: float = 0) -> str:
        raise registry.RegistryError(f"registry lookups are disabled in tests: {reference}")

    monkeypatch.setattr(registry, "registry_digest", unreachable)


@pytest.fixture
def public_registry(offline_registry, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Deterministic public registry for tests that exercise the real launch boundary."""
    looked_up: list[str] = []

    def resolve(reference: str, timeout: float = 0) -> str:
        looked_up.append(reference)
        return f"sha256:{len(looked_up):064x}"

    monkeypatch.setattr(registry, "registry_digest", resolve)
    return looked_up
