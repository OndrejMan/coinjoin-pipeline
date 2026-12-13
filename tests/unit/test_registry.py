import json
import io
import urllib.error
from email.message import Message

import pytest

from coinjoin_pipeline import registry
from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.execution.pbs.commands import analysis_image_arguments
from coinjoin_pipeline.execution.pbs.defaults import DEFAULT_RESOURCES
from job_scripts import embedded_file
from coinjoin_pipeline.execution.pbs.renderers import render_blocksci_parse_pbs
from coinjoin_pipeline.execution.emulation import pin_emulation_images
from coinjoin_pipeline.storage.s3 import S3Access, S3Target

# The conftest fixture replaces the module attribute; this keeps the real lookup.
REAL_REGISTRY_DIGEST = registry.registry_digest
DIGEST = "sha256:" + "d" * 64


@pytest.fixture
def registry_digests(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    looked_up: list[str] = []

    def digest(reference: str, timeout: float = 0) -> str:
        looked_up.append(reference)
        return DIGEST

    monkeypatch.setattr(registry, "registry_digest", digest)
    return looked_up


@pytest.mark.parametrize(
    ("reference", "expected"),
    [
        (
            "docker://ghcr.io/ondrejman/blocksci-complete:latest",
            ("ghcr.io/ondrejman/blocksci-complete", "ghcr.io", "ondrejman/blocksci-complete", "latest"),
        ),
        (
            "ghcr.io/ondrejman/emulator-manager",
            ("ghcr.io/ondrejman/emulator-manager", "ghcr.io", "ondrejman/emulator-manager", "latest"),
        ),
        ("python:3.12-slim-bookworm", ("python", "registry-1.docker.io", "library/python", "3.12-slim-bookworm")),
        ("pgsty/minio:v1", ("pgsty/minio", "registry-1.docker.io", "pgsty/minio", "v1")),
        ("localhost:5000/repo:t", ("localhost:5000/repo", "localhost:5000", "repo", "t")),
        ("ghcr.io/x/y@" + DIGEST, None),
        ("docker-archive:/tmp/image.tar", None),
        ("/storage/images/blocksci.sif", None),
        ("oras://ghcr.io/x/y:1", None),
    ],
)
def test_split_reference(reference, expected) -> None:
    assert registry.split_reference(reference) == expected


def test_registry_digest_answers_the_bearer_challenge(monkeypatch: pytest.MonkeyPatch) -> None:
    requests = []

    class Response(io.BytesIO):
        def __init__(self, body: bytes, headers: dict[str, str]) -> None:
            super().__init__(body)
            self.headers = Message()
            for name, value in headers.items():
                self.headers[name] = value

    def urlopen(request, timeout):
        url = request if isinstance(request, str) else request.full_url
        requests.append((url, None if isinstance(request, str) else request.get_header("Authorization")))
        if url.startswith("https://ghcr.io/token"):
            return Response(b'{"token": "anonymous"}', {})
        if len(requests) == 1:
            headers = Message()
            headers["WWW-Authenticate"] = (
                'Bearer realm="https://ghcr.io/token",service="ghcr.io",scope="repository:x/y:pull"'
            )
            raise urllib.error.HTTPError(url, 401, "Unauthorized", headers, None)
        return Response(b"{}", {"Docker-Content-Digest": DIGEST})

    monkeypatch.setattr(registry.urllib.request, "urlopen", urlopen)

    assert REAL_REGISTRY_DIGEST("docker://ghcr.io/x/y:v1") == DIGEST
    assert requests == [
        ("https://ghcr.io/v2/x/y/manifests/v1", None),
        ("https://ghcr.io/token?service=ghcr.io&scope=repository%3Ax%2Fy%3Apull", None),
        ("https://ghcr.io/v2/x/y/manifests/v1", "Bearer anonymous"),
    ]


def test_pinned_reference_drops_the_tag_and_keeps_the_scheme(registry_digests) -> None:
    pins = registry.ImagePins()
    assert pins.resolve("docker://ghcr.io/x/y:latest") == f"docker://ghcr.io/x/y@{DIGEST}"
    assert pins.resolve("python:3.12") == f"python@{DIGEST}"
    assert pins.resolve("docker://ghcr.io/x/y:latest") == f"docker://ghcr.io/x/y@{DIGEST}"
    assert pins.resolve("ghcr.io/x/y:latest") == f"ghcr.io/x/y@{DIGEST}"
    assert registry_digests == ["docker://ghcr.io/x/y:latest", "python:3.12"]
    assert registry.ImagePins().resolve("ghcr.io/x/y:latest") == f"ghcr.io/x/y@{DIGEST}"
    assert len(registry_digests) == 3


def test_unresolvable_reference_runs_unpinned_with_a_warning(capsys) -> None:
    assert registry.pinned_reference("ghcr.io/x/y:latest") == "ghcr.io/x/y:latest"
    assert "running ghcr.io/x/y:latest unpinned" in capsys.readouterr().err


def test_pbs_job_runs_the_digest_but_keeps_the_index_identity(registry_digests) -> None:
    script = render_blocksci_parse_pbs(
        target=S3Target(
            artifact_uri="s3://bucket/runs",
            run_id="run-1",
            access=S3Access(
                endpoint_url="https://s3.cl4.du.cesnet.cz",
                credentials_file="/storage/user/.aws/credentials",
                profile="coinjoin",
            ),
        ),
        image="docker://ghcr.io/x/blocksci:latest",
        command="parse",
        resources=DEFAULT_RESOURCES["blocksci"],
    )

    settings = json.loads(embedded_file(script, "settings.json"))
    # The job runs the pinned digest; the index manifest records the configured name.
    assert settings["image"] == f"docker://ghcr.io/x/blocksci@{DIGEST}"
    assert settings["image_name"] == "docker://ghcr.io/x/blocksci:latest"


def test_analysis_records_the_pinned_images(registry_digests) -> None:
    config = pin_emulation_images(
        PipelineConfiguration.from_paths(
            {
                "images.blocksci": "ghcr.io/x/blocksci:latest",
                "images.coinjoin_analysis": "ghcr.io/x/analysis:latest",
                "images.emulator": "ghcr.io/x/emulator:latest",
                "images.uploader": "ghcr.io/x/uploader:latest",
            }
        ).experiment
    )

    arguments = analysis_image_arguments(config)

    assert arguments == [
        "--blocksci-image",
        f"docker://ghcr.io/x/blocksci@{DIGEST}",
        "--coinjoin-analysis-image",
        f"docker://ghcr.io/x/analysis@{DIGEST}",
        "--coinjoin-emulator-image",
        f"ghcr.io/x/emulator@{DIGEST}",
        "--uploader-image",
        f"ghcr.io/x/uploader@{DIGEST}",
    ]
