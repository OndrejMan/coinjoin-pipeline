"""Run manifest construction and reproducibility comparisons."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from exporters.artifact_paths import ANALYSIS_ARTIFACT_FILE, EMULATOR_DIR, report_input_files
from exporters.common import (
    JsonObject,
    digest_from_reference,
    file_sha256,
    nested_get,
    sha256_json,
    to_json_text,
    tree_sha256,
)
from exporters.emulator_data import coordinator_log_files
from exporters.normalization import exported_block_paths
from exporters.parameters import IMAGE_COMPONENTS, Detector, ReportImages
from exporters.report_types import ExportedBlocks, ImageFields, RunManifest

MANIFEST_COMPARE_FIELDS = (
    ("scenario.sha256", ("scenario", "sha256")),
    ("mode", ("mode",)),
    ("network", ("network",)),
    ("independent_emulator_labels", ("independent_emulator_labels",)),
    ("skip_clustering", ("skip_clustering",)),
    ("execution.engine", ("execution", "engine")),
    ("execution.coinjoin_type", ("execution", "coinjoin_type")),
    ("detector", ("detector",)),
    ("images.blocksci", ("images", "blocksci")),
    ("images.coinjoin_analysis", ("images", "coinjoin_analysis")),
    ("images.coinjoin_emulator", ("images", "coinjoin_emulator")),
    ("images.uploader", ("images", "uploader")),
    ("images.unified_report", ("images", "unified_report")),
    ("images.mappings_enumerator", ("images", "mappings_enumerator")),
    ("images.sake", ("images", "sake")),
    ("image_digests.blocksci", ("image_digests", "blocksci")),
    ("image_digests.coinjoin_analysis", ("image_digests", "coinjoin_analysis")),
    ("image_digests.coinjoin_emulator", ("image_digests", "coinjoin_emulator")),
    ("image_digests.uploader", ("image_digests", "uploader")),
    ("image_digests.unified_report", ("image_digests", "unified_report")),
    ("image_digests.mappings_enumerator", ("image_digests", "mappings_enumerator")),
    ("image_digests.sake", ("image_digests", "sake")),
    ("mapping_parameters", ("mapping_parameters",)),
    ("sake_seed", ("sake_seed",)),
    ("source_trees.exporters_sha256", ("source_trees", "exporters_sha256")),
    ("exported_blocks", ("exported_blocks",)),
)


def report_input_hashes(run_dir: Path, blocksci_analysis: Path | None = None) -> dict[str, str]:
    """Hash the files actually read, using the canonical layout as portable keys."""
    paths = {name: run_dir / name for name in report_input_files(run_dir)}
    for name, path in coordinator_log_files(run_dir / EMULATOR_DIR).items():
        paths[f"{EMULATOR_DIR}/{name}"] = path
    if blocksci_analysis is not None:
        paths[ANALYSIS_ARTIFACT_FILE] = run_dir / blocksci_analysis
    return {name: file_sha256(path) for name, path in paths.items()}


def exported_blocks_digest(run_dir: Path) -> ExportedBlocks:
    """Cover both the exact filenames and bytes read by the exported-block iterator."""
    hashes = {path.name: file_sha256(path) for path in exported_block_paths(run_dir)}
    return {"count": len(hashes), "sha256": sha256_json(hashes)}


def resolve_manifest_images(
    images: ImageFields,
    supplied_digests: ImageFields,
    provenance: JsonObject | None,
) -> tuple[ImageFields, ImageFields]:
    """Keep each recorded producer identity together, including unknown digests."""
    references = images.copy()
    digests = supplied_digests.copy()
    for component in IMAGE_COMPONENTS:
        reference = images[component]
        recorded = (provenance or {}).get(component)
        if isinstance(recorded, dict) and (recorded.get("reference") or recorded.get("repo_digest")):
            # A tag may have moved since analysis. Neither the current daemon
            # nor this process's environment can fill a missing producer digest.
            reference = to_json_text(recorded.get("reference"))
            digest = to_json_text(recorded.get("repo_digest")) or digest_from_reference(reference)
        else:
            digest = supplied_digests.get(component) or digest_from_reference(reference)
        references[component] = reference
        digests[component] = digest
    return references, digests


@dataclass(frozen=True)
class ReportSource:
    """Fingerprint the source files during loading, before any report is written."""

    run_id: str
    exporters_sha256: str | None
    inputs: dict[str, str]
    exported_blocks: ExportedBlocks

    @classmethod
    def read(cls, run_dir: Path, blocksci_analysis: Path | None = None) -> ReportSource:
        return cls(
            run_id=run_dir.name,
            exporters_sha256=tree_sha256(Path(__file__).resolve().parent),
            inputs=report_input_hashes(run_dir, blocksci_analysis),
            exported_blocks=exported_blocks_digest(run_dir),
        )


def build_run_manifest(
    source: ReportSource,
    scenario: JsonObject | None,
    detector: Detector,
    engine: str | None = None,
    images: ReportImages | None = None,
    image_provenance: JsonObject | None = None,
) -> RunManifest:
    coinjoin_type = detector.coinjoin_type
    # Every caller passes --engine (default $COINJOIN_ENGINE); a direct call without it guesses.
    inferred_engine = engine or ("joinmarket" if coinjoin_type == "joinmarket" else "wasabi")
    images = images or ReportImages()
    references, image_digests = resolve_manifest_images(
        images.reference_fields(), images.digest_fields(), image_provenance
    )
    return {
        "run_id": source.run_id,
        "scenario": {
            "name": scenario.get("name") if scenario else None,
            "sha256": scenario.get("sha256") if scenario else None,
        },
        "execution": {
            "engine": inferred_engine,
            "coinjoin_type": coinjoin_type,
        },
        "detector": detector.manifest(),
        "images": references,
        "image_digests": image_digests,
        # The report job downloads the exporters from S3 without their checkout's .git, so
        # no commit can be read there; the tree hash names the exact code that produced the
        # report. The emulator is named by its image digest, and the command and the pipeline
        # commit of the launch are in the run's research_manifest.json.
        "source_trees": {
            "exporters_sha256": source.exporters_sha256,
        },
        "inputs": source.inputs,
        "exported_blocks": source.exported_blocks,
    }


def apply_mapping_provenance(run_manifest: RunManifest, coinjoin_mappings: JsonObject | None) -> None:
    """Record the mapping-stage images and parameters; only Wasabi runs with mappings have them."""
    if not coinjoin_mappings:
        return
    provenance = coinjoin_mappings.get("provenance") or {}
    run_manifest["images"]["mappings_enumerator"] = provenance.get("enumerator_image")
    run_manifest["images"]["sake"] = provenance.get("sake_image")
    run_manifest["image_digests"]["mappings_enumerator"] = provenance.get("enumerator_image_digest")
    run_manifest["image_digests"]["sake"] = provenance.get("sake_image_digest")
    run_manifest["mapping_parameters"] = (coinjoin_mappings.get("enumerator") or {}).get("parameters")
    run_manifest["sake_seed"] = (coinjoin_mappings.get("sake") or {}).get("seed")


def compare_run_manifests(
    previous_manifest: Mapping[str, object] | None,
    current_manifest: RunManifest,
) -> JsonObject:
    if not previous_manifest:
        return {
            "available": False,
            "reason": "No previous run manifest was available for comparison.",
            "matches": None,
            "differences": [],
        }

    fields = list(MANIFEST_COMPARE_FIELDS)
    previous_inputs = previous_manifest.get("inputs")
    current_inputs = current_manifest.get("inputs")
    if isinstance(previous_inputs, dict) and isinstance(current_inputs, dict):
        for name in sorted(previous_inputs.keys() | current_inputs.keys()):
            fields.append((f"inputs.{name}", ("inputs", name)))
    else:
        fields.append(("inputs", ("inputs",)))

    differences = []
    for label, path in fields:
        previous_value = nested_get(previous_manifest, path)
        current_value = nested_get(current_manifest, path)
        if previous_value != current_value:
            differences.append(
                {
                    "field": label,
                    "previous": previous_value,
                    "current": current_value,
                }
            )

    return {
        "available": True,
        "matches": not differences,
        "differences": differences,
    }
