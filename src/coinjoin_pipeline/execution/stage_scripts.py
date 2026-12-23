"""Render the planned analysis jobs. Scheduler IDs and submission belong to stage_submission."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from coinjoin_pipeline.configuration import Experiment, required
from coinjoin_pipeline.execution.pbs.commands import (
    blocksci_analysis_pbs_command,
    blocksci_export_pbs_command,
    blocksci_external_report_pbs_command,
    blocksci_notebook_pbs_command,
    blocksci_parse_pbs_command,
    blocksci_pbs_command,
    blocksci_script_pbs_command,
    blocksci_update_pbs_command,
    coinjoin_analysis_pbs_command,
)
from coinjoin_pipeline.execution.pbs.renderers import (
    render_blocksci_analyze_pbs,
    render_blocksci_index_backup_pbs,
    render_blocksci_parse_pbs,
    render_blocksci_pbs,
    render_blocksci_update_pbs,
    render_coinjoin_analysis_dumplings_pbs,
    render_coinjoin_analysis_pbs,
    render_coinjoin_tools_pbs,
    render_dumplings_pbs,
    render_mappings_pbs,
    render_unified_report_pbs,
)
from coinjoin_pipeline.execution.stages import StageKind, StagePlan
from coinjoin_pipeline.images import resolve_unified_report_image, resolve_uploader_image
from coinjoin_pipeline.registry import ImagePins
from coinjoin_pipeline.storage.s3 import S3Target


@dataclass(frozen=True)
class StageScripts:
    """Select the renderer and freeze the local inputs of a single PBS job."""

    args: Experiment
    target: S3Target
    pins: ImagePins = field(default_factory=ImagePins)

    def render(self, stage: StagePlan) -> str:
        match stage.kind:
            case StageKind.BASELINE:
                return self._analysis(stage)
            case StageKind.MAPPINGS:
                return self._mappings(stage)
            case StageKind.DUMPLINGS:
                return self._dumplings(stage)
            case StageKind.BLOCKSCI_UPDATE:
                return self._update(stage)
            case StageKind.BLOCKSCI_PARSE:
                return self._parse(stage)
            case StageKind.BLOCKSCI_WORK:
                return self._blocksci_work_script(stage)
            case StageKind.REPORT:
                return self._report(stage)
            case _:
                raise ValueError(f"Unknown analysis stage {stage.name}")

    def _analysis(self, stage: StagePlan) -> str:
        if self.args.coinjoin_analysis.program:
            return render_coinjoin_tools_pbs(
                target=self.target,
                image=stage.images[0],
                resources=stage.resources,
                options=self.args.coinjoin_analysis,
            )
        if self.args.dumplings_uri:
            # Mainnet: the baseline comes from the latest Dumplings snapshot, not an emulation.
            return render_coinjoin_analysis_dumplings_pbs(
                pins=self.pins,
                target=self.target,
                image=stage.images[0],
                resources=stage.resources,
                dumplings_uri=self.args.dumplings_uri,
                coinjoin_type=self.args.coinjoin_type,
                explorer_uri=self.args.explorer_uri,
                explorer_source=Path(self.args.explorer_source).expanduser() if self.args.explorer_source else None,
            )
        return render_coinjoin_analysis_pbs(
            pins=self.pins,
            target=self.target,
            image=stage.images[0],
            resources=stage.resources,
            command=coinjoin_analysis_pbs_command("collect_docker"),
        )

    def _mappings(self, stage: StagePlan) -> str:
        return render_mappings_pbs(
            target=self.target,
            enumerator_image=stage.images[0],
            sake_image=stage.images[1],
            settings=self.args.mappings,
            resources=stage.resources,
        )

    def _dumplings(self, stage: StagePlan) -> str:
        core, scanner = stage.images
        return render_dumplings_pbs(
            target=self.target,
            core_image=core,
            dumplings_image=scanner,
            min_ww2_inputs=self.args.min_input_count,
            resources=stage.resources,
        )

    def _update(self, stage: StagePlan) -> str:
        return render_blocksci_update_pbs(
            pins=self.pins,
            target=self.target,
            image=stage.images[0],
            resources=stage.resources,
            blocksci=self.args.blocksci,
            multijob=stage.multijob,
            command=blocksci_update_pbs_command(self.target.run_id),
        )

    def _parse(self, stage: StagePlan) -> str:
        blocksci = self.args.blocksci
        if blocksci.external_bitcoin_datadir or blocksci.bitcoin_blocks_uri:
            # An external chain is mounted as the coin directory itself, bounded by the requested height.
            command = blocksci_parse_pbs_command(
                self.target.run_id,
                coin_type=required(blocksci.network, "blocksci.network"),
                disk_path="/mnt/data",
                max_block_expression=str(required(blocksci.max_block, "blocksci.max_block") + 1),
            )
        else:
            command = blocksci_parse_pbs_command(self.target.run_id)
        return render_blocksci_parse_pbs(
            pins=self.pins,
            target=self.target,
            image=stage.images[0],
            resources=stage.resources,
            blocksci=blocksci,
            multijob=stage.multijob,
            command=command,
        )

    def _blocksci_work_script(self, stage: StagePlan) -> str:
        blocksci = self.args.blocksci
        if blocksci.task == "backup":
            # The backup only archives the index; it runs no BlockSci image.
            return render_blocksci_index_backup_pbs(
                target=self.target,
                resources=stage.resources,
                blocksci=blocksci,
                multijob=stage.multijob,
            )
        if blocksci.workflow == "combined":
            return render_blocksci_pbs(
                pins=self.pins,
                target=self.target,
                image=stage.images[0],
                resources=stage.resources,
                command=blocksci_pbs_command(self.target.run_id, self.args, pins=self.pins),
            )
        match blocksci.operation:
            case "analyze":
                command = blocksci_analysis_pbs_command(self.target.run_id, self.args, pins=self.pins)
            case "external":
                command = blocksci_external_report_pbs_command(self.target.run_id, self.args, pins=self.pins)
            case "script":
                command = blocksci_script_pbs_command(self.target.run_id, self.args)
            case "notebook":
                command = blocksci_notebook_pbs_command(blocksci.notebook_port)
            case _:
                raise ValueError(f"Unknown BlockSci operation {blocksci.operation}")
        return render_blocksci_analyze_pbs(
            pins=self.pins,
            target=self.target,
            image=stage.images[0],
            resources=stage.resources,
            blocksci=blocksci,
            multijob=stage.multijob,
            command=command,
            mode=stage.name,
        )

    def _report(self, stage: StagePlan) -> str:
        report_image = resolve_unified_report_image(self.args)
        return render_unified_report_pbs(
            pins=self.pins,
            target=self.target,
            image=stage.images[0],
            command=blocksci_export_pbs_command(
                self.target.run_id,
                self.args,
                uploader_image=resolve_uploader_image(self.args),
                unified_report_image=self.pins.resolve(report_image),
            ),
            resources=stage.resources,
            artifacts=stage.artifacts,
        )
