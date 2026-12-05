"""Dispatch a resolved configuration: the Kubernetes → S3 → PBS path.

``full-run`` and ``emulate``, ``pbs-from-s3`` (re-analyses and
notebooks over stored runs) and ``mainnet-sync``. The local Docker, Podman and
shared-storage paths were removed on 2026-12-05.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.console import EXIT_FAILURE, EXIT_RETRYABLE
from coinjoin_pipeline.execution.locks import acquire_lock, command_lock_path
from coinjoin_pipeline.execution.pbs.kerberos import kerberos_ticket_renewal
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.pipeline_logging import exit_with_error
from coinjoin_pipeline.execution.s3_emulation import run_s3_kubernetes_emulation
from coinjoin_pipeline.execution.s3_markers import RunFailedError, is_setup_error
from coinjoin_pipeline.execution.s3_staging import stage_kubernetes_s3_run
from coinjoin_pipeline.execution.s3_submission import submit_s3_pbs_graph
from coinjoin_pipeline.execution.s3_conductor import launch_s3_full_run
from coinjoin_pipeline.execution.s3_resume import resume_s3_full_run
from coinjoin_pipeline.storage.s3 import ArtifactTransportError



def _print_dry_run(args: PipelineConfiguration) -> None:
    """Say what a dry run renders instead of applying it."""
    print(f"[dry-run] action: {args.action}")
    print(f"[dry-run] engine: {args.engine}")
    if args.action == "emulate":
        print("[dry-run] Kubernetes resources will be rendered but not applied with kubectl.")
    elif args.action == "full-run":
        print("[dry-run] Kubernetes resources and PBS job scripts will be rendered but not submitted.")
    else:
        print("[dry-run] PBS job script will be rendered but not submitted with qsub.")


def _pbs_credentials(args: PipelineConfiguration) -> AbstractContextManager[None]:
    """Keep the Kerberos ticket that qstat/qdel need alive while an S3 full-run waits on PBS.

    pbs-from-s3 and mainnet-sync only submit and return, so the ticket they start with
    is enough for qsub and a rollback qdel; they need no renewable ticket.
    """
    return nullcontext() if args.dry_run else kerberos_ticket_renewal()


def run_configuration(args: PipelineConfiguration) -> None:
    if args.dry_run:
        _print_dry_run(args)
    else:
        try:
            acquire_lock(command_lock_path(args, args.runs_path))
        except RuntimeError as error:
            exit_with_error(error)

    if args.action == "mainnet-sync":
        from coinjoin_pipeline.execution.mainnet_sync import submit_sync

        try:
            submit_sync(args)
        except (ArtifactTransportError, OSError, PBSError, RuntimeError) as error:
            exit_with_error(error)
    elif args.action == "pbs-from-s3":
        try:
            submit_s3_pbs_graph(args)
        except (ArtifactTransportError, OSError, PBSError, RuntimeError) as error:
            exit_with_error(error)
    elif args.action == "emulate":
        try:
            if not args.dry_run:
                stage_kubernetes_s3_run(args)
            run_s3_kubernetes_emulation(args)
        except (ArtifactTransportError, RuntimeError) as error:
            exit_with_error(error)
    else:
        try:
            if args.drive:
                # What the conductor job runs: bring the run from its records to its report.
                with _pbs_credentials(args):
                    resume_s3_full_run(args)
            else:
                # Submitting is one qsub; only following the job for hours needs a ticket that lasts.
                with nullcontext() if args.detach else _pbs_credentials(args):
                    launch_s3_full_run(args)
        except RunFailedError as error:
            exit_with_error(error)
        except (OSError, PBSError, RuntimeError) as error:
            # Anything else that stops the job driving a run is S3's, Kubernetes' or PBS's,
            # and that job drives the run again while the run's retries allow (conductor.sh).
            # A setup that only the user can fix (a missing kubeconfig, credentials Kubernetes
            # rejects, a queue PBS does not know) fails the run at once instead.
            retryable = args.drive and not is_setup_error(error)
            exit_with_error(error, EXIT_RETRYABLE if retryable else EXIT_FAILURE)
