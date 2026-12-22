"""Dispatch a resolved configuration: the Kubernetes → S3 → PBS path.

``full-run`` and ``emulate``, ``pbs-from-s3`` (re-analyses and
notebooks over stored runs), ``compare-versions`` and ``mainnet-sync``. The local Docker, Podman and
shared-storage paths were removed on 2026-12-05.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.console import EXIT_FAILURE, EXIT_RETRYABLE, exit_with_error
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution.pbs.kerberos import kerberos_ticket_renewal
from coinjoin_pipeline.execution.emulation import run_kubernetes_emulation
from coinjoin_pipeline.execution.markers import RunFailedError, is_setup_error
from coinjoin_pipeline.execution.staging import stage_kubernetes_run
from coinjoin_pipeline.execution.stage_submission import submit_pbs_graph
from coinjoin_pipeline.execution.conductor import launch_full_run
from coinjoin_pipeline.execution.resume import resume_full_run


def _print_dry_run(args: PipelineConfiguration) -> None:
    """Say what a dry run renders instead of applying it."""
    print(f"[dry-run] action: {args.experiment.action}")
    if args.launch.resume_run:
        return
    print(f"[dry-run] engine: {args.experiment.engine}")
    if args.experiment.action == "emulate":
        print("[dry-run] Kubernetes resources will be rendered but not applied with kubectl.")
    elif args.experiment.action == "full-run":
        print("[dry-run] Kubernetes resources and PBS job scripts will be rendered but not submitted.")
    else:
        print("[dry-run] PBS job script will be rendered but not submitted with qsub.")


def _pbs_credentials(args: PipelineConfiguration) -> AbstractContextManager[None]:
    """Keep the Kerberos ticket that qstat/qdel need alive while an S3 full-run waits on PBS.

    pbs-from-s3 and mainnet-sync only submit and return, so the ticket they start with
    is enough for qsub and a rollback qdel; they need no renewable ticket.
    """
    return nullcontext() if args.launch.dry_run else kerberos_ticket_renewal()


def _dispatch(context: RunContext) -> None:
    args = context.config
    if args.experiment.action == "mainnet-sync":
        from coinjoin_pipeline.execution.mainnet_sync import submit_sync

        submit_sync(args)
    elif args.experiment.action == "pbs-from-s3":
        submit_pbs_graph(args, image_lock=context.image_lock)
    elif args.experiment.action == "compare-versions":
        from coinjoin_pipeline.execution.version_comparison import compare_versions

        with nullcontext() if args.launch.detach else _pbs_credentials(args):
            compare_versions(args)
    elif args.experiment.action == "emulate":
        if not args.launch.dry_run:
            stage_kubernetes_run(args, context.publication)
        run_kubernetes_emulation(args, scenario_text=context.scenario_text)
    elif args.launch.drive:
        # What the conductor job runs: bring the run from its records to its report.
        with _pbs_credentials(args):
            resume_full_run(args)
    else:
        # Submitting is one qsub; only following the job for hours needs a ticket that lasts.
        with nullcontext() if args.launch.detach else _pbs_credentials(args):
            launch_full_run(context)


def run_configuration(context: RunContext) -> None:
    args = context.config
    if args.launch.dry_run:
        _print_dry_run(args)
    try:
        _dispatch(context)
    except RunFailedError as error:
        exit_with_error(error)
    except (OSError, RuntimeError) as error:
        # S3, Kubernetes and PBS errors are all RuntimeErrors. Under --drive, one that stops
        # the job driving a run is S3's, Kubernetes' or PBS's, and that job drives the run
        # again while the run's retries allow (conductor.sh). A setup that only the user can
        # fix (a missing kubeconfig, credentials Kubernetes rejects, a queue PBS does not know)
        # fails the run at once instead.
        retryable = args.launch.drive and not is_setup_error(error)
        exit_with_error(error, EXIT_RETRYABLE if retryable else EXIT_FAILURE)
