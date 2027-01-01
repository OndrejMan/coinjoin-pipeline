"""Offline tests of the conductor, including two competing submissions in one namespace."""

import json
import subprocess
from dataclasses import replace
from unittest import mock

import pytest
from test_emulation_retry import Run, full_run

from coinjoin_pipeline.execution import emulation_quota as quota
from coinjoin_pipeline.execution import kubernetes, quota_admission as gate
from coinjoin_pipeline.execution.markers import RunFailedError, RunSetupError
from coinjoin_pipeline.storage.s3 import ArtifactTransportError


def scenario(count=31, version="2.6.0"):
    return {"default_version": version, "wallets": [{} for _ in range(count)]}


def config(tmp_path):
    settings = full_run(tmp_path, 2)
    (tmp_path / "scenario.json").write_text(json.dumps(scenario()), encoding="utf-8")
    return settings


def limit(hard="70", used="0", key="requests.cpu"):
    return {"status": {"hard": {key: hard}, "used": {key: used}}}


def labels(run, owner="alice"):
    return {"coinjoin.run-id": run, "coinjoin.owner": owner}


def pod(cpu, run="other", owner="alice", phase="Running"):
    return {
        "metadata": {"labels": labels(run, owner)},
        "spec": {"containers": [{"resources": {"requests": {"cpu": cpu}}}]},
        "status": {"phase": phase},
    }


def job(cpu, run="other", owner="alice"):
    return {
        "metadata": {
            "labels": labels(run, owner),
            "annotations": {"coinjoin.io/planned-quota": json.dumps({"requests.cpu": cpu})},
        }
    }


class Cluster:
    """Model the API server's create-if-absent and resourceVersion precondition."""

    def __init__(self):
        self.quotas = [limit()]
        self.pods = []
        self.services = []
        self.jobs = []
        self.gate = None
        self.calls = []
        self.version = 0

    def __call__(self, _path, verb, resource, *args, namespace, input_text):
        assert namespace == "shared-ns"
        self.calls.append((verb, resource))
        if verb == "get":
            if resource == "configmap":
                assert args[0] == gate.GATE and "--ignore-not-found" in args
                return self.reply(self.gate)
            items = {"resourcequotas": self.quotas, "pods": self.pods, "jobs.batch": self.jobs, "services": self.services}
            return self.reply({"items": items[resource]})
        if verb == "create":
            if self.gate:
                return self.reply(None, "AlreadyExists")
            self.gate = json.loads(input_text)
            assert self.gate["metadata"]["name"] == gate.GATE
        else:
            assert verb == "patch" and args[0] == gate.GATE
            patch = json.loads(args[args.index("-p") + 1])
            if patch["metadata"]["resourceVersion"] != str(self.version):
                return self.reply(None, "Error from server (Conflict): the object has been modified")
            self.gate["data"].update(patch["data"])
        self.version += 1
        self.gate["metadata"]["resourceVersion"] = str(self.version)
        return self.reply(self.gate)

    @staticmethod
    def reply(value, error=""):
        return subprocess.CompletedProcess([], int(bool(error)), "" if value is None else json.dumps(value), error)


@pytest.mark.parametrize(
    ("engine", "version", "size", "requests", "limits", "pods"),
    [
        ("wasabi", "2.6.0", 31, 8950, 19681, 36),
        ("wasabi", "2.6.0", 62, 12050, 24362, 67),
        ("wasabi", "latest", 10, 2500, 11510, 14),
        ("wasabi", "2.0.4", 10, 4100, 10510, 14),
        ("wasabi", "2.0.3", 1, 3400, 9450, 5),
        ("joinmarket", "joinmarket", 2, 2950, 6902, 7),
    ],
)
def test_peak_includes_all_wallets_and_the_job(engine, version, size, requests, limits, pods):
    need = quota.scenario_peak(engine, scenario(size, version))
    assert (need["requests.cpu"], need["limits.cpu"], need["pods"]) == (requests, limits, pods)
    assert (need["services"], need["services.nodeports"]) == (pods - 1, pods)
    assert quota.plan_usage(json.loads(quota.annotation(need))) == need


@pytest.mark.parametrize(
    ("wallets", "cpu_milli", "memory_mib", "limit_cpu_milli", "limit_memory_mib"),
    [
        (16, 3200, 10240, 15416, 15936),
        (17, 3275, 10688, 15567, 16608),
        (27, 4025, 15168, 17077, 23328),
        (28, 8650, 15616, 19228, 24000),
        (32, 9050, 17408, 19832, 26688),
        (33, 9150, 26112, 19983, 39744),
        (146, 20450, 98432, 37046, 148224),
    ],
)
def test_wasabi_26_quota_for_long_and_large_runs(wallets, cpu_milli, memory_mib, limit_cpu_milli, limit_memory_mib):
    need = quota.scenario_peak("wasabi", scenario(wallets))
    assert need["requests.cpu"] == cpu_milli
    assert need["limits.cpu"] == limit_cpu_milli
    assert need["requests.memory"] == memory_mib * quota.MIB
    assert need["limits.memory"] == limit_memory_mib * quota.MIB


@pytest.mark.parametrize("version,base", [("2.6.0", 9000), ("latest", 6000)])
@pytest.mark.parametrize("wallets,limit", [(27, 4000), (28, 6000)])
def test_coordinator_limit_counts_wallets_including_delayed_starts(version, base, wallets, limit):
    data = scenario(wallets, version)
    data["distributor_version"] = version
    data["wallets"][-1]["delay_rounds"] = 2
    need = quota.scenario_peak("wasabi", data)
    assert need["limits.cpu"] == base + limit + wallets * 151


@pytest.mark.parametrize("count", [27, 28, 32, 33])
def test_shared_service_version_selects_profiles_for_mixed_wallets(count):
    mixed = scenario(count, "2.0.5")
    mixed["distributor_version"] = "2.6.0"
    assert quota.scenario_peak("wasabi", mixed) == quota.scenario_peak("wasabi", scenario(count))
    mixed.pop("distributor_version")
    mixed["wallets"][-1] = {"version": "2.6.0", "delay_rounds": 2}
    assert quota.scenario_peak("wasabi", mixed) == quota.scenario_peak("wasabi", scenario(count))


def test_lab_profiles_export_rounded_limits_and_the_inclusive_threshold():
    model = quota.lab_profiles()
    assert model["schema_version"] == 4
    small, medium = model["profiles"]["wasabi-coordinator"]
    assert small["versions"] == ["2.6.0", "latest"]
    assert medium["versions"] == ["2.6.0"] and medium["max_clients"] == 32
    assert medium["usage"]["limits.cpu"] == 6 and medium["usage"]["requests.memory"] == 1024 * quota.MIB
    assert small["max_clients"] == 27 and small["usage"]["limits.cpu"] == 4
    assert model["pods"]["wasabi-coordinator"]["limits.cpu"] == 6
    assert model["pods"]["wasabi-client"]["limits.cpu"] == 0.151


@pytest.mark.parametrize("size,used,fits", [(55, "128Mi", True), (56, "0", True), (56, "1Mi", False)])
def test_reserve_cannot_block_a_run_in_an_empty_namespace_or_hide_real_usage(size, used, fits):
    need = quota.scenario_peak("wasabi", scenario(size))
    quotas = [limit("40Gi", used, "requests.memory")]
    assert quota.decide(quotas, [], [], need, "alice").fits is fits


@pytest.mark.parametrize(("resource", "hard"), [("services", "4"), ("count/services", "4"), ("services.nodeports", "5")])
def test_impossible_service_peak_fails_before_the_first_job(tmp_path, resource, hard):
    settings = full_run(tmp_path, 0)
    (tmp_path / "scenario.json").write_text(json.dumps(scenario(1)))
    cluster = Cluster()
    cluster.quotas = [limit(hard, key=resource)]
    run = Run(waits=[None])
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunSetupError, match="empty namespace"):
        run.drive(settings, cluster=cluster)
    assert not run.started and cluster.gate is None
    pause.assert_not_called()


@pytest.mark.parametrize(("resource", "hard"), [("services", "5"), ("services.nodeports", "6")])
def test_temporary_service_shortage_waits_with_a_lab_plan(tmp_path, resource, hard):
    settings = full_run(tmp_path, 0)
    (tmp_path / "scenario.json").write_text(json.dumps(scenario(1)))
    plan = json.loads(quota.annotation(quota.scenario_peak("wasabi", scenario(1))))
    lab = {k: v for k, v in plan.items() if not k.startswith("services")}
    config_with_plan = replace(settings.experiment.kubernetes, planned_quota=json.dumps(lab))
    settings = replace(settings, experiment=replace(settings.experiment, kubernetes=config_with_plan))
    cluster = Cluster()
    cluster.quotas = [limit(hard, "1", resource)]
    run = Run(waits=[None])

    def clear(_seconds):
        assert not run.started and cluster.gate is None
        cluster.quotas = [limit(hard, key=resource)]

    with mock.patch.object(gate.time, "sleep", side_effect=clear) as wait:
        run.drive(settings, cluster=cluster)
    wait.assert_called_once()
    assert 270 <= wait.call_args.args[0] <= 330
    assert run.started == [1] and cluster.calls.count(("get", "services")) == 2


def test_service_reservations_only_count_the_unallocated_share_per_owner():
    pending = job("2")
    pending["metadata"]["annotations"]["coinjoin.io/planned-quota"] = json.dumps({"pods": "6"})
    service = {
        "metadata": {"labels": labels("other", "alice")},
        "spec": {"type": "NodePort", "ports": [{"nodePort": 30001}, {"nodePort": 30002}]},
    }
    need = quota.scenario_peak("wasabi", scenario(1))
    limits = [limit("10", "1", "services"), limit("12", "2", "services.nodeports")]
    assert quota.decide(limits, [], [pending], need, "alice", services=[service]).fits
    service["metadata"]["labels"] = labels("other", "bob")
    for constraint in limits:
        assert not quota.decide([constraint], [], [pending], need, "alice", services=[service]).fits


def test_service_usage_can_lead_the_quota_snapshot():
    service = {"metadata": {}, "spec": {"type": "NodePort", "ports": [{"nodePort": 30001}]}}
    need = quota.scenario_peak("wasabi", scenario(1))
    for constraint in [limit("5", key="services"), limit("6", key="services.nodeports")]:
        assert not quota.decide([constraint], [], [], need, None, services=[service]).fits
    service["spec"] = {"type": "ClusterIP", "ports": [{"port": 80}]}
    assert quota.decide([limit("6", key="services.nodeports")], [], [], need, None, services=[service]).fits


def test_unallocated_peaks_live_pods_and_namespace_usage_are_not_double_counted():
    pods = [pod("2"), pod("5", owner="bob"), pod("50", phase="Failed")]
    jobs = [job("12"), job("11"), job("35", run="done")]
    jobs[-1]["status"] = {"conditions": [{"type": "Complete", "status": "True"}]}
    # 7 observed + (12 - 2) not yet started + 2 headroom + 18 requested.
    need = quota.Usage({"requests.cpu": 18000})
    assert quota.decide([limit("37", "4", "cpu")], pods, jobs, need, "alice").fits
    assert not quota.decide([limit("37", "8")], pods, jobs, need, "alice").fits
    assert not quota.decide([limit("50"), limit("36")], pods, jobs, need, "alice").fits


@pytest.mark.parametrize(
    ("key", "hard", "used"),
    [
        ("requests.memory", "4Gi", "1600Mi"),
        ("memory", "4Gi", "2Gi"),
        ("limits.memory", "4Gi", "2.1e9"),
        ("limits.cpu", "10", "5500m"),
        ("pods", "5", "4"),
    ],
)
def test_each_resource_can_prevent_submission(key, hard, used):
    need = quota.plan_usage({"requests.memory": "2Gi", "limits.memory": "2Gi", "limits.cpu": "2", "pods": "2"})
    assert not quota.decide([limit(hard, used, key)], [], [], need, None).fits


def test_waits_with_no_new_attempt_until_the_entire_scenario_fits(tmp_path, monkeypatch, capsys):
    cluster = Cluster()
    cluster.quotas = [limit(used="69970m")]
    run = Run(upload="failed", submitted=1, waits=[None])
    # First even the node cannot fit. Then the base fits but the wallets cannot.
    # The third observation is sufficient for the entire peak and the margin.
    polls = iter(["60.5", "59.05"])
    delays = iter([270, 330])
    monkeypatch.setattr(gate, "poll_delay", lambda _: next(delays))

    def advance(seconds):
        assert seconds > 0 and run.prepared == [1] and run.started == []
        assert run.submitted == 1 and run.job is None and cluster.gate is None
        cluster.quotas = [limit(used=next(polls))]

    monkeypatch.setattr(gate.time, "sleep", advance)
    run.drive(config(tmp_path), cluster=cluster)
    assert run.started == [2] and run.prepared == [1]
    assert cluster.calls.count(("get", "resourcequotas")) == 3
    assert cluster.gate["data"]["until"] == "0"
    text = capsys.readouterr().out
    assert text.count("Starting emulation attempt 2") == 1
    assert "waiting 270s" in text and "waiting 330s" in text
    assert "used=69970" in text and "need=8950" in text


def test_every_attempt_takes_a_fresh_snapshot_and_keeps_the_plan(tmp_path):
    cluster = Cluster()
    run = Run(waits=[ArtifactTransportError("failed"), ArtifactTransportError("failed"), None])
    with mock.patch.object(run, "launch", wraps=run.launch) as launch:
        run.drive(config(tmp_path), cluster=cluster)
    assert run.started == [1, 2, 3]
    for resource in ("resourcequotas", "jobs.batch", "pods"):
        assert cluster.calls.count(("get", resource)) == 3
    assert ("get", "services") not in cluster.calls
    for call in launch.call_args_list:
        plan = json.loads(call.args[0].experiment.kubernetes.planned_quota)
        assert plan["requests.cpu"] == "8.95"
        assert plan["services"] == "35" and plan["services.nodeports"] == "36"


def test_interrupted_wait_is_resumable_and_never_charges_a_retry(tmp_path, monkeypatch):
    settings = config(tmp_path)
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run(job=None, submitted=2, waits=[None])
    monkeypatch.setattr(gate.time, "sleep", mock.Mock(side_effect=KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        run.drive(settings, cluster=cluster)
    assert run.submitted == 2 and not run.started
    cluster.quotas = [limit()]
    run.drive(settings, cluster=cluster)
    assert run.started == [3]


def test_missing_first_receipt_survives_interruption_after_archiving(tmp_path, monkeypatch):
    settings = config(tmp_path)
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run(upload="failed", submitted=0, waits=[None])
    monkeypatch.setattr(gate.time, "sleep", mock.Mock(side_effect=KeyboardInterrupt))
    with mock.patch.object(run, "launch", wraps=run.launch) as launch:
        with pytest.raises(KeyboardInterrupt):
            run.drive(settings, cluster=cluster)
        launch.assert_not_called()
        assert run.submitted == 1 and run.upload is None
        cluster.quotas = [limit()]
        run.drive(settings, cluster=cluster)
        launch.assert_called_once()
    assert run.submitted == 2


def test_transient_api_error_and_missing_usage_never_admit_blindly(tmp_path, monkeypatch):
    cluster = Cluster()
    run = Run(submitted=1, waits=[None])
    errors = iter([Cluster.reply(None, "transport timeout"), Cluster.reply({"items": [{"status": {}}]})])

    def read(*args, **kwargs):
        error = next(errors, None)
        return error if error else cluster(*args, **kwargs)

    sleep = mock.Mock()
    monkeypatch.setattr(gate.time, "sleep", sleep)
    run.drive(config(tmp_path), cluster=read)
    assert sleep.call_count == 2 and run.started == [2]


def test_impossible_peak_and_denied_access_fail_without_charging(tmp_path):
    run = Run(submitted=1)
    cluster = Cluster()
    cluster.quotas = [limit("8")]
    with pytest.raises(RunSetupError, match="empty namespace"):
        run.drive(config(tmp_path), cluster=cluster)
    with pytest.raises(RunSetupError, match="Forbidden"):
        run.drive(config(tmp_path), cluster=lambda *_a, **_kw: Cluster.reply(None, "Error (Forbidden)"))
    assert run.started == [] and run.submitted == 1


def test_dry_run_and_adoption_never_take_a_reservation(tmp_path):
    settings = config(tmp_path)
    cluster = Cluster()
    Run(submitted=1, upload="failed").drive(
        replace(settings, launch=replace(settings.launch, dry_run=True)), cluster=cluster
    )
    Run(submitted=1, job={"status": {"active": 1}}, waits=[None]).drive(settings, cluster=cluster)
    assert not cluster.calls


def test_stale_snapshot_cannot_submit_after_another_conductor_won(tmp_path, monkeypatch):
    cluster = Cluster()
    settings = config(tmp_path)
    cluster.quotas = [limit("16")]
    other = gate._Namespace(tmp_path / "kubeconfig", "shared-ns")
    monkeypatch.setattr(gate, "kubectl", cluster)
    stale = other.revision()
    with gate.admission(settings, 1, gate.QuotaBudget()):
        with pytest.raises(RuntimeError, match="another conductor"):
            other.revision()
        cluster.jobs.append(job("8.95"))
    with pytest.raises(RuntimeError, match="AlreadyExists"):
        other.exchange(stale, 100)
    revision = other.revision()
    with mock.patch.object(gate.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        with gate.admission(settings, 2, gate.QuotaBudget()):
            pytest.fail("the existing Job has a plan even without visible pods")
    cluster.jobs.clear()
    with gate.admission(settings, 2, gate.QuotaBudget()):
        with pytest.raises(RuntimeError, match="Conflict"):
            other.exchange(revision, 100)


def test_patch_conflict_after_ten_quota_waits_repeats_the_entire_probe(tmp_path, monkeypatch):
    cluster = Cluster()
    cluster.quotas = [limit(used="70"), limit("100", key="services")]
    monkeypatch.setattr(gate, "kubectl", cluster)
    other = gate._Namespace(tmp_path / "kubeconfig", "shared-ns")
    other.exchange(None, 0)
    waits = []

    def advance(seconds):
        waits.append(seconds)
        if len(waits) == 10:
            cluster.quotas[0] = limit()

    def race(path, verb, resource, *args, **kwargs):
        if verb == "patch" and len(waits) == 10:
            # A different submitter took and released the claim since the last read.
            cluster.version += 2
            cluster.gate["metadata"]["resourceVersion"] = str(cluster.version)
        return cluster(path, verb, resource, *args, **kwargs)

    monkeypatch.setattr(gate.time, "sleep", advance)
    run = Run(waits=[None]).drive(config(tmp_path), cluster=race)
    assert run.started == [1] and not run.prepared
    assert len(waits) == 11 and 0.9 <= waits[-1] <= 1.1
    for resource in ("resourcequotas", "jobs.batch", "pods", "services"):
        assert cluster.calls.count(("get", resource)) == 12
    assert cluster.gate["data"]["until"] == "0"


def test_create_race_waits_for_release_then_counts_the_winners_job(tmp_path, monkeypatch):
    cluster = Cluster()
    cluster.quotas = [limit("16")]
    budget = gate.QuotaBudget()
    waits = []

    def race(path, verb, resource, *args, **kwargs):
        if verb == "create":
            cluster(path, verb, resource, *args, **kwargs)  # another conductor created it first
        return cluster(path, verb, resource, *args, **kwargs)

    def advance(seconds):
        waits.append(seconds)
        if len(waits) == 2:
            cluster.jobs.append(job("8.95"))
            cluster.gate["data"]["until"] = "0"
        elif len(waits) == 3:
            cluster.jobs.clear()

    monkeypatch.setattr(gate, "kubectl", race)
    monkeypatch.setattr(gate.time, "sleep", advance)
    with gate.admission(config(tmp_path), 1, budget):
        assert not cluster.jobs
    assert len(waits) == 3
    assert 0.9 <= waits[0] <= 1.1 and 9 <= waits[1] <= 11 and 270 <= waits[2] <= 330
    assert budget.conflicts == budget.rechecks == 1


def test_persistent_conflicts_have_five_short_retries_and_no_quota_waits(tmp_path, monkeypatch):
    cluster = Cluster()
    budget = gate.QuotaBudget()

    def busy(path, verb, resource, *args, **kwargs):
        if verb == "create":
            return Cluster.reply(None, "Error from server (AlreadyExists): configmaps already exists")
        return cluster(path, verb, resource, *args, **kwargs)

    monkeypatch.setattr(gate, "kubectl", busy)
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunFailedError, match="5 ConfigMap conflict"):
        with gate.admission(config(tmp_path), 1, budget):
            pytest.fail("no claim was acquired")
    for call, delay in zip(pause.call_args_list, (1, 2, 4, 8, 16), strict=True):
        assert 0.9 * delay <= call.args[0] <= 1.1 * delay
    assert budget.rechecks == 0 and cluster.calls.count(("get", "resourcequotas")) == 6


def test_busy_claim_wait_is_bounded_even_if_the_holder_keeps_renewing(tmp_path, monkeypatch):
    cluster = Cluster()
    monkeypatch.setattr(gate, "kubectl", cluster)
    other = gate._Namespace(tmp_path / "kubeconfig", "shared-ns")
    other.exchange(None, int(gate.time.time()) + 2 * gate.CLAIM_SECONDS)
    budget = gate.QuotaBudget()
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunFailedError, match="ConfigMap claim"):
        with gate.admission(config(tmp_path), 1, budget):
            pytest.fail("the other conductor still holds the claim")
    assert sum(call.args[0] for call in pause.call_args_list) == gate.CLAIM_SECONDS
    assert budget.rechecks == budget.conflicts == 0
    assert cluster.version == 1


@pytest.mark.parametrize("time_left", [0, 5])
def test_conflict_respects_deadline_before_sleep_and_after_resampling(tmp_path, monkeypatch, time_left):
    settings = config(tmp_path)
    cluster = Cluster()
    now = mock.Mock(return_value=1000)
    monkeypatch.setattr(gate.time, "time", now)
    reserve = gate.EMULATION_JOB_START_TIMEOUT_SECONDS + settings.experiment.emulation_timeout
    reserve += gate.RUN_RESOURCES_GONE_TIMEOUT_SECONDS
    monkeypatch.setenv("COINJOIN_CONDUCTOR_DEADLINE", str(1000 + reserve + time_left))

    def race(path, verb, resource, *args, **kwargs):
        if verb == "create" and now.return_value == 1000:
            return Cluster.reply(None, "AlreadyExists")
        return cluster(path, verb, resource, *args, **kwargs)

    def slow_check(_seconds):
        now.return_value += 6

    run = Run()
    with (
        mock.patch.object(gate.time, "sleep", side_effect=slow_check) as pause,
        pytest.raises(RunFailedError, match="PBS walltime"),
    ):
        run.drive(settings, cluster=race)
    assert pause.call_count == int(time_left > 0) and not run.started
    assert cluster.gate is None or cluster.gate["data"]["until"] == "0"


def test_expired_claim_is_recovered_and_failed_apply_releases_it(tmp_path, monkeypatch):
    cluster = Cluster()
    monkeypatch.setattr(gate, "kubectl", cluster)
    ns = gate._Namespace(tmp_path / "kubeconfig", "shared-ns")
    stale = ns.exchange(None, 1)
    run = Run(submitted=1)

    def fail(_settings):
        ns.release(stale)
        assert int(cluster.gate["data"]["until"]) > 1
        raise RuntimeError("real apply failure")

    run.launch = fail
    with pytest.raises(RuntimeError, match="real apply failure"):
        run.drive(config(tmp_path), cluster=cluster)
    assert cluster.gate["data"]["until"] == "0"
    assert run.started == []


def test_preflight_for_conductors_checks_namespace_permissions():
    with mock.patch.object(kubernetes, "_preflight", return_value="yes") as check:
        kubernetes.kubernetes_auth_preflight(mock.sentinel.path, "ns", None, full_run=True)
    for verb, kind in [("list", "resourcequotas"), ("get", "configmaps"), ("patch", "configmaps")]:
        check.assert_any_call(mock.sentinel.path, "auth", "can-i", verb, kind, namespace="ns")


def test_larger_lab_plan_takes_precedence_and_no_job_starts_while_waiting(tmp_path, monkeypatch):
    settings = config(tmp_path)
    peak = quota.scenario_peak("wasabi", scenario(62))
    plan = quota.annotation(peak)
    cluster = Cluster()
    cluster.quotas = [limit(used="58")]
    config_with_plan = replace(settings.experiment.kubernetes, planned_quota=plan)
    settings = replace(settings, experiment=replace(settings.experiment, kubernetes=config_with_plan))
    run = Run(submitted=1, waits=[None])

    def clear(_seconds):
        assert not run.started and run.job is None
        cluster.quotas = [limit(used="20")]

    monkeypatch.setattr(gate.time, "sleep", clear)
    with mock.patch.object(run, "launch", wraps=run.launch) as launch:
        run.drive(settings, cluster=cluster)
    assert run.started == [2] and cluster.calls.count(("get", "resourcequotas")) == 2
    assert launch.call_args.args[0].experiment.kubernetes.planned_quota == plan


def test_full_but_smaller_lab_plan_cannot_reduce_the_bundled_scenario_peak(tmp_path):
    experiment = config(tmp_path).experiment
    low = quota.annotation(quota.scenario_peak("wasabi", scenario(1)))
    cluster = replace(experiment.kubernetes, planned_quota=low)
    assert gate._peak(replace(experiment, kubernetes=cluster)) == quota.scenario_peak("wasabi", scenario())


def test_job_refusal_during_apply_rechecks_without_spending_an_attempt(tmp_path, monkeypatch):
    run = Run(submitted=1, waits=[None])
    cluster = Cluster()
    original = run.launch
    submissions = []

    def submit(settings):
        submissions.append(settings)
        if len(submissions) == 1:
            raise kubernetes.SubmissionQuotaError("quota rejected Job")
        original(settings)

    run.launch = submit
    sleep = mock.Mock()
    monkeypatch.setattr(gate.time, "sleep", sleep)
    with mock.patch("coinjoin_pipeline.execution.emulation_drive.wait_until_run_id_unused") as cleared:
        run.drive(config(tmp_path), cluster=cluster)
    cleared.assert_called_once()
    sleep.assert_called_once()
    assert cluster.calls.count(("get", "resourcequotas")) == 2
    assert run.started == [2] and run.prepared == [1] and len(submissions) == 2


@pytest.mark.parametrize("kind", ["jobs.batch", "configmaps"])
def test_partial_apply_is_only_retried_on_explicit_job_refusal(tmp_path, kind):
    manifest = json.dumps(
        {
            "items": [
                {"kind": "Job", "metadata": {"name": "cj-run", "namespace": "ns", "labels": {"coinjoin.run-id": "run"}}}
            ]
        }
    )
    denial = f'{kind} "cj-run" is forbidden: exceeded quota: ns'
    with (
        mock.patch.object(kubernetes.subprocess, "run", return_value=Cluster.reply(None, denial)),
        mock.patch.object(kubernetes, "delete_emulation_run_resources") as rollback,
        pytest.raises(RuntimeError) as error,
    ):
        kubernetes.apply_emulation_resources(manifest, tmp_path / "kubeconfig")
    rollback.assert_called_once()
    assert isinstance(error.value, kubernetes.SubmissionQuotaError) == (kind == "jobs.batch")


def test_no_quota_does_not_create_shared_resources(tmp_path):
    cluster = Cluster()
    cluster.quotas.clear()
    run = Run(submitted=1, waits=[None]).drive(full_run(tmp_path, 1), cluster=cluster)
    assert run.started == [2]
    assert cluster.calls == [("get", "resourcequotas")]


def test_foreign_configmap_is_never_modified(tmp_path):
    cluster = Cluster()
    cluster.gate = {"metadata": {"labels": {"other": "true"}}}
    with pytest.raises(RunSetupError, match="another application"):
        Run(submitted=1).drive(config(tmp_path), cluster=cluster)
    assert all(verb == "get" for verb, _ in cluster.calls)


def test_personal_share_counts_own_peak_once_and_keeps_namespace_constraint():
    pods = [pod("2"), pod("3", owner="bob")]
    jobs = [job("3")]
    shares = {"requests.cpu": 50}
    need = quota.Usage({"requests.cpu": 2000})
    assert quota.decide([limit("10")], pods, jobs, need, "alice", shares=shares).fits
    assert not quota.decide([limit("10")], pods, [job("3.1")], need, "alice", shares=shares).fits
    assert not quota.decide([limit("10", "9")], pods, jobs, need, "alice", shares=shares).fits
    with pytest.raises(RunSetupError, match="Personal limit"):
        quota.decide([limit("3")], [], [], need, "alice", shares=shares)
