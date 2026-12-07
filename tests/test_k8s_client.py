from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from kubernetes.client.rest import ApiException

from rca.analysis.k8s_client import MAX_LOG_BYTES_PER_REQUEST, K8sClient
from rca.config import Config


def _config(tmp_path) -> Config:
    return Config.from_env(environment={"RCA_STATE_DIR": str(tmp_path)})


def _pod(
    name: str,
    *,
    created_at: datetime,
    container_name: str = "app",
    extra_container_names: tuple[str, ...] = (),
    restart_count: int = 0,
) -> SimpleNamespace:
    container_names = (container_name, *extra_container_names)
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name, creation_timestamp=created_at),
        spec=SimpleNamespace(
            node_name="node-a",
            init_containers=[],
            containers=[SimpleNamespace(name=item) for item in container_names],
        ),
        status=SimpleNamespace(
            phase="Running",
            reason=None,
            message=None,
            start_time=created_at,
            container_statuses=[
                SimpleNamespace(
                    name=item,
                    ready=True,
                    restart_count=restart_count,
                    state=SimpleNamespace(
                        running=SimpleNamespace(started_at=created_at)
                    ),
                    last_state=SimpleNamespace(
                        terminated=SimpleNamespace(
                            reason="Error",
                            message="previous failure",
                            started_at=created_at - timedelta(minutes=2),
                            finished_at=created_at - timedelta(minutes=1),
                            exit_code=1,
                            signal=None,
                        )
                    )
                    if restart_count
                    else SimpleNamespace(),
                )
                for item in container_names
            ],
            init_container_statuses=[],
        ),
    )


def _event(message: str, when: datetime, *, reason: str = "Warning") -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(creation_timestamp=when),
        involved_object=SimpleNamespace(kind="Pod", name="pod-a"),
        event_time=when,
        last_timestamp=when,
        first_timestamp=when,
        reason=reason,
        message=message,
        count=2,
    )


def test_k8s_client_loads_mapped_context(tmp_path) -> None:
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text(
        """
apiVersion: v1
kind: Config
clusters:
- name: cluster-a
  cluster:
    server: https://cluster-a.example.com
contexts:
- name: context-a
  context:
    cluster: cluster-a
    user: user-a
current-context: context-a
users:
- name: user-a
  user:
    token: test-token
""".lstrip(),
        encoding="utf-8",
    )
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "KUBECONFIG_PATH": str(kubeconfig),
            "K8S_CLUSTER_CONTEXT_MAP": '{"cluster-a": "context-a"}',
        }
    )

    with K8sClient(config, "cluster-a") as client:
        assert client.context_name == "context-a"


def test_k8s_client_loads_explicit_context_without_current_context(tmp_path) -> None:
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text(
        """
apiVersion: v1
kind: Config
clusters:
- name: cluster-a
  cluster:
    server: https://cluster-a.example.com
contexts:
- name: context-a
  context:
    cluster: cluster-a
    user: user-a
users:
- name: user-a
  user:
    token: test-token
""".lstrip(),
        encoding="utf-8",
    )
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "KUBECONFIG_PATH": str(kubeconfig),
            "K8S_CONTEXT": "context-a",
        }
    )

    with K8sClient(config) as client:
        assert client.context_name == "context-a"
        assert client.core_api.api_client.configuration.host == (
            "https://cluster-a.example.com"
        )


def test_k8s_client_loads_per_cluster_kubeconfig(tmp_path) -> None:
    kubeconfig = tmp_path / "ocpv06.kubeconfig"
    kubeconfig.write_text(
        """
apiVersion: v1
kind: Config
clusters:
- name: cluster-a
  cluster:
    server: https://cluster-a.example.com
contexts:
- name: ocpv06
  context:
    cluster: cluster-a
    user: user-a
current-context: ocpv06
users:
- name: user-a
  user:
    token: test-token
""".lstrip(),
        encoding="utf-8",
    )
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "K8S_CLUSTER_KUBECONFIG_MAP": f'{{"ocpv06": "{kubeconfig}"}}',
        }
    )

    with K8sClient(config, "ocpv06") as client:
        assert client.core_api.api_client.configuration.host == (
            "https://cluster-a.example.com"
        )


def test_fetch_correlated_evidence_collects_state_events_and_logs(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    finished = started + timedelta(minutes=10)
    pod = _pod("pod-a", created_at=started, restart_count=2)
    current_event = _event("Back-off restarting failed container", started + timedelta(minutes=2))
    old_event = _event("Old warning", started - timedelta(minutes=20))
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[pod])
    core.list_namespaced_event.return_value = SimpleNamespace(
        items=[old_event, current_event]
    )

    def read_logs(**kwargs):
        if kwargs["previous"]:
            return (
                "2026-11-18T10:02:00Z previous fatal failure\n"
                "2026-11-18T10:02:01Z previous detail"
            )
        return (
            "2026-11-18T10:03:00Z starting container\n"
            "2026-11-18T10:03:01Z Error failed to connect"
        )

    core.read_namespaced_pod_log.side_effect = read_logs
    job_context = {
        "job_id": "123",
        "guid": "guid-1",
        "namespace": "sandbox-guid-1",
        "cluster": "cluster-a",
        "time_window": {
            "started": started.isoformat(),
            "finished": finished.isoformat(),
        },
        "pod_references": [{"pod_name": "pod-a"}],
    }

    result = K8sClient(
        _config(tmp_path), "cluster-a", core_api=core
    ).fetch_correlated_evidence(job_context)

    assert result["skipped"] is False
    assert result["datasource"] == "k8s_live"
    assert result["pods_found"] == [
        {"pod_name": "pod-a", "namespace": "sandbox-guid-1", "containers": ["app"]}
    ]
    assert result["object_state"][0]["phase"] == "Running"
    assert result["object_state"][0]["created_at"] == "2026-11-18T10:00:00+00:00"
    assert (
        result["object_state"][0]["containers"][0]["state"]["started_at"]
        == "2026-11-18T10:00:00+00:00"
    )
    assert result["object_state"][0]["containers"][0]["restart_count"] == 2
    assert len(result["ocp_logs"]) == 4
    assert {line["previous"] for line in result["ocp_logs"]} == {False, True}
    assert {line["message"] for line in result["error_logs"]} == {
        "previous fatal failure",
        "Error failed to connect",
    }
    assert [event["message"] for event in result["warning_events"]] == [
        "Back-off restarting failed container"
    ]

    calls = core.read_namespaced_pod_log.call_args_list
    assert {call.kwargs["previous"] for call in calls} == {False, True}
    assert all(call.kwargs["namespace"] == "sandbox-guid-1" for call in calls)
    assert all(
        call.kwargs["limit_bytes"] == MAX_LOG_BYTES_PER_REQUEST for call in calls
    )


def test_saturated_log_response_retries_with_smaller_tail_and_keeps_newest(
    tmp_path,
) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(
        items=[_pod("pod-a", created_at=started)]
    )
    core.list_namespaced_event.return_value = SimpleNamespace(items=[])
    requested_tails: list[int] = []

    def read_logs(**kwargs):
        requested_tails.append(kwargs["tail_lines"])
        if len(requested_tails) == 1:
            return "x" * MAX_LOG_BYTES_PER_REQUEST
        return "2026-11-18T10:03:00Z Error newest failure"

    core.read_namespaced_pod_log.side_effect = read_logs

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert requested_tails == [500, 250]
    assert result["truncated"] is True
    assert [line["message"] for line in result["ocp_logs"]] == [
        "Error newest failure"
    ]


def test_fetch_correlated_evidence_requires_namespace(tmp_path) -> None:
    core = MagicMock()

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {"job_id": "123", "guid": "guid-1", "namespace": ""}
    )

    assert result["skipped"] is True
    assert result["reason"].startswith("namespace_missing:")
    core.list_namespaced_pod.assert_not_called()
    core.list_namespaced_event.assert_not_called()


def test_log_timestamp_parser_accepts_nanoseconds_and_offsets(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(
        items=[_pod("pod-a", created_at=started)]
    )
    core.list_namespaced_event.return_value = SimpleNamespace(items=[])
    core.read_namespaced_pod_log.return_value = (
        "2026-11-18T12:03:00.123456789+02:00 Error failed to connect\n"
        "plain log without timestamp"
    )

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert [line["timestamp"] for line in result["ocp_logs"]] == [
        "2026-11-18T12:03:00.123456789+02:00",
        "",
    ]
    assert [line["message"] for line in result["ocp_logs"]] == [
        "Error failed to connect",
        "plain log without timestamp",
    ]


@pytest.mark.parametrize(
    ("error", "expected", "expected_error_count"),
    [
        (ApiException(status=403, reason="Forbidden"), "permission denied (403)", 1),
        (ApiException(status=404, reason="Not Found"), "failed (404)", 2),
        (TimeoutError("request timed out"), "TimeoutError", 2),
    ],
)
def test_fetch_correlated_evidence_surfaces_api_errors(
    tmp_path, error: Exception, expected: str, expected_error_count: int
) -> None:
    core = MagicMock()
    core.list_namespaced_pod.side_effect = error
    core.list_namespaced_event.side_effect = error

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert result["skipped"] is True
    assert expected in result["reason"]
    assert len(result["errors"]) == expected_error_count


def test_warning_event_forbidden_is_best_effort(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(
        items=[_pod("pod-a", created_at=started)]
    )
    core.list_namespaced_event.side_effect = ApiException(
        status=403, reason="Forbidden"
    )
    core.read_namespaced_pod_log.return_value = (
        "2026-11-18T10:03:00Z Error failed to connect"
    )

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert result["skipped"] is False
    assert result["datasource"] == "k8s_live"
    assert result["errors"] == []
    assert len(result["ocp_logs"]) == 1


def test_fetch_correlated_evidence_reads_multiple_containers(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    pod = _pod("pod-a", created_at=started, extra_container_names=("sidecar",))
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[pod])
    core.list_namespaced_event.return_value = SimpleNamespace(items=[])
    core.read_namespaced_pod_log.side_effect = (
        lambda **kwargs: (
            f"2026-11-18T10:03:00Z Error from {kwargs['container']}"
        )
    )

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert [log["container_name"] for log in result["ocp_logs"]] == [
        "app",
        "sidecar",
    ]
    assert {log["message"] for log in result["error_logs"]} == {
        "Error from app",
        "Error from sidecar",
    }


def test_previous_log_failure_is_partial_evidence(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    pod = _pod("pod-a", created_at=started, restart_count=1)
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[pod])
    core.list_namespaced_event.return_value = SimpleNamespace(items=[])

    def read_logs(**kwargs):
        if kwargs["previous"]:
            raise ApiException(status=400, reason="previous log unavailable")
        return "2026-11-18T10:03:00Z Error current failure"

    core.read_namespaced_pod_log.side_effect = read_logs

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert result["skipped"] is False
    assert len(result["ocp_logs"]) == 1
    assert any("(previous)" in error for error in result["errors"])


def test_warning_events_follow_continuation_tokens(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    core.list_namespaced_event.side_effect = [
        SimpleNamespace(
            items=[_event("first page", started)],
            metadata=SimpleNamespace(_continue="next-page"),
        ),
        SimpleNamespace(
            items=[_event("second page", started + timedelta(seconds=1))],
            metadata=SimpleNamespace(),
        ),
    ]

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert [event["message"] for event in result["warning_events"]] == [
        "first page",
        "second page",
    ]
    assert core.list_namespaced_event.call_args_list[1].kwargs["_continue"] == "next-page"


def test_warning_event_uses_latest_observation_timestamp(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    event = SimpleNamespace(
        metadata=SimpleNamespace(creation_timestamp=started - timedelta(hours=1)),
        involved_object=SimpleNamespace(kind="Pod", name="pod-a"),
        event_time=started - timedelta(hours=1),
        last_timestamp=started + timedelta(minutes=5),
        first_timestamp=started - timedelta(hours=1),
        series=SimpleNamespace(
            last_observed_time=started + timedelta(minutes=6),
            count=7,
        ),
        reason="BackOff",
        message="Recurring restart warning",
        count=0,
    )
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    core.list_namespaced_event.return_value = SimpleNamespace(items=[event])

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {
                "started": started.isoformat(),
                "finished": (started + timedelta(minutes=10)).isoformat(),
            },
        }
    )

    assert len(result["warning_events"]) == 1
    assert result["warning_events"][0]["timestamp"] == (
        started + timedelta(minutes=6)
    ).isoformat()
    assert result["warning_events"][0]["count"] == 7


def test_warning_event_cap_marks_result_truncated(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    events = [
        _event(f"warning-{index}", started + timedelta(seconds=index))
        for index in range(101)
    ]
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    core.list_namespaced_event.return_value = SimpleNamespace(items=events)

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert len(result["warning_events"]) == 100
    assert result["truncated"] is True


def test_fetch_correlated_evidence_bounds_pods_events_and_messages(tmp_path) -> None:
    started = datetime(2026, 11, 18, 10, 0, tzinfo=timezone.utc)
    pods = [
        SimpleNamespace(
            metadata=SimpleNamespace(
                name=f"pod-{index}",
                creation_timestamp=started + timedelta(seconds=index),
            ),
            spec=SimpleNamespace(node_name="node-a", init_containers=[], containers=[]),
            status=SimpleNamespace(
                phase="Running",
                reason=None,
                message=None,
                start_time=started,
                container_statuses=[],
                init_container_statuses=[],
            ),
        )
        for index in range(55)
    ]
    events = [
        _event("x" * 3000, started + timedelta(seconds=index))
        for index in range(101)
    ]
    core = MagicMock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=pods)
    core.list_namespaced_event.return_value = SimpleNamespace(items=events)

    result = K8sClient(_config(tmp_path), core_api=core).fetch_correlated_evidence(
        {
            "job_id": "123",
            "namespace": "sandbox-guid-1",
            "time_window": {},
        }
    )

    assert len(result["pods_found"]) == 50
    assert len(result["warning_events"]) == 100
    assert result["truncated"] is True
    assert len(result["warning_events"][0]["message"]) == 2000
