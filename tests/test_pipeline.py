"""Tests for the deterministic analysis pipeline entry conditions."""

import json
import socket
import urllib.error

import pytest

from rca.analysis.github_fetcher import GitHubAuthenticationError
from rca.analysis.pipeline import AnalysisPipelineError, run_analysis
from rca.config import Config


def _job_log(tmp_path, *, namespace: str = "sandbox-guid-1", cluster: str = "cluster-a"):
    path = tmp_path / "job.json"
    path.write_text(
        json.dumps(
            {
                "metadata": {
                    "job_metadata": {
                        "job_id": "123",
                        "guid": "guid-1",
                        "status": "failed",
                        "started": "2026-11-18T10:00:00Z",
                        "finished": "2026-11-18T10:10:00Z",
                        "sandbox_openshift_cluster": cluster,
                    }
                },
                "events": [{"stdout": f"namespace: {namespace}"}],
            }
        ),
        encoding="utf-8",
    )
    return path


def test_fetch_with_job_log_requires_job_id(tmp_path) -> None:
    job_log = tmp_path / "job.json"
    job_log.write_text("{}", encoding="utf-8")
    config = Config.from_env(environment={"RCA_STATE_DIR": str(tmp_path)})

    with pytest.raises(AnalysisPipelineError, match="--fetch requires --job-id"):
        run_analysis(config=config, job_log=job_log, fetch=True)


def test_github_authentication_failure_skips_step_four(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = tmp_path / "job.json"
    job_log.write_text("{}", encoding="utf-8")
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "GITHUB_TOKEN": "invalid-token",
        }
    )

    class FailingAnalyzer:
        def __init__(self, *_args, **_kwargs):
            pass

        def run(self):
            raise GitHubAuthenticationError("GitHub API authentication failed")

    monkeypatch.setattr("rca.analysis.pipeline.GitHubAnalyzer", FailingAnalyzer)

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.github_fetch_history["skipped"] is True
    assert "authentication failed" in artifacts.github_fetch_history["reason"]


def test_splunk_unavailable_skips_step_two(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = tmp_path / "job.json"
    job_log.write_text("{}", encoding="utf-8")
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.invalid",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )

    def unavailable(*_args, **_kwargs):
        raise urllib.error.URLError(
            socket.gaierror(-2, "Name or service not known")
        )

    monkeypatch.setattr("rca.analysis.pipeline.fetch_correlated_logs", unavailable)

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["skipped"] is True
    assert "Name or service not known" in artifacts.splunk_logs["reason"]


UUID = "123e4567-e89b-12d3-a456-426614174000"


def test_cost_estimate_runs_as_step_4c(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    job_log = tmp_path / "job.json"
    job_log.write_text(
        '{"metadata": {"job_metadata": {"job_id": "1", "job_name": "RHPDS x-' + UUID + '-provision"}}}',
        encoding="utf-8",
    )
    config = Config.from_env(
        environment={"RCA_STATE_DIR": str(tmp_path), "REPORTING_MCP_TOKEN": "t"}
    )
    seen = {}

    def fake_estimate(_mcp, uuid, include_baseline=False):
        seen["uuid"] = uuid
        return {"estimate": {"cost_mid": 1.0}}

    monkeypatch.setattr("rca.analysis.pipeline.cost_estimate.connect", lambda _env: object())
    monkeypatch.setattr("rca.analysis.pipeline.cost_estimate.estimate", fake_estimate)

    artifacts = run_analysis(config=config, job_log=job_log, job_id="1")

    assert seen["uuid"] == UUID
    assert artifacts.cost_estimate == {"estimate": {"cost_mid": 1.0}}
    assert (artifacts.analysis_dir / "step4c_cost_estimate.json").is_file()


def test_cost_estimate_skipped_without_token(tmp_path) -> None:
    job_log = tmp_path / "job.json"
    job_log.write_text(
        '{"metadata": {"job_metadata": {"job_id": "1", "job_name": "x-' + UUID + '"}}}',
        encoding="utf-8",
    )
    config = Config.from_env(environment={"RCA_STATE_DIR": str(tmp_path)})

    artifacts = run_analysis(config=config, job_log=job_log, job_id="1")

    assert artifacts.cost_estimate["skipped"] is True
    assert "REPORTING_MCP_TOKEN" in artifacts.cost_estimate["reason"]


def _step_two_evidence(datasource: str, **overrides) -> dict:
    evidence = {
        "job_id": "123",
        "namespace": "sandbox-guid-1",
        "datasource": datasource,
        "ocp_logs": [{"message": "pod failure", "timestamp": "2026-11-18T10:03:00Z"}],
        "error_logs": [],
        "pods_found": [{"pod_name": "pod-a", "namespace": "sandbox-guid-1"}],
        "warning_events": [],
        "object_state": [],
        "errors": [],
        "skipped": False,
    }
    evidence.update(overrides)
    return evidence


def test_kubernetes_is_primary_when_splunk_is_configured(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.example.com",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )
    calls = []

    class FakeK8sClient:
        def __init__(self, _config, cluster):
            calls.append(cluster)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def fetch_correlated_evidence(self, _job_context):
            return _step_two_evidence("k8s_live")

    def unexpected_splunk(*_args):
        raise AssertionError("Splunk fallback should not run")

    monkeypatch.setattr(Config, "validate_k8s", lambda self, cluster=None: [])
    monkeypatch.setattr(
        "rca.analysis.pipeline.fetch_correlated_logs", unexpected_splunk
    )
    monkeypatch.setattr("rca.analysis.pipeline.K8sClient", FakeK8sClient)

    artifacts = run_analysis(config=config, job_log=job_log)

    assert calls == ["cluster-a"]
    assert artifacts.splunk_logs["datasource"] == "k8s_live"
    assert "fallback_reason" not in artifacts.splunk_logs


def test_missing_kubernetes_configuration_uses_splunk_fallback(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.example.com",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )

    monkeypatch.setattr(
        Config,
        "validate_k8s",
        lambda self, cluster=None: ["KUBECONFIG_PATH is required for Kubernetes evidence"],
    )
    monkeypatch.setattr(
        "rca.analysis.pipeline.fetch_correlated_logs",
        lambda *_args: _step_two_evidence("splunk"),
    )

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["datasource"] == "splunk"
    assert "KUBECONFIG_PATH" in artifacts.splunk_logs["fallback_reason"]


def test_skipped_kubernetes_result_uses_splunk_fallback(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.example.com",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )

    class ForbiddenK8sClient:
        def __init__(self, *_args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def fetch_correlated_evidence(self, _job_context):
            return _step_two_evidence(
                "k8s_live",
                skipped=True,
                reason="Kubernetes evidence unavailable",
                errors=["Kubernetes API permission denied (403): Forbidden"],
            )

    monkeypatch.setattr(Config, "validate_k8s", lambda self, cluster=None: [])
    monkeypatch.setattr("rca.analysis.pipeline.K8sClient", ForbiddenK8sClient)
    monkeypatch.setattr(
        "rca.analysis.pipeline.fetch_correlated_logs",
        lambda *_args: _step_two_evidence("splunk"),
    )

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["datasource"] == "splunk"
    assert "permission denied (403)" in artifacts.splunk_logs["fallback_reason"]


def test_kubernetes_errors_without_evidence_use_splunk_fallback(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.example.com",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )

    class EmptyK8sClient:
        def __init__(self, *_args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def fetch_correlated_evidence(self, _job_context):
            return _step_two_evidence(
                "k8s_live",
                ocp_logs=[],
                error_logs=[],
                pods_found=[],
                warning_events=[],
                object_state=[],
                errors=["Pod query failed: Kubernetes API request failed (500)"],
            )

    monkeypatch.setattr(Config, "validate_k8s", lambda self, cluster=None: [])
    monkeypatch.setattr("rca.analysis.pipeline.K8sClient", EmptyK8sClient)
    monkeypatch.setattr(
        "rca.analysis.pipeline.fetch_correlated_logs",
        lambda *_args: _step_two_evidence("splunk"),
    )

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["datasource"] == "splunk"
    assert "Pod query failed" in artifacts.splunk_logs["fallback_reason"]


def test_missing_namespace_uses_splunk_fallback(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path, namespace="")
    config = Config.from_env(
        environment={
            "RCA_STATE_DIR": str(tmp_path),
            "SPLUNK_HOST": "https://splunk.example.com",
            "SPLUNK_USERNAME": "user",
            "SPLUNK_PASSWORD": "password",
        }
    )

    monkeypatch.setattr(
        "rca.analysis.pipeline.fetch_correlated_logs",
        lambda *_args: _step_two_evidence("splunk"),
    )

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["datasource"] == "splunk"
    assert artifacts.splunk_logs["fallback_reason"].startswith("namespace_missing:")


def test_both_sources_unavailable_preserves_degraded_result(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(environment={"RCA_STATE_DIR": str(tmp_path)})
    monkeypatch.setattr(
        Config,
        "validate_k8s",
        lambda self, cluster=None: ["KUBECONFIG_PATH is required for Kubernetes evidence"],
    )

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["skipped"] is True
    assert artifacts.splunk_logs["datasource"] == "unavailable"
    assert "SPLUNK_HOST is required" in artifacts.splunk_logs["reason"]
    assert "KUBECONFIG_PATH is required" in artifacts.splunk_logs["reason"]


def test_kubernetes_permission_failure_and_splunk_unavailable_preserve_degraded_result(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_log = _job_log(tmp_path)
    config = Config.from_env(environment={"RCA_STATE_DIR": str(tmp_path)})

    class ForbiddenK8sClient:
        def __init__(self, *_args):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def fetch_correlated_evidence(self, _job_context):
            return _step_two_evidence(
                "k8s_live",
                skipped=True,
                reason="Kubernetes evidence unavailable",
                errors=["Kubernetes API permission denied (403): Forbidden"],
            )

    monkeypatch.setattr(Config, "validate_k8s", lambda self, cluster=None: [])
    monkeypatch.setattr("rca.analysis.pipeline.K8sClient", ForbiddenK8sClient)

    artifacts = run_analysis(config=config, job_log=job_log)

    assert artifacts.splunk_logs["skipped"] is True
    assert artifacts.splunk_logs["datasource"] == "unavailable"
    assert "permission denied (403)" in artifacts.splunk_logs["reason"]
    assert "SPLUNK_HOST is required" in artifacts.splunk_logs["reason"]
