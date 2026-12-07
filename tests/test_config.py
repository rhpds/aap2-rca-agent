"""Tests for settings loading and per-job analysis configuration."""

import json
from pathlib import Path

import pytest

from rca.config import Config, load_environment


def _config(tmp_path: Path, **environment: str) -> Config:
    return Config.from_env(
        environment={"RCA_STATE_DIR": str(tmp_path), **environment},
        env_file=tmp_path / "missing.env",
    )


def test_config_from_env_loads_vars(tmp_path: Path) -> None:
    logs_dir = tmp_path / "logs"
    config = _config(
        tmp_path,
        SPLUNK_HOST="https://splunk.test",
        SPLUNK_USERNAME="testuser",
        SPLUNK_PASSWORD="testpass",
        SPLUNK_INDEX="main",
        SPLUNK_VERIFY_SSL="true",
        SPLUNK_OCP_APP_INDEX="ocp_apps",
        SPLUNK_OCP_INFRA_INDEX="ocp_infra",
        JOB_LOGS_DIR=str(logs_dir),
    )

    assert config.splunk.host == "https://splunk.test"
    assert config.splunk.username == "testuser"
    assert config.splunk.password == "testpass"
    assert config.splunk.index == "main"
    assert config.splunk.verify_ssl is True
    assert config.splunk.ocp_app_index == "ocp_apps"
    assert config.splunk.ocp_infra_index == "ocp_infra"
    assert config.job_logs_dir == logs_dir
    assert config.analysis_dir == tmp_path / ".analysis"


def test_config_defaults(tmp_path: Path) -> None:
    config = _config(tmp_path)

    assert config.splunk.host == ""
    assert config.splunk.username == ""
    assert config.splunk.password == ""
    assert config.splunk.index is None
    assert config.splunk.verify_ssl is False
    assert config.splunk.token is None
    assert config.splunk.ocp_app_index is None
    assert config.splunk.ocp_infra_index is None
    assert config.k8s.kubeconfig_path is None
    assert config.k8s.context is None
    assert config.k8s.cluster_contexts == {}
    assert config.k8s.cluster_kubeconfigs == {}
    assert config.job_logs_dir is None
    assert config.max_parallel_jobs == 5


def test_config_parses_max_parallel_jobs(tmp_path: Path) -> None:
    config = _config(tmp_path, RCA_MAX_PARALLEL_JOBS="3")

    assert config.max_parallel_jobs == 3


@pytest.mark.parametrize("value", ["0", "-1", "not-an-integer", "1.5"])
def test_config_rejects_invalid_max_parallel_jobs(tmp_path: Path, value: str) -> None:
    with pytest.raises(ValueError, match="RCA_MAX_PARALLEL_JOBS must be a positive integer"):
        _config(tmp_path, RCA_MAX_PARALLEL_JOBS=value)


def test_source_database_is_opt_in_when_host_is_not_configured(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        SOURCE_DB_NAME="rca",
        SOURCE_DB_USER="agent",
        SOURCE_DB_PASSWORD="secret",
    )

    assert config.source_db_host == ""
    assert config.has_source_db() is False


@pytest.mark.parametrize(
    ("value", "expected"), [("true", True), ("True", True), ("false", False), ("foo", False)]
)
def test_config_verify_ssl_parsing(tmp_path: Path, value: str, expected: bool) -> None:
    assert _config(tmp_path, SPLUNK_VERIFY_SSL=value).splunk.verify_ssl is expected


@pytest.mark.parametrize(
    "filename",
    [
        "job_123.json",
        "job_123.json.gz",
        "job_123.json.gz.transform-processed",
        "job_123.json.transform-processed",
    ],
)
def test_find_job_log_supported_extensions(tmp_path: Path, filename: str) -> None:
    logs_dir = tmp_path / "logs"
    logs_dir.mkdir()
    log_path = logs_dir / filename
    log_path.touch()

    config = _config(tmp_path, JOB_LOGS_DIR=str(logs_dir))
    assert config.find_job_log("123") == log_path


def test_find_job_log_returns_none_when_missing_or_not_a_directory(tmp_path: Path) -> None:
    config = _config(tmp_path, JOB_LOGS_DIR=str(tmp_path / "missing"))
    assert config.find_job_log("123") is None


def test_validate_splunk() -> None:
    assert _config(Path("."), SPLUNK_HOST="host", SPLUNK_USERNAME="user", SPLUNK_PASSWORD="pass").validate_splunk() == []
    assert _config(Path("."), SPLUNK_USERNAME="user", SPLUNK_PASSWORD="pass").validate_splunk() == [
        "SPLUNK_HOST is required"
    ]
    assert _config(Path("."), SPLUNK_HOST="host").validate_splunk() == [
        "SPLUNK_USERNAME/SPLUNK_PASSWORD or SPLUNK_TOKEN is required"
    ]


def test_config_parses_k8s_settings(tmp_path: Path) -> None:
    kubeconfig = tmp_path / "kubeconfig"
    kubeconfig.write_text("apiVersion: v1\nkind: Config\n", encoding="utf-8")
    config = _config(
        tmp_path,
        KUBECONFIG_PATH=str(kubeconfig),
        K8S_CONTEXT="default-context",
        K8S_CLUSTER_CONTEXT_MAP='{"cluster-a": "context-a", "cluster-b": "context-b"}',
    )

    assert config.k8s.kubeconfig_path == kubeconfig
    assert config.k8s.context == "default-context"
    assert config.k8s.cluster_contexts == {
        "cluster-a": "context-a",
        "cluster-b": "context-b",
    }
    assert config.k8s.context_for_cluster("cluster-a") == "context-a"
    assert config.k8s.context_for_cluster("unknown") == "default-context"


@pytest.mark.parametrize(
    "value",
    [
        "not-json",
        "[]",
        '{"cluster-a": ""}',
        '{"cluster-a": 1}',
    ],
)
def test_config_rejects_invalid_k8s_cluster_context_map(
    tmp_path: Path, value: str
) -> None:
    with pytest.raises(ValueError, match="K8S_CLUSTER_CONTEXT_MAP"):
        _config(tmp_path, K8S_CLUSTER_CONTEXT_MAP=value)


def test_config_parses_per_cluster_kubeconfigs(tmp_path: Path) -> None:
    kubeconfig = tmp_path / "ocpv06.kubeconfig"
    kubeconfig.write_text("apiVersion: v1\nkind: Config\n", encoding="utf-8")

    config = _config(
        tmp_path,
        K8S_CLUSTER_KUBECONFIG_MAP=json.dumps({"ocpv06": str(kubeconfig)}),
    )

    assert config.k8s.cluster_kubeconfigs == {"ocpv06": kubeconfig}
    assert config.k8s.kubeconfig_for_cluster("ocpv06") == kubeconfig
    assert config.k8s.kubeconfig_for_cluster("ocpv07") is None


@pytest.mark.parametrize(
    "value",
    [
        "not-json",
        "[]",
        '{"ocpv06": ""}',
        '{"ocpv06": 1}',
    ],
)
def test_config_rejects_invalid_per_cluster_kubeconfig_map(
    tmp_path: Path, value: str
) -> None:
    with pytest.raises(ValueError, match="K8S_CLUSTER_KUBECONFIG_MAP"):
        _config(tmp_path, K8S_CLUSTER_KUBECONFIG_MAP=value)


def test_validate_k8s_uses_mapped_context(tmp_path: Path) -> None:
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
    config = _config(
        tmp_path,
        KUBECONFIG_PATH=str(kubeconfig),
        K8S_CLUSTER_CONTEXT_MAP='{"cluster-a": "context-a"}',
    )

    assert config.validate_k8s("cluster-a") == []
    assert config.validate_k8s("cluster-b") == [
        "Cluster 'cluster-b' is not present in K8S_CLUSTER_CONTEXT_MAP"
    ]
    assert config.validate_k8s() == [
        "Job cluster is required when K8S_CLUSTER_CONTEXT_MAP is configured"
    ]

    missing_context = _config(
        tmp_path,
        KUBECONFIG_PATH=str(kubeconfig),
        K8S_CLUSTER_CONTEXT_MAP='{"cluster-b": "context-missing"}',
    )
    assert missing_context.validate_k8s("cluster-b") == [
        "Kubernetes context 'context-missing' is not present in "
        "KUBECONFIG_PATH for cluster 'cluster-b'"
    ]


def test_validate_k8s_accepts_explicit_context_without_current_context(
    tmp_path: Path,
) -> None:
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

    assert _config(
        tmp_path,
        KUBECONFIG_PATH=str(kubeconfig),
        K8S_CONTEXT="context-a",
    ).validate_k8s() == []
    assert _config(tmp_path, KUBECONFIG_PATH=str(kubeconfig)).validate_k8s() == [
        "KUBECONFIG_PATH has no current-context and no K8S_CONTEXT is configured"
    ]


def test_validate_k8s_reports_missing_configuration(tmp_path: Path) -> None:
    assert _config(tmp_path).validate_k8s() == [
        "KUBECONFIG_PATH is required for Kubernetes evidence"
    ]

    missing = tmp_path / "missing-kubeconfig"
    assert _config(tmp_path, KUBECONFIG_PATH=str(missing)).validate_k8s() == [
        f"KUBECONFIG_PATH does not exist: {missing}"
    ]


def test_validate_k8s_uses_per_cluster_kubeconfig(tmp_path: Path) -> None:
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
    config = _config(
        tmp_path,
        K8S_CLUSTER_KUBECONFIG_MAP=json.dumps({"ocpv06": str(kubeconfig)}),
    )

    assert config.validate_k8s("ocpv06") == []
    assert config.validate_k8s("ocpv07") == [
        "Cluster 'ocpv07' is not present in K8S_CLUSTER_KUBECONFIG_MAP"
    ]
    assert config.validate_k8s() == [
        "Job cluster is required when K8S_CLUSTER_KUBECONFIG_MAP is configured"
    ]

    missing = tmp_path / "missing.kubeconfig"
    missing_config = _config(
        tmp_path,
        K8S_CLUSTER_KUBECONFIG_MAP=json.dumps({"ocpv06": str(missing)}),
    )
    assert missing_config.validate_k8s("ocpv06") == [
        f"Kubernetes kubeconfig for cluster 'ocpv06' does not exist: {missing}"
    ]


def test_validate_k8s_uses_per_cluster_kubeconfig_and_context_maps(
    tmp_path: Path,
) -> None:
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
    config = _config(
        tmp_path,
        K8S_CLUSTER_KUBECONFIG_MAP=json.dumps({"ocpv06": str(kubeconfig)}),
        K8S_CLUSTER_CONTEXT_MAP='{"ocpv06": "context-a"}',
    )

    assert config.k8s.kubeconfig_for_cluster("ocpv06") == kubeconfig
    assert config.k8s.context_for_cluster("ocpv06") == "context-a"
    assert config.validate_k8s("ocpv06") == []

    missing_context = _config(
        tmp_path,
        K8S_CLUSTER_KUBECONFIG_MAP=json.dumps({"ocpv06": str(kubeconfig)}),
        K8S_CLUSTER_CONTEXT_MAP='{"ocpv06": "context-missing"}',
    )
    assert missing_context.validate_k8s("ocpv06") == [
        "Kubernetes context 'context-missing' is not present in "
        "the kubeconfig for cluster 'ocpv06'"
    ]


def test_load_settings_json_as_data_without_shell_evaluation(tmp_path: Path) -> None:
    settings_path = tmp_path / "settings.json"
    settings_path.write_text(
        json.dumps({"env": {"SOURCE_DB_PASSWORD": 'dollar$quote"backtick`', "SPLUNK_VERIFY_SSL": False}}),
        encoding="utf-8",
    )

    environment = load_environment(
        environment={},
        settings_file=settings_path,
        env_file=tmp_path / "missing.env",
    )

    assert environment["SOURCE_DB_PASSWORD"] == 'dollar$quote"backtick`'
    assert environment["SPLUNK_VERIFY_SSL"] == "false"


def test_process_environment_overrides_settings_json(tmp_path: Path) -> None:
    settings_path = tmp_path / "settings.json"
    settings_path.write_text(json.dumps({"env": {"SPLUNK_HOST": "https://settings"}}), encoding="utf-8")

    environment = load_environment(
        environment={"SPLUNK_HOST": "https://process"},
        settings_file=settings_path,
        env_file=tmp_path / "missing.env",
    )

    assert environment["SPLUNK_HOST"] == "https://process"
