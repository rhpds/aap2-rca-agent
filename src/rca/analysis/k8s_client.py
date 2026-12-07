"""Kubernetes API source for live pod state, events, and container logs."""

from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from kubernetes import client, config as kube_config
from kubernetes.client.rest import ApiException

from ..config import Config

logger = logging.getLogger(__name__)

ERROR_KEYWORDS = ("error", "failed", "fatal", "exception")
MAX_PODS = 50
MAX_LOG_LINES_PER_CONTAINER = 500
MAX_TOTAL_LOG_LINES = 5000
MAX_LOG_BYTES_PER_REQUEST = 256 * 1024
MAX_LOG_BYTE_RETRIES = 4
MAX_WARNING_EVENTS = 100
MAX_WARNING_EVENTS_TO_SCAN = 1000
MAX_MESSAGE_CHARS = 2000
MAX_ERRORS = 20
EVENT_WINDOW_MARGIN = timedelta(minutes=15)
REQUEST_TIMEOUT = (5, 20)
FETCH_BUDGET_SECONDS = 120


class K8sClientError(RuntimeError):
    """Kubernetes evidence configuration or client setup failed."""


def _format_timestamp(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _now_iso() -> str:
    return _format_timestamp(datetime.now(timezone.utc))


def _timestamp(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return _format_timestamp(value)
    return str(value)


def _latest_timestamp(*values: Any) -> Any:
    latest_value = None
    latest_parsed = None
    for value in values:
        parsed = _parse_timestamp(value)
        if parsed is None:
            continue
        if latest_parsed is None or parsed > latest_parsed:
            latest_value = value
            latest_parsed = parsed
    if latest_value is not None:
        return latest_value
    for value in values:
        if value is not None:
            return value
    return None


def _parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _api_error(exc: Exception) -> str:
    if isinstance(exc, ApiException):
        reason = str(exc.reason or exc).strip()
        if exc.status == 403:
            return f"Kubernetes API permission denied (403): {reason}"
        status = f" ({exc.status})" if exc.status else ""
        return f"Kubernetes API request failed{status}: {reason}"
    return f"{type(exc).__name__}: {exc}"


def _state_details(state: Any) -> dict[str, Any] | None:
    if state is None:
        return None
    for state_type in ("running", "waiting", "terminated"):
        payload = getattr(state, state_type, None)
        if payload is None:
            continue
        return {
            "type": state_type,
            "reason": getattr(payload, "reason", None),
            "message": getattr(payload, "message", None),
            "started_at": _timestamp(getattr(payload, "started_at", None)),
            "finished_at": _timestamp(getattr(payload, "finished_at", None)),
            "exit_code": getattr(payload, "exit_code", None),
            "signal": getattr(payload, "signal", None),
        }
    return {"type": "unknown"}


def _level(message: str) -> str:
    lowered = message.lower()
    if any(keyword in lowered for keyword in ERROR_KEYWORDS):
        return "error"
    if "warn" in lowered:
        return "warning"
    return "info"


class K8sClient:
    """Fetch Kubernetes evidence using an isolated API client per job."""

    def __init__(
        self,
        config: Config,
        cluster: str | None = None,
        *,
        core_api: Any | None = None,
        api_client: Any | None = None,
    ):
        self.config = config
        self.cluster = cluster
        self.context_name = config.k8s.context_for_cluster(cluster)
        self._api_client = api_client

        if core_api is not None:
            self.core_api = core_api
            return

        errors = config.validate_k8s(cluster)
        if errors:
            raise K8sClientError("; ".join(errors))

        kubeconfig_path = config.k8s.kubeconfig_for_cluster(cluster)
        if kubeconfig_path is None:
            raise K8sClientError("KUBECONFIG_PATH is required for Kubernetes evidence")

        client_configuration = client.Configuration()
        try:
            kube_config.load_kube_config(
                config_file=str(kubeconfig_path),
                context=self.context_name,
                client_configuration=client_configuration,
                persist_config=False,
            )
        except Exception as exc:
            raise K8sClientError(f"Could not load Kubernetes configuration: {exc}") from exc

        self._api_client = client.ApiClient(configuration=client_configuration)
        self.core_api = client.CoreV1Api(self._api_client)

    def __enter__(self) -> K8sClient:
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._api_client is not None:
            self._api_client.close()

    def fetch_correlated_evidence(self, job_context: dict[str, Any]) -> dict[str, Any]:
        """Return Step 2-shaped evidence for one job namespace."""
        namespace = str(job_context.get("namespace") or "").strip()
        result: dict[str, Any] = {
            "job_id": job_context.get("job_id"),
            "guid": job_context.get("guid", ""),
            "namespace": namespace,
            "cluster": self.cluster or job_context.get("cluster", ""),
            "k8s_context": self.context_name,
            "datasource": "k8s_live",
            "fetched_at": _now_iso(),
            "ocp_logs": [],
            "error_logs": [],
            "pods_found": [],
            "warning_events": [],
            "object_state": [],
            "errors": [],
            "truncated": False,
        }
        if not namespace:
            result["skipped"] = True
            result["reason"] = (
                "namespace_missing: Step 1 did not extract a namespace for "
                f"GUID {result['guid'] or 'unknown'}"
            )
            return result

        deadline = time.monotonic() + FETCH_BUDGET_SECONDS
        api_succeeded = False
        pods: list[Any] = []
        try:
            response = self.core_api.list_namespaced_pod(
                namespace=namespace,
                _request_timeout=REQUEST_TIMEOUT,
            )
            pods = list(getattr(response, "items", None) or [])
            api_succeeded = True
        except Exception as exc:
            result["errors"].append(f"Pod query failed: {_api_error(exc)}")

        pods = self._prioritize_pods(pods, job_context)
        if len(pods) > MAX_PODS:
            pods = pods[:MAX_PODS]
            result["truncated"] = True

        pod_states: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
        for pod in pods:
            state, containers = self._pod_state(pod, namespace)
            pod_states.append((state, containers))
            result["object_state"].append(state)
            result["pods_found"].append(
                {
                    "pod_name": state["pod_name"],
                    "namespace": namespace,
                    "containers": [container["name"] for container in containers],
                }
            )

        try:
            events, events_truncated = self._warning_events(
                namespace, job_context, deadline
            )
            result["warning_events"] = events
            result["truncated"] = result["truncated"] or events_truncated
            api_succeeded = True
        except ApiException as exc:
            if exc.status == 403:
                logger.info(
                    "Warning event access denied for namespace %s; "
                    "continuing with pod state and logs",
                    namespace,
                )
            else:
                result["errors"].append(
                    f"Warning event query failed: {_api_error(exc)}"
                )
        except Exception as exc:
            result["errors"].append(f"Warning event query failed: {_api_error(exc)}")

        total_log_lines = 0
        for state, containers in pod_states:
            for container in containers:
                if not container["has_status"]:
                    continue
                if time.monotonic() >= deadline:
                    result["truncated"] = True
                    result["errors"].append(
                        "Kubernetes evidence collection time budget exhausted"
                    )
                    break
                if total_log_lines >= MAX_TOTAL_LOG_LINES:
                    result["truncated"] = True
                    break
                current_limit = min(
                    MAX_LOG_LINES_PER_CONTAINER,
                    MAX_TOTAL_LOG_LINES - total_log_lines,
                )
                lines, lines_truncated = self._read_container_logs(
                    namespace=namespace,
                    pod_name=state["pod_name"],
                    container_name=container["name"],
                    previous=False,
                    tail_lines=current_limit,
                    errors=result["errors"],
                )
                result["truncated"] = result["truncated"] or lines_truncated
                result["ocp_logs"].extend(lines)
                result["error_logs"].extend(
                    line for line in lines if line.get("level") == "error"
                )
                total_log_lines += len(lines)

                restart_count = int(container.get("restart_count") or 0)
                if restart_count > 0 and total_log_lines < MAX_TOTAL_LOG_LINES:
                    previous_limit = min(
                        MAX_LOG_LINES_PER_CONTAINER,
                        MAX_TOTAL_LOG_LINES - total_log_lines,
                    )
                    previous_lines, previous_truncated = self._read_container_logs(
                        namespace=namespace,
                        pod_name=state["pod_name"],
                        container_name=container["name"],
                        previous=True,
                        tail_lines=previous_limit,
                        errors=result["errors"],
                    )
                    result["truncated"] = (
                        result["truncated"] or previous_truncated
                    )
                    result["ocp_logs"].extend(previous_lines)
                    result["error_logs"].extend(
                        line for line in previous_lines if line.get("level") == "error"
                    )
                    total_log_lines += len(previous_lines)
            if total_log_lines >= MAX_TOTAL_LOG_LINES:
                result["truncated"] = True
                break
            if time.monotonic() >= deadline:
                result["truncated"] = True
                break

        unique_errors = list(dict.fromkeys(result["errors"]))
        if len(unique_errors) > MAX_ERRORS:
            unique_errors = unique_errors[:MAX_ERRORS] + [
                "additional Kubernetes errors omitted"
            ]
        result["errors"] = unique_errors

        if not api_succeeded:
            result["skipped"] = True
            result["reason"] = (
                "Kubernetes evidence unavailable: "
                + "; ".join(result["errors"] or ["no API requests succeeded"])
            )
        else:
            result["skipped"] = False
            result["reason"] = ""
        return result

    def _prioritize_pods(
        self, pods: list[Any], job_context: dict[str, Any]
    ) -> list[Any]:
        referenced = {
            str(item.get("pod_name") or "")
            for item in job_context.get("pod_references", [])
            if isinstance(item, dict)
        }

        preferred: list[Any] = []
        remaining: list[Any] = []
        for pod in pods:
            name = getattr(getattr(pod, "metadata", None), "name", "")
            (preferred if name in referenced else remaining).append(pod)

        remaining.sort(
            key=lambda pod: _parse_timestamp(
                getattr(getattr(pod, "metadata", None), "creation_timestamp", None)
            )
            or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )
        return preferred + remaining

    def _pod_state(
        self, pod: Any, namespace: str
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        metadata = getattr(pod, "metadata", None)
        spec = getattr(pod, "spec", None)
        status = getattr(pod, "status", None)
        pod_name = getattr(metadata, "name", "")

        regular_statuses = {
            getattr(item, "name", ""): item
            for item in (getattr(status, "container_statuses", None) or [])
        }
        init_statuses = {
            getattr(item, "name", ""): item
            for item in (getattr(status, "init_container_statuses", None) or [])
        }

        containers: list[dict[str, Any]] = []
        specs = (
            ("init_container", getattr(spec, "init_containers", None) or []),
            ("container", getattr(spec, "containers", None) or []),
        )
        for container_type, container_specs in specs:
            for container_spec in container_specs:
                name = getattr(container_spec, "name", "")
                container_status = (
                    init_statuses.get(name)
                    if container_type == "init_container"
                    else regular_statuses.get(name)
                )
                containers.append(
                    {
                        "name": name,
                        "type": container_type,
                        "has_status": container_status is not None,
                        "ready": getattr(container_status, "ready", None),
                        "restart_count": int(
                            getattr(container_status, "restart_count", 0) or 0
                        ),
                        "state": _state_details(
                            getattr(container_status, "state", None)
                        ),
                        "last_state": _state_details(
                            getattr(container_status, "last_state", None)
                        ),
                    }
                )

        return (
            {
                "pod_name": pod_name,
                "namespace": namespace,
                "phase": getattr(status, "phase", None),
                "reason": getattr(status, "reason", None),
                "message": getattr(status, "message", None),
                "node_name": getattr(spec, "node_name", None),
                "created_at": _timestamp(getattr(metadata, "creation_timestamp", None)),
                "start_time": _timestamp(getattr(status, "start_time", None)),
                "containers": containers,
            },
            containers,
        )

    def _warning_events(
        self,
        namespace: str,
        job_context: dict[str, Any],
        deadline: float,
    ) -> tuple[list[dict[str, Any]], bool]:
        events: list[Any] = []
        continuation: str | None = None
        truncated = False
        while len(events) < MAX_WARNING_EVENTS_TO_SCAN:
            if time.monotonic() >= deadline:
                truncated = True
                break
            request: dict[str, Any] = {
                "namespace": namespace,
                "field_selector": "type=Warning",
                "limit": min(
                    MAX_WARNING_EVENTS * 2,
                    MAX_WARNING_EVENTS_TO_SCAN - len(events),
                ),
                "_request_timeout": REQUEST_TIMEOUT,
            }
            if continuation:
                request["_continue"] = continuation
            response = self.core_api.list_namespaced_event(**request)
            page = list(getattr(response, "items", None) or [])
            events.extend(page)
            metadata = getattr(response, "metadata", None)
            continuation = getattr(metadata, "_continue", None)
            if not continuation or not page:
                break

        normalized = [
            self._normalize_event(event, namespace)
            for event in events
        ]
        window_start, window_end = self._event_window(job_context)
        filtered = [
            event
            for event in normalized
            if self._event_in_window(event["timestamp"], window_start, window_end)
        ]
        filtered.sort(
            key=lambda event: _parse_timestamp(event["timestamp"])
            or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )
        selected = filtered[:MAX_WARNING_EVENTS]
        truncated = (
            truncated
            or len(filtered) > MAX_WARNING_EVENTS
            or len(events) >= MAX_WARNING_EVENTS_TO_SCAN
        )
        selected.sort(
            key=lambda event: _parse_timestamp(event["timestamp"])
            or datetime.min.replace(tzinfo=timezone.utc)
        )
        return selected, truncated

    def _event_window(
        self, job_context: dict[str, Any]
    ) -> tuple[datetime | None, datetime | None]:
        time_window = job_context.get("time_window") or {}
        start = _parse_timestamp(time_window.get("started"))
        end = _parse_timestamp(time_window.get("finished"))
        if start is not None:
            start -= EVENT_WINDOW_MARGIN
        if end is not None:
            end += EVENT_WINDOW_MARGIN
        return start, end

    def _event_in_window(
        self,
        timestamp: str,
        window_start: datetime | None,
        window_end: datetime | None,
    ) -> bool:
        parsed = _parse_timestamp(timestamp)
        if parsed is None:
            return True
        if window_start is not None and parsed < window_start:
            return False
        if window_end is not None and parsed > window_end:
            return False
        return True

    def _normalize_event(self, event: Any, namespace: str) -> dict[str, Any]:
        metadata = getattr(event, "metadata", None)
        involved = getattr(event, "involved_object", None)
        series = getattr(event, "series", None)
        timestamp = _latest_timestamp(
            getattr(event, "last_timestamp", None),
            getattr(series, "last_observed_time", None),
            getattr(event, "event_time", None),
        )
        if timestamp is None:
            timestamp = getattr(event, "first_timestamp", None) or getattr(
                metadata, "creation_timestamp", None
            )
        message = str(getattr(event, "message", "") or "")[:MAX_MESSAGE_CHARS]
        count = getattr(event, "count", None) or getattr(series, "count", 0) or 0
        return {
            "timestamp": _timestamp(timestamp),
            "namespace": namespace,
            "source": "k8s_live",
            "event_type": "warning",
            "reason": getattr(event, "reason", None),
            "message": message,
            "object_kind": getattr(involved, "kind", None),
            "object_name": getattr(involved, "name", None),
            "count": int(count),
        }

    def _read_container_logs(
        self,
        *,
        namespace: str,
        pod_name: str,
        container_name: str,
        previous: bool,
        tail_lines: int,
        errors: list[str],
    ) -> tuple[list[dict[str, Any]], bool]:
        requested_tail = max(1, tail_lines)
        truncated = False
        raw_logs: str | bytes | None = None
        for attempt in range(MAX_LOG_BYTE_RETRIES + 1):
            try:
                raw_logs = self.core_api.read_namespaced_pod_log(
                    name=pod_name,
                    namespace=namespace,
                    container=container_name,
                    timestamps=True,
                    tail_lines=requested_tail,
                    limit_bytes=MAX_LOG_BYTES_PER_REQUEST,
                    previous=previous,
                    _request_timeout=REQUEST_TIMEOUT,
                )
            except Exception as exc:
                errors.append(
                    "Log query failed for "
                    f"{namespace}/{pod_name}/{container_name}"
                    f"{' (previous)' if previous else ''}: {_api_error(exc)}"
                )
                return [], False

            raw_bytes = (
                raw_logs
                if isinstance(raw_logs, bytes)
                else str(raw_logs).encode("utf-8", errors="replace")
            )
            if len(raw_bytes) < MAX_LOG_BYTES_PER_REQUEST:
                break

            truncated = True
            if requested_tail == 1 or attempt >= MAX_LOG_BYTE_RETRIES:
                logger.warning(
                    "Log response for %s/%s/%s%s reached the %d-byte limit",
                    namespace,
                    pod_name,
                    container_name,
                    " (previous)" if previous else "",
                    MAX_LOG_BYTES_PER_REQUEST,
                )
                break
            requested_tail = max(1, requested_tail // 2)

        if isinstance(raw_logs, bytes):
            raw_logs = raw_logs.decode("utf-8", errors="replace")
        lines = []
        for raw_line in str(raw_logs).splitlines():
            parts = raw_line.split(maxsplit=1)
            timestamp = ""
            message = raw_line
            if len(parts) == 2 and _parse_timestamp(parts[0]) is not None:
                timestamp, message = parts
            message = message[:MAX_MESSAGE_CHARS]
            lines.append(
                {
                    "timestamp": timestamp,
                    "namespace": namespace,
                    "pod_name": pod_name,
                    "container_name": container_name,
                    "message": message,
                    "level": _level(message),
                    "source": "k8s_live",
                    "previous": previous,
                }
            )
        return lines, truncated
