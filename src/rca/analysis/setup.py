"""Preflight check for root-cause-analysis prerequisites."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

# Placeholder pattern -- values that haven't been configured yet
PLACEHOLDER_PATTERN = "<"


def find_repo_root(start: Path | None = None) -> Path | None:
    """Find the closest checkout/project root above ``start``.

    Installed package code cannot infer the original checkout from its own
    location, so setup discovery starts at the caller's working directory.
    ``.git`` may be either a directory or a worktree file.
    """
    start_dir = (start or Path.cwd()).expanduser()
    if start_dir.is_file():
        start_dir = start_dir.parent
    start_dir = start_dir.resolve()

    for candidate in (start_dir, *start_dir.parents):
        if (candidate / ".git").exists() or (candidate / "pyproject.toml").is_file():
            return candidate
    return None


def is_placeholder(value: str | None) -> bool:
    """Check if a value is a placeholder or unset."""
    if not value:
        return True
    return value.strip().startswith(PLACEHOLDER_PATTERN)


def check_python_venv(project_root: Path) -> dict:
    """Check that the active or repository-root Python has project dependencies."""
    venv_dir = project_root / ".venv"
    python = venv_dir / "bin" / "python"
    python = python if python.exists() else Path(sys.executable)

    try:
        result = subprocess.run(
            [str(python), "-c", "import dotenv, kubernetes, psycopg2, requests, yaml"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode != 0:
            return {
                "name": "Python dependencies",
                "status": "missing",
                "message": (
                    "Install the shared dependencies from the repository root: "
                    "python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"
                ),
            }
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return {
            "name": "Python dependencies",
            "status": "error",
            "message": f"Could not check Python dependencies using {python}",
        }

    return {"name": "Python dependencies", "status": "ok", "message": str(python)}


def check_job_logs_dir() -> dict:
    """Check JOB_LOGS_DIR configuration."""
    value = os.environ.get("JOB_LOGS_DIR", "")
    if is_placeholder(value):
        return {
            "name": "JOB_LOGS_DIR",
            "status": "missing",
            "message": "Not configured. Set in .claude/settings.json",
            "env_vars": [
                {"name": "JOB_LOGS_DIR", "prompt": "Local directory path for job log files"}
            ],
            "configurable": True,
        }

    path = Path(value)
    if not path.is_dir():
        return {
            "name": "JOB_LOGS_DIR",
            "status": "error",
            "message": f"Not a valid directory: {value}",
            "env_vars": [
                {
                    "name": "JOB_LOGS_DIR",
                    "prompt": "Local directory path for job log files",
                    "current": value,
                }
            ],
            "configurable": True,
        }

    return {"name": "JOB_LOGS_DIR", "status": "ok", "message": value}


def check_jumpbox() -> dict:
    """Check JUMPBOX_URI configuration (required for uploading analysis and feedback)."""
    value = os.environ.get("JUMPBOX_URI", "")
    if is_placeholder(value):
        return {
            "name": "Jumpbox (upload)",
            "status": "missing",
            "message": "Not configured. Required for uploading analysis results and feedback. Set in .claude/settings.json",
            "env_vars": [
                {
                    "name": "JUMPBOX_URI",
                    "prompt": "SSH jumpbox connection (e.g. user@host -p port)",
                }
            ],
            "configurable": True,
        }

    # Basic format validation: must contain @
    if "@" not in value:
        return {
            "name": "Jumpbox (upload)",
            "status": "error",
            "message": f"Invalid format: '{value}'. Expected user@host or user@host -p port",
            "env_vars": [
                {
                    "name": "JUMPBOX_URI",
                    "prompt": "SSH jumpbox connection (e.g. user@host -p port)",
                    "current": value,
                }
            ],
            "configurable": True,
        }

    return {"name": "Jumpbox (upload)", "status": "ok", "message": value}


def _ssh_host_exists(alias: str) -> bool:
    """Check if an SSH host alias exists in ~/.ssh/config."""
    ssh_config_path = Path.home() / ".ssh" / "config"
    if not ssh_config_path.exists():
        return False
    try:
        with open(ssh_config_path) as f:
            for line in f:
                stripped = line.strip()
                if stripped.lower().startswith("host "):
                    aliases = stripped.split()[1:]
                    if alias in aliases:
                        return True
    except OSError:
        pass
    return False


def check_ssh() -> dict:
    """Check SSH remote configuration."""
    host = os.environ.get("REMOTE_HOST", "")
    remote_dir = os.environ.get("REMOTE_DIR", "")

    env_vars = [
        {"name": "REMOTE_HOST", "prompt": "SSH host alias (from ~/.ssh/config)"},
        {"name": "REMOTE_DIR", "prompt": "Remote directory path containing job logs"},
    ]

    if is_placeholder(host) or is_placeholder(remote_dir):
        missing = []
        if is_placeholder(host):
            missing.append("REMOTE_HOST")
        if is_placeholder(remote_dir):
            missing.append("REMOTE_DIR")
        return {
            "name": "SSH (log fetch)",
            "status": "missing",
            "message": f"Not configured: {', '.join(missing)}. Set in .claude/settings.json",
            "env_vars": [v for v in env_vars if v["name"] in missing],
            "configurable": True,
            "ssh_setup_needed": True,
        }

    # Check if the configured host alias exists in SSH config
    if not _ssh_host_exists(host):
        return {
            "name": "SSH (log fetch)",
            "status": "error",
            "message": f"REMOTE_HOST '{host}' not found in ~/.ssh/config",
            "env_vars": env_vars,
            "configurable": True,
            "ssh_setup_needed": True,
        }

    # Check rsync is available
    if not shutil.which("rsync"):
        return {
            "name": "SSH (log fetch)",
            "status": "error",
            "message": "rsync not found in PATH",
        }

    return {
        "name": "SSH (log fetch)",
        "status": "ok",
        "message": f"host={host}, dir={remote_dir}",
    }


PROBE_TIMEOUT_SECONDS = 10
_REQUESTS_MISSING = "cannot test connection: 'requests' is not installed (see Python dependencies)"


def _probe_splunk(
    host: str, username: str, password: str, token: str, has_basic: bool
) -> str | None:
    """Make one authenticated Splunk call. Returns an error string, or None on success."""
    try:
        import requests
    except ImportError:
        return _REQUESTS_MISSING

    kwargs: dict = {}
    if has_basic:
        kwargs["auth"] = (username, password)
    else:
        kwargs["headers"] = {"Authorization": f"Bearer {token}"}
    # Same parsing as Config.from_env (no strip) so the probe verifies like runtime.
    verify = os.environ.get("SPLUNK_VERIFY_SSL", "false").lower() == "true"
    try:
        resp = requests.get(
            f"{host.rstrip('/')}/services/server/info",
            params={"output_mode": "json"},
            timeout=PROBE_TIMEOUT_SECONDS,
            verify=verify,
            **kwargs,
        )
    except requests.RequestException as exc:
        return f"connection failed ({type(exc).__name__})"
    if resp.status_code in (401, 403):
        return f"credentials rejected (HTTP {resp.status_code})"
    if resp.status_code != 200:
        return f"unexpected HTTP {resp.status_code}"
    return None


def _probe_github(token: str) -> tuple[str | None, str]:
    """Call GET /user with the token. Returns (error, login)."""
    try:
        import requests
    except ImportError:
        return _REQUESTS_MISSING, ""

    try:
        resp = requests.get(
            "https://api.github.com/user",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
            },
            timeout=PROBE_TIMEOUT_SECONDS,
        )
    except requests.RequestException as exc:
        return f"connection failed ({type(exc).__name__})", ""
    if resp.status_code in (401, 403):
        return f"token rejected (HTTP {resp.status_code})", ""
    if resp.status_code != 200:
        return f"unexpected HTTP {resp.status_code}", ""
    try:
        return None, str(resp.json().get("login", "unknown"))
    except ValueError:
        return None, "unknown"


def check_splunk() -> dict:
    """Check Splunk configuration."""
    host = os.environ.get("SPLUNK_HOST", "")
    username = os.environ.get("SPLUNK_USERNAME", "")
    password = os.environ.get("SPLUNK_PASSWORD", "")
    token = os.environ.get("SPLUNK_TOKEN", "")

    env_vars_host = [
        {"name": "SPLUNK_HOST", "prompt": "Splunk API URL (e.g. https://splunk.example.com:8089)"}
    ]
    env_vars_auth = [
        {"name": "SPLUNK_USERNAME", "prompt": "Splunk username"},
        {"name": "SPLUNK_PASSWORD", "prompt": "Splunk password"},
        {"name": "SPLUNK_INDEX", "prompt": "Splunk index name (optional)", "optional": True},
        {
            "name": "SPLUNK_VERIFY_SSL",
            "prompt": "Verify SSL certificates (true/false)",
            "optional": True,
            "default": "false",
        },
    ]

    if is_placeholder(host):
        return {
            "name": "Splunk",
            "status": "missing",
            "message": "SPLUNK_HOST not configured. Set in .claude/settings.json",
            "env_vars": env_vars_host + env_vars_auth,
            "configurable": True,
        }

    has_basic = not is_placeholder(username) and not is_placeholder(password)
    has_token = not is_placeholder(token)

    if not has_basic and not has_token:
        return {
            "name": "Splunk",
            "status": "missing",
            "message": "No auth configured. Set SPLUNK_USERNAME/SPLUNK_PASSWORD or SPLUNK_TOKEN in .claude/settings.json",
            "env_vars": env_vars_auth,
            "configurable": True,
        }

    auth_method = "basic" if has_basic else "token"
    probe_error = _probe_splunk(host, username, password, token, has_basic)
    if probe_error:
        return {
            "name": "Splunk",
            "status": "error",
            "message": f"host={host}, auth={auth_method}: {probe_error}",
        }
    return {
        "name": "Splunk",
        "status": "ok",
        "message": f"host={host}, auth={auth_method} (authenticated)",
    }


def check_github() -> dict:
    """Check GitHub token configuration."""
    token = os.environ.get("GITHUB_TOKEN", "")
    if is_placeholder(token):
        return {
            "name": "GitHub token",
            "status": "missing",
            "message": "GITHUB_TOKEN not configured. Set in .claude/settings.json",
            "env_vars": [
                {
                    "name": "GITHUB_TOKEN",
                    "prompt": "GitHub personal access token (for fetching configs)",
                }
            ],
            "configurable": True,
        }

    probe_error, login = _probe_github(token)
    if probe_error:
        return {"name": "GitHub token", "status": "error", "message": probe_error}
    return {
        "name": "GitHub token",
        "status": "ok",
        "message": f"authenticated as {login}",
    }


def check_reporting_mcp() -> dict:
    """Check the reporting MCP token used by the Step 4c cost estimate."""
    token = os.environ.get("REPORTING_MCP_TOKEN", "")
    if is_placeholder(token):
        return {
            "name": "Reporting MCP token",
            "status": "skipped",  # optional: does not fail setup
            "message": (
                "REPORTING_MCP_TOKEN not configured; the cost estimate (Step 4c) will be "
                "skipped. Set in .claude/settings.json"
            ),
            "env_vars": [
                {
                    "name": "REPORTING_MCP_TOKEN",
                    "prompt": "Access token for the reporting-db-prod MCP server (cost estimate)",
                },
                {
                    "name": "REPORTING_MCP_URL",
                    "prompt": "Reporting MCP endpoint (optional, defaults to production)",
                    "optional": True,
                },
            ],
            "configurable": True,
        }

    return {"name": "Reporting MCP token", "status": "ok", "message": "configured"}


def check_github_mcp(repo_root: Path) -> dict:
    """Check GitHub MCP server configuration."""
    mcp_path = repo_root / ".mcp.json"
    if not mcp_path.exists():
        return {
            "name": "GitHub MCP",
            "status": "missing",
            "message": ".mcp.json not found at repo root",
        }

    try:
        with open(mcp_path) as f:
            mcp_config = json.load(f)
        servers = mcp_config.get("mcpServers", {})
        if "github" not in servers:
            return {
                "name": "GitHub MCP",
                "status": "missing",
                "message": "No 'github' server in .mcp.json",
            }
    except (json.JSONDecodeError, OSError) as e:
        return {
            "name": "GitHub MCP",
            "status": "error",
            "message": f"Could not read .mcp.json: {e}",
        }

    return {"name": "GitHub MCP", "status": "ok", "message": "configured"}


def _get_tracking_uri() -> str | None:
    """Get MLflow tracking URI from env. MLFLOW_TRACKING_URI is required."""
    uri = os.environ.get("MLFLOW_TRACKING_URI", "")
    if uri and not is_placeholder(uri):
        return uri
    return None


def check_mlflow() -> dict:
    """Check MLFlow tracing configuration."""
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI", "")
    username = os.environ.get("MLFLOW_TRACKING_USERNAME", "")
    password = os.environ.get("MLFLOW_TRACKING_PASSWORD", "")
    experiment = os.environ.get("MLFLOW_EXPERIMENT_NAME", "")
    tag_user = os.environ.get("MLFLOW_TAG_USER", "")

    env_vars = []
    issues = []

    if is_placeholder(tracking_uri):
        issues.append("MLFLOW_TRACKING_URI not configured")
        env_vars.append(
            {
                "name": "MLFLOW_TRACKING_URI",
                "prompt": "MLflow tracking URI (e.g. https://mlflow.example.com)",
            }
        )
    if is_placeholder(username):
        issues.append("MLFLOW_TRACKING_USERNAME not configured")
        env_vars.append(
            {
                "name": "MLFLOW_TRACKING_USERNAME",
                "prompt": "MLflow tracking username",
            }
        )
    if is_placeholder(password):
        issues.append("MLFLOW_TRACKING_PASSWORD not configured")
        env_vars.append(
            {
                "name": "MLFLOW_TRACKING_PASSWORD",
                "prompt": "MLflow tracking password",
            }
        )
    if is_placeholder(experiment):
        issues.append("MLFLOW_EXPERIMENT_NAME not configured")
        env_vars.append(
            {
                "name": "MLFLOW_EXPERIMENT_NAME",
                "prompt": "MLFlow experiment name for tracing",
                "optional": True,
            }
        )
    if is_placeholder(tag_user):
        issues.append("MLFLOW_TAG_USER not configured")
        env_vars.append(
            {
                "name": "MLFLOW_TAG_USER",
                "prompt": "Username tag for MLflow traces",
                "optional": True,
            }
        )

    if issues:
        return {
            "name": "MLFlow",
            "status": "missing",
            "message": "; ".join(issues) + ". Set in .claude/settings.json",
            "env_vars": env_vars,
            "configurable": True,
        }

    return {
        "name": "MLFlow",
        "status": "ok",
        "message": f"uri={tracking_uri}, experiment={experiment}",
    }


def _is_server_reachable(tracking_uri: str) -> bool:
    """Check if MLFlow server is reachable by verifying the response is actually MLFlow."""
    try:
        import base64
        import urllib.error
        import urllib.request

        req = urllib.request.Request(
            f"{tracking_uri}/api/2.0/mlflow/experiments/search", method="GET"
        )
        username = os.environ.get("MLFLOW_TRACKING_USERNAME", "")
        password = os.environ.get("MLFLOW_TRACKING_PASSWORD", "")
        if username and password:
            credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
            req.add_header("Authorization", f"Basic {credentials}")

        resp = urllib.request.urlopen(req, timeout=5)
        body = resp.read().decode("utf-8", errors="replace")
        return "mlflow" in body.lower() or "experiments" in body.lower()
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", errors="replace")
            return "error_code" in body or "mlflow" in body.lower()
        except Exception:
            return False
    except Exception:
        return False


def _parse_uri_port(tracking_uri: str) -> str | None:
    """Extract port from a tracking URI like http://127.0.0.1:5000."""
    try:
        from urllib.parse import urlparse

        parsed = urlparse(tracking_uri)
        if parsed.port:
            return str(parsed.port)
        # Return default ports for common schemes
        if parsed.scheme == "https":
            return "443"
        elif parsed.scheme == "http":
            return "80"
        return None
    except Exception:
        return None


def _parse_uri_host(tracking_uri: str) -> str | None:
    """Extract hostname from a tracking URI."""
    try:
        from urllib.parse import urlparse

        parsed = urlparse(tracking_uri)
        return parsed.hostname
    except Exception:
        return None


def _is_local_uri(tracking_uri: str) -> bool:
    """Check if tracking URI points to localhost."""
    host = _parse_uri_host(tracking_uri)
    return host in ("localhost", "127.0.0.1", "::1") if host else False


def _tunnel_already_running(port: str) -> bool:
    """Check if an SSH tunnel is already running for the given port."""
    try:
        result = subprocess.run(
            ["pgrep", "-f", f"ssh.*-L.*{port}"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        return result.returncode == 0
    except Exception:
        return False


def _start_ssh_tunnel(tracking_uri: str, jumpbox_uri: str) -> dict:
    """Attempt to start an SSH tunnel to the MLFlow server.

    For remote MLflow servers, creates tunnel: local_port -> remote_host:remote_port
    For local URIs, uses the configured MLFLOW_PORT if available.
    """
    remote_host = _parse_uri_host(tracking_uri)
    remote_port = _parse_uri_port(tracking_uri)

    if not remote_host or not remote_port:
        return {"started": False, "message": f"Could not parse host/port from {tracking_uri}"}

    # Determine local port: use MLFLOW_PORT if set, otherwise use remote port
    local_port = os.environ.get("MLFLOW_PORT", "")
    if is_placeholder(local_port):
        local_port = remote_port

    if _tunnel_already_running(local_port):
        return {"started": False, "message": f"Tunnel already running on port {local_port}"}

    try:
        # Format: ssh -L local_port:remote_host:remote_port jumpbox
        forward_spec = f"{local_port}:{remote_host}:{remote_port}"
        cmd = [
            "ssh",
            "-f",
            "-N",
            "-o",
            "ExitOnForwardFailure=yes",
            "-L",
            forward_spec,
        ] + jumpbox_uri.split()

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode != 0:
            return {"started": False, "message": f"SSH tunnel failed: {result.stderr.strip()}"}

        return {
            "started": True,
            "message": f"Tunnel started: localhost:{local_port} -> {remote_host}:{remote_port} via {jumpbox_uri}",
        }
    except subprocess.TimeoutExpired:
        return {"started": False, "message": "SSH tunnel timed out"}
    except Exception as e:
        return {"started": False, "message": f"SSH tunnel error: {e}"}


def _kill_stale_tunnel(port: str) -> None:
    """Kill any existing SSH tunnel process for the given port."""
    try:
        subprocess.run(
            ["pkill", "-f", f"ssh.*-L.*{port}"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        import time

        time.sleep(1)
    except Exception:
        pass


def check_mlflow_server() -> dict:
    """Check if MLFlow server is reachable. If not, attempt to start SSH tunnel."""
    tracking_uri = _get_tracking_uri()
    if not tracking_uri:
        return {
            "name": "MLFlow server",
            "status": "error",
            "message": "MLFLOW_TRACKING_URI not configured",
        }

    # Check if server is reachable
    reachable = _is_server_reachable(tracking_uri)

    if not reachable:
        # Not reachable - cannot proceed
        return {
            "name": "MLFlow server",
            "status": "error",
            "message": f"Cannot reach {tracking_uri}",
        }

    return {
        "name": "MLFlow server",
        "status": "ok",
        "message": f"reachable at {tracking_uri}",
    }


def check_mlflow_hooks(repo_root: Path) -> dict:
    """Check if MLflow Stop hook is configured in settings.json."""
    search_roots = [repo_root]
    cwd = Path.cwd()
    if cwd != repo_root:
        search_roots.insert(0, cwd)

    for root in search_roots:
        for settings_name in ["settings.json", "settings.local.json"]:
            settings_path = root / ".claude" / settings_name
            if settings_path.exists():
                try:
                    with open(settings_path) as f:
                        settings = json.load(f)
                    hooks = settings.get("hooks", {})
                    if "Stop" in hooks:
                        return {
                            "name": "MLflow hooks",
                            "status": "ok",
                            "message": f"Stop hook registered in {settings_name}",
                        }
                except (json.JSONDecodeError, OSError):
                    pass

    return {
        "name": "MLflow hooks",
        "status": "missing",
        "message": "Missing Stop hook. See settings.example.json",
    }


def run_checks(base_dir: Path, repo_root: Path | None = None) -> list[dict]:
    """Run all preflight checks and return results."""
    if repo_root is None:
        repo_root = (
            find_repo_root(Path.cwd())
            or find_repo_root(base_dir)
            or Path.cwd()
        )

    return [
        check_python_venv(repo_root),
        check_job_logs_dir(),
        check_jumpbox(),
        check_ssh(),
        check_splunk(),
        check_github(),
        check_reporting_mcp(),
        check_github_mcp(repo_root),
        check_mlflow(),
        check_mlflow_server(),
        check_mlflow_hooks(repo_root),
    ]


def print_checks(results: list[dict]) -> int:
    """Print check results in a human-readable format. Returns count of issues."""
    icons = {"ok": "[ok]", "skipped": "[--]", "missing": "[!!]", "error": "[!!]"}
    issues = 0

    print()
    print("RCA Setup Status")
    print("=" * 60)

    for r in results:
        icon = icons.get(r["status"], "[??]")
        pad = 20 - len(r["name"])
        print(f"  {icon} {r['name']}{' ' * max(pad, 1)} {r['message']}")
        if r["status"] not in ("ok", "skipped"):
            issues += 1

    print()
    if issues == 0:
        print("All checks passed.")
    else:
        print(f"{issues} issue(s) found. Configure values in .claude/settings.json")
        print("See .claude/settings.example.json for a template.")

    print()
    return issues
