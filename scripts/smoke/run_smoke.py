"""Gate 6 Docker smoke runner (cross-platform; needs Docker Compose v2.24+).

    python scripts/smoke/run_smoke.py static   # compose config checks only
    python scripts/smoke/run_smoke.py mock     # compose.mock.yaml: api alone, MOCK_LLM=true
    python scripts/smoke/run_smoke.py live     # compose.yaml + compose.smoke.yaml:
                                               # postgres + REAL pinned LiteLLM + stub provider

Every run generates throwaway secrets (Postgres password, LiteLLM master key,
one caller token) into a temp env file outside the repo, and tears the stack
down (``down -v``) afterwards unless ``--keep``. Nothing secret is printed.

``live`` runs, in order:
  1. static checks on ``docker compose config`` (zero host ports on postgres and
     litellm, no *_API_KEY in the api/migrate environment, internal backend net);
  2. ``up --wait`` (healthchecks) of postgres, migrate, stub-provider, litellm, api;
  3. the same checks on the RUNNING containers (``docker inspect``);
  4. scripts/smoke/gateway_checks.py inside the stack (U01, U02, U05, U32,
     zero hidden retries / fallbacks, model-group header, allowed_routes);
  5. scripts/smoke/api_checks.py from the host (401, 413, 422, run, replay,
     409, 402, 429, readiness with database + gateway ok).

Options: ``--no-build`` (use an existing meridian-api:gate6 image),
``--litellm-image REF`` (e.g. a registry mirror; give the SAME digest),
``--keep`` (leave the stack running).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DOCKER = ROOT / "docker"
PROVIDER_KEY_SUFFIX = "_API_KEY"
API_SERVICES = ("api", "migrate")
NO_PORT_SERVICES = ("postgres", "litellm")


def _sh(cmd: list[str], *, check: bool = True, quiet: bool = False) -> str:
    print("$ " + " ".join(cmd), flush=True)
    done = subprocess.run(  # noqa: S603 - fixed docker/python argv, no shell
        cmd, cwd=ROOT, capture_output=True, text=True, check=False
    )
    if done.stdout.strip() and not quiet:
        print(done.stdout.rstrip())
    if done.returncode != 0:
        print(done.stderr.rstrip(), file=sys.stderr)
        if check:
            raise SystemExit(f"command failed ({done.returncode})")
    return done.stdout


def _secrets(tmp: Path) -> tuple[Path, str]:
    token = secrets.token_hex(24)
    values = {
        "POSTGRES_PASSWORD": secrets.token_hex(16),
        "LITELLM_MASTER_KEY": "sk-smoke-" + secrets.token_hex(16),
        "MERIDIAN_CALLER_KEY_HASHES": (
            f"smoke-caller:{hashlib.sha256(token.encode()).hexdigest()}:5.00"
        ),
        "MERIDIAN_LOG_LEVEL": "INFO",
    }
    for tier in ("L1", "L2", "L3", "L4"):
        for kind in ("PRIMARY", "BACKUP"):
            values[f"{tier}_{kind}_MODEL"] = f"openai/stub-{tier.lower()}-{kind.lower()}"
            values[f"{tier}_{kind}_API_KEY"] = f"sk-stub-{tier.lower()}-{kind.lower()}"
    env_file = tmp / "smoke-env"
    env_file.write_text("".join(f"{k}={v}\n" for k, v in values.items()), encoding="utf-8")
    return env_file, token


def _compose(files: list[Path], project: str, env_file: Path) -> list[str]:
    cmd = ["docker", "compose", "-p", project, "--env-file", str(env_file)]
    for f in files:
        cmd += ["-f", str(f)]
    return cmd


def _static_checks(config: dict[str, Any], *, live: bool) -> list[str]:
    failures: list[str] = []
    services: dict[str, Any] = config["services"]
    for name in NO_PORT_SERVICES if live else ():
        if services[name].get("ports"):
            failures.append(f"{name} publishes host ports")
    for name in API_SERVICES:
        if name not in services:
            continue
        env = services[name].get("environment") or {}
        leaked = sorted(k for k in env if k.upper().endswith(PROVIDER_KEY_SUFFIX))
        if leaked:
            failures.append(f"{name} environment has provider keys: {leaked}")
    if live and not config["networks"]["backend_internal"].get("internal"):
        failures.append("backend_internal is not internal")
    for name, svc in services.items():
        image = str(svc.get("image", ""))
        if name in ("postgres", "litellm") and "@sha256:" not in image:
            failures.append(f"{name} image is not digest-pinned")
    return failures


def _running_checks(project: str) -> list[str]:
    failures: list[str] = []
    ids = _sh(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"])
    for cid in ids.split():
        info = json.loads(_sh(["docker", "inspect", cid], quiet=True))[0]
        service = info["Config"]["Labels"].get("com.docker.compose.service", "?")
        published = {
            port: binds
            for port, binds in (info["HostConfig"].get("PortBindings") or {}).items()
            if binds
        }
        if service in NO_PORT_SERVICES and published:
            failures.append(f"running {service} publishes {published}")
        if service in API_SERVICES:
            names = [e.split("=", 1)[0] for e in info["Config"]["Env"]]
            leaked = [n for n in names if n.upper().endswith(PROVIDER_KEY_SUFFIX)]
            if leaked:
                failures.append(f"running {service} env has provider keys: {leaked}")
            if info["Config"]["User"] != "10001:10001":
                failures.append(f"running {service} is not UID 10001")
            if not info["HostConfig"].get("ReadonlyRootfs"):
                failures.append(f"running {service} root filesystem is writable")
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description="Gate 6 Docker smoke runner")
    parser.add_argument("target", choices=("static", "mock", "live"))
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--litellm-image", default=None)
    parser.add_argument("--port", default="8000")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="meridian-smoke-") as tmpdir:
        tmp = Path(tmpdir)
        env_file, token = _secrets(tmp)
        live = args.target in ("static", "live")
        files = (
            [DOCKER / "compose.yaml", DOCKER / "compose.smoke.yaml"]
            if live
            else [DOCKER / "compose.mock.yaml"]
        )
        if args.litellm_image and live:
            override = tmp / "litellm-image.override.yaml"
            override.write_text(
                f"services:\n  litellm:\n    image: {args.litellm_image}\n", encoding="utf-8"
            )
            files.append(override)
        project = "meridian-smoke" if live else "meridian-smoke-mock"
        compose = _compose(files, project, env_file)

        prod = _compose([DOCKER / "compose.yaml"], project, env_file)
        _sh([*prod, "config", "--quiet"])
        config = json.loads(
            _sh([*(prod if live else compose), "config", "--format", "json"], quiet=True)
        )
        failures = _static_checks(config, live=live)
        print(f"static compose checks: {failures or 'OK'}")
        if args.target == "static":
            return 1 if failures else 0

        up = [*compose, "up", "-d", "--wait", "--wait-timeout", "300"]
        if not args.no_build:
            up.append("--build")
        exit_code = 0
        try:
            _sh(up)
            running = _running_checks(project)
            print(f"running-container checks: {running or 'OK'}")
            failures += running
            if live:
                gateway = subprocess.run(  # noqa: S603
                    [*compose, "--profile", "smoke", "run", "--rm", "smoke-runner"],
                    cwd=ROOT,
                    check=False,
                )
                exit_code |= gateway.returncode
            api_env = {**os.environ, "MERIDIAN_SMOKE_TOKEN": token}
            api = subprocess.run(  # noqa: S603
                [
                    sys.executable,
                    str(ROOT / "scripts" / "smoke" / "api_checks.py"),
                    "--mode",
                    "live" if live else "mock",
                    "--base-url",
                    f"http://127.0.0.1:{args.port}",
                ],
                cwd=ROOT,
                env=api_env,
                check=False,
            )
            exit_code |= api.returncode
        finally:
            if not args.keep:
                _sh([*compose, "--profile", "smoke", "down", "-v", "--remove-orphans"], check=False)
        if failures:
            exit_code = 1
        print("SMOKE RESULT: " + ("PASS" if exit_code == 0 else "FAIL"))
        return exit_code


if __name__ == "__main__":
    sys.exit(main())
