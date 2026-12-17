"""Gate 6: static checks on the Docker / compose / LiteLLM deployment files.

Pure file parsing: no Docker, no network. Guards the deployment invariants from
the project rules (stateless LiteLLM, zero hidden retries, 3-network topology,
provider keys only in the litellm container, pinned images) against drift.
"""

from __future__ import annotations

import re
import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from meridian.config import load_config
from meridian.errors import ConfigurationError
from meridian.guards.output_guard import OutputLimits

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCKER = REPO_ROOT / "docker"
CONFIG = REPO_ROOT / "config"
SMOKE = REPO_ROOT / "scripts" / "smoke"

DIGEST_PIN = re.compile(r"^[a-z0-9./_-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$")
PROVIDER_KEY = re.compile(r"^L[1-4]_(PRIMARY|BACKUP)_API_KEY$")


class _ComposeLoader(yaml.SafeLoader):
    """SafeLoader that understands the Compose merge tags (``!override``, ``!reset``)."""


def _passthrough(loader: yaml.SafeLoader, node: yaml.Node) -> Any:
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node, deep=True)
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node, deep=True)
    return loader.construct_scalar(node)  # type: ignore[arg-type]


_ComposeLoader.add_constructor("!override", _passthrough)
_ComposeLoader.add_constructor("!reset", _passthrough)


def _load(path: Path) -> dict[str, Any]:
    data = yaml.load(path.read_text(encoding="utf-8"), Loader=_ComposeLoader)  # noqa: S506
    assert isinstance(data, dict)
    return data


def _services(path: Path) -> dict[str, dict[str, Any]]:
    services = _load(path)["services"]
    assert isinstance(services, dict)
    return services


def _env_names(service: dict[str, Any]) -> set[str]:
    env = service.get("environment", {})
    if isinstance(env, list):
        return {str(item).split("=", 1)[0] for item in env}
    return set(env)


# --------------------------------------------------------------------------- compose.yaml
def test_three_network_topology() -> None:
    compose = _load(DOCKER / "compose.yaml")
    networks = compose["networks"]
    assert set(networks) == {"edge_net", "backend_internal", "provider_egress"}
    assert networks["backend_internal"].get("internal") is True
    assert not networks["edge_net"].get("internal")
    assert not networks["provider_egress"].get("internal")

    services = compose["services"]
    assert services["postgres"]["networks"] == ["backend_internal"]
    assert services["migrate"]["networks"] == ["backend_internal"]
    assert set(services["litellm"]["networks"]) == {"backend_internal", "provider_egress"}
    assert set(services["api"]["networks"]) == {"edge_net", "backend_internal"}


def test_only_api_publishes_a_port_on_loopback() -> None:
    services = _services(DOCKER / "compose.yaml")
    for name, service in services.items():
        if name == "api":
            assert service["ports"] == ["127.0.0.1:8000:8000"]
        else:
            assert "ports" not in service, name
            assert "expose" not in service, name


def test_provider_keys_only_in_litellm() -> None:
    for path in (DOCKER / "compose.yaml", DOCKER / "compose.mock.yaml"):
        for name, service in _services(path).items():
            keys = {env for env in _env_names(service) if PROVIDER_KEY.match(env)}
            if name == "litellm":
                assert len(keys) == 8
            else:
                assert not keys, f"{path.name}:{name} gets provider keys {sorted(keys)}"
            # No generic provider env names either (OPENAI_API_KEY etc.).
            if name != "litellm":
                assert not {e for e in _env_names(service) if e.endswith("_API_KEY")}, name


def test_api_environment_is_minimal() -> None:
    api = _services(DOCKER / "compose.yaml")["api"]
    assert _env_names(api) == {
        "MOCK_LLM",
        "GUARDRAILS_ENABLED",
        "DATABASE_URL",
        "LITELLM_BASE_URL",
        "LITELLM_MASTER_KEY",
        "MERIDIAN_CALLER_KEY_HASHES",
        "MERIDIAN_LOG_LEVEL",
    }
    env = api["environment"]
    assert env["MOCK_LLM"] == "false"
    assert env["GUARDRAILS_ENABLED"] == "false"
    # Proxy root without /v1 (the client POSTs /chat/completions).
    assert env["LITELLM_BASE_URL"] == "http://litellm:4000"


def test_images_are_pinned_by_digest() -> None:
    for path in (DOCKER / "compose.yaml", DOCKER / "compose.mock.yaml"):
        for name, service in _services(path).items():
            image = service["image"]
            if "build" in service:
                assert image == "meridian-api:gate6", name  # built locally from pinned base
            else:
                assert DIGEST_PIN.match(image), f"{name} image not digest-pinned: {image}"
    services = _services(DOCKER / "compose.yaml")
    assert services["postgres"]["image"].startswith("postgres:16.")
    assert services["litellm"]["image"].startswith("ghcr.io/berriai/litellm:v")


def test_containers_are_hardened() -> None:
    for path in (DOCKER / "compose.yaml", DOCKER / "compose.mock.yaml"):
        for name, service in _services(path).items():
            assert "no-new-privileges:true" in service["security_opt"], name
            if name in {"api", "migrate"}:
                assert service["cap_drop"] == ["ALL"], name
                assert service["user"] == "10001:10001", name
                assert service["read_only"] is True, name
            assert service.get("privileged") is not True, name


def test_api_waits_for_migrations_and_healthy_dependencies() -> None:
    api = _services(DOCKER / "compose.yaml")["api"]
    assert api["depends_on"] == {
        "postgres": {"condition": "service_healthy"},
        "litellm": {"condition": "service_healthy"},
        "migrate": {"condition": "service_completed_successfully"},
    }
    # Graceful drain must outlast uvicorn's own graceful-shutdown timeout.
    assert api["stop_grace_period"] == "400s"


def test_mock_stack_is_zero_network() -> None:
    compose = _load(DOCKER / "compose.mock.yaml")
    assert set(compose["services"]) == {"api"}
    api = compose["services"]["api"]
    assert api["environment"]["MOCK_LLM"] == "true"
    assert not _env_names(api) & {"DATABASE_URL", "LITELLM_BASE_URL", "LITELLM_MASTER_KEY"}


def test_smoke_overlay_keeps_production_api_free_of_provider_keys() -> None:
    services = _services(DOCKER / "compose.smoke.yaml")
    assert services["smoke-runner"]["profiles"] == ["smoke"]
    for name in ("api", "stub-provider"):
        assert not {e for e in _env_names(services[name]) if e.endswith("_API_KEY")}, name
    assert set(services["stub-provider"]["networks"]) == {"provider_egress"}


# --------------------------------------------------------------------------- LiteLLM
def _without_api_base(config: dict[str, Any]) -> dict[str, Any]:
    for entry in config["model_list"]:
        entry["litellm_params"].pop("api_base", None)
    return config


def test_litellm_config_is_stateless_with_zero_hidden_retries() -> None:
    config = _load(CONFIG / "litellm.config.yaml")
    text = (CONFIG / "litellm.config.yaml").read_text(encoding="utf-8")
    assert config["router_settings"]["num_retries"] == 0
    assert config["litellm_settings"]["cache"] is False
    assert config["general_settings"]["allowed_routes"] == ["/chat/completions"]
    for forbidden in ("database_url", "max_budget", "fallbacks", "redis", "num_retries: 1"):
        assert forbidden not in [line.split("#")[0].strip() for line in text.splitlines()]
    assert "database_url" not in str(config)
    assert "max_budget" not in str(config)
    assert "fallbacks" not in str(config)
    aliases = {entry["model_name"] for entry in config["model_list"]}
    assert aliases == {f"l{n}-{tier}" for n in range(1, 5) for tier in ("primary", "backup")}
    for entry in config["model_list"]:
        params = entry["litellm_params"]
        assert params["model"].startswith("os.environ/"), entry["model_name"]
        assert params["api_key"].startswith("os.environ/"), entry["model_name"]
        assert set(params) == {"model", "api_key"}, entry["model_name"]


def test_smoke_litellm_config_only_adds_api_base() -> None:
    production = _load(CONFIG / "litellm.config.yaml")
    smoke = _load(SMOKE / "litellm.smoke.config.yaml")
    for entry in smoke["model_list"]:
        assert entry["litellm_params"]["api_base"] == "os.environ/SMOKE_API_BASE"
    assert _without_api_base(smoke) == production


def test_smoke_pricing_is_synthetic() -> None:
    text = (SMOKE / "pricing.synthetic.yaml").read_text(encoding="utf-8")
    assert "example.invalid" in text
    assert "SYNTHETIC" in text.upper()


# --------------------------------------------------------------------------- Dockerfile
def test_dockerfile_runs_unprivileged_without_secret_args() -> None:
    text = (DOCKER / "Dockerfile.api").read_text(encoding="utf-8")
    lines = [line.strip() for line in text.splitlines() if not line.strip().startswith("#")]
    assert "USER 10001:10001" in lines
    args = [line for line in lines if line.startswith("ARG ")]
    assert len(args) == 1
    assert args[0].startswith("ARG PYTHON_IMAGE=python:3.13.")
    assert DIGEST_PIN.match(args[0].split("=", 1)[1])
    assert not [line for line in lines if re.search(r"(?i)(api_key|password|token)", line)]
    assert "uv sync --locked --no-dev --no-editable" in text
    assert "MOCK_LLM=true" in text  # safe default: zero-network unless compose says otherwise
    assert "--no-server-header" in text


def test_dockerignore_is_an_allowlist() -> None:
    entries = [
        line.strip()
        for line in (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]
    assert entries[0] == "*"
    included = {entry for entry in entries[1:] if entry.startswith("!")}
    assert included == {"!pyproject.toml", "!uv.lock", "!src/", "!config/"}


# --------------------------------------------------------------------------- policy.yaml
def test_output_limits_come_from_policy(clean_env: pytest.MonkeyPatch) -> None:
    config = load_config()
    limits = OutputLimits.from_policy(config.policy)
    assert limits == OutputLimits(
        max_output_chars=config.policy.output_limits.max_output_chars,
        max_output_bytes=config.policy.output_limits.max_output_bytes,
        max_clarifying_question_chars=config.policy.output_limits.max_clarifying_question_chars,
    )
    raw = _load(CONFIG / "policy.yaml")
    assert raw["output_limits"]["max_output_chars"] == limits.max_output_chars


def _config_copy(tmp_path: Path, old: str, new: str) -> Path:
    target = tmp_path / "config"
    shutil.copytree(CONFIG, target)
    policy = target / "policy.yaml"
    text = policy.read_text(encoding="utf-8")
    assert old in text
    policy.write_text(text.replace(old, new), encoding="utf-8")
    return target


def test_changed_output_limit_reaches_the_guard(
    clean_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clean_env.setenv(
        "MERIDIAN_CONFIG_DIR",
        str(_config_copy(tmp_path, "max_output_chars: 100000", "max_output_chars: 1234")),
    )
    assert OutputLimits.from_policy(load_config().policy).max_output_chars == 1234


def test_output_bytes_below_chars_is_rejected(
    clean_env: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clean_env.setenv(
        "MERIDIAN_CONFIG_DIR",
        str(_config_copy(tmp_path, "max_output_bytes: 400000", "max_output_bytes: 10")),
    )
    with pytest.raises(ConfigurationError):
        load_config()
