"""Environment-driven configuration for collector-worker."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent


def _parse_int(name: str, default: int, *, minimum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ValueError(f"Environment variable {name} must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"Environment variable {name} must be >= {minimum}, got {value}")
    return value


def _parse_float(name: str, default: float, *, minimum: float | None = None) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise ValueError(f"Environment variable {name} must be a number, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"Environment variable {name} must be >= {minimum}, got {value}")
    return value


def _parse_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    api_token: str
    data_dir: Path
    db_path: Path
    host: str
    port: int
    retention_days: int
    default_poll_interval_sec: int
    reddit_user_agent: str
    x_bridge_url: str | None
    http_timeout_sec: float = 15.0
    scheduler_tick_sec: int = 30
    maintenance_interval_sec: int = 3600
    max_response_bytes: int = 5 * 1024 * 1024
    max_concurrent_polls: int = 2
    disable_scheduler: bool = False

    def ensure_directories(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)


def load_settings(*, load_env_file: bool = True) -> Settings:
    """Load settings from environment (and optional .env without overriding host env)."""
    if load_env_file:
        env_path = BASE_DIR / ".env"
        if env_path.is_file():
            load_dotenv(env_path, override=False)

    data_dir = Path(os.getenv("DATA_DIR", "/home/container/data")).expanduser()
    raw_db_path = os.getenv("DB_PATH")
    db_path = Path(raw_db_path).expanduser() if raw_db_path and raw_db_path.strip() else data_dir / "server.db"

    x_bridge_raw = os.getenv("X_BRIDGE_URL", "").strip()
    x_bridge_url = x_bridge_raw if x_bridge_raw else None

    reddit_user_agent = os.getenv(
        "REDDIT_USER_AGENT",
        "linux:feedhub-collector:0.1 (by /u/your_handle)",
    ).strip() or "linux:feedhub-collector:0.1 (by /u/your_handle)"

    return Settings(
        api_token=os.getenv("API_TOKEN", "").strip(),
        data_dir=data_dir,
        db_path=db_path,
        host=os.getenv("HOST", "0.0.0.0").strip() or "0.0.0.0",
        port=_parse_int("PORT", 8080, minimum=1),
        retention_days=_parse_int("RETENTION_DAYS", 60, minimum=1),
        default_poll_interval_sec=_parse_int("DEFAULT_POLL_INTERVAL_SEC", 900, minimum=30),
        reddit_user_agent=reddit_user_agent,
        x_bridge_url=x_bridge_url,
        http_timeout_sec=_parse_float("HTTP_TIMEOUT_SEC", 15.0, minimum=1.0),
        scheduler_tick_sec=_parse_int("SCHEDULER_TICK_SEC", 30, minimum=5),
        maintenance_interval_sec=_parse_int("MAINTENANCE_INTERVAL_SEC", 3600, minimum=60),
        max_response_bytes=_parse_int("MAX_RESPONSE_BYTES", 5 * 1024 * 1024, minimum=65536),
        max_concurrent_polls=_parse_int("MAX_CONCURRENT_POLLS", 2, minimum=1),
        disable_scheduler=_parse_bool("DISABLE_SCHEDULER", False),
    )
