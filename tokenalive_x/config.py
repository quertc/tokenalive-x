from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import tomllib


def _as_path(base_dir: Path, raw: str) -> Path:
    path = Path(raw)
    if path.is_absolute():
        return path
    return (base_dir / path).resolve()


def _section(data: dict, name: str) -> dict:
    value = data.get(name)
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"Section [{name}] must be a table")
    return value


@dataclass(slots=True)
class AppConfig:
    db_path: Path
    twitters_file: Path
    proxy_file: Path
    concurrency: int = 200
    max_attempts: int = 3
    log_level: str = "INFO"
    consume_twitters_file: bool = True
    consume_proxy_file: bool = True
    check_only_file_if_exists: bool = True


@dataclass(slots=True)
class TwitterConfig:
    wait_on_rate_limit: bool = False
    update_account_info_on_startup: bool = False
    auto_relogin: bool = False
    request_timeout_seconds: float = 12.0


@dataclass(slots=True)
class ProxyConfig:
    mode: str = "sticky_pool"
    gateway_proxy: str | None = None
    ip_check_url: str = "https://ipwho.is/"
    precheck_timeout_seconds: float = 8.0
    precheck_concurrency: int = 300
    revalidate_after_minutes: int = 60
    max_assign_attempts: int = 3
    require_unique_real_ip: bool = True
    ip_uniqueness_window_hours: int = 24
    allowed_countries: list[str] = field(default_factory=list)


@dataclass(slots=True)
class CheckerConfig:
    app: AppConfig
    twitter: TwitterConfig
    proxy: ProxyConfig
    source_path: Path


def load_config(path: str | Path) -> CheckerConfig:
    config_path = Path(path).resolve()
    data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    base_dir = config_path.parent

    app_raw = _section(data, "app")
    twitter_raw = _section(data, "twitter")
    proxy_raw = _section(data, "proxy")

    app = AppConfig(
        db_path=_as_path(base_dir, str(app_raw.get("db_path", "tokenalive-x.db"))),
        twitters_file=_as_path(
            base_dir, str(app_raw.get("twitters_file", "twitters.txt"))
        ),
        proxy_file=_as_path(base_dir, str(app_raw.get("proxy_file", "proxy.txt"))),
        concurrency=int(app_raw.get("concurrency", 200)),
        max_attempts=int(app_raw.get("max_attempts", 3)),
        log_level=str(app_raw.get("log_level", "INFO")).upper(),
        consume_twitters_file=bool(app_raw.get("consume_twitters_file", True)),
        consume_proxy_file=bool(app_raw.get("consume_proxy_file", True)),
        check_only_file_if_exists=bool(app_raw.get("check_only_file_if_exists", True)),
    )

    twitter = TwitterConfig(
        wait_on_rate_limit=bool(twitter_raw.get("wait_on_rate_limit", False)),
        update_account_info_on_startup=bool(
            twitter_raw.get("update_account_info_on_startup", False)
        ),
        auto_relogin=bool(twitter_raw.get("auto_relogin", False)),
        request_timeout_seconds=float(twitter_raw.get("request_timeout_seconds", 12.0)),
    )

    allowed_countries = [
        str(item).upper() for item in proxy_raw.get("allowed_countries", [])
    ]
    proxy = ProxyConfig(
        mode=str(proxy_raw.get("mode", "sticky_pool")).strip(),
        gateway_proxy=(
            str(proxy_raw["gateway_proxy"]).strip()
            if proxy_raw.get("gateway_proxy")
            else None
        ),
        ip_check_url=str(proxy_raw.get("ip_check_url", "https://ipwho.is/")).strip(),
        precheck_timeout_seconds=float(proxy_raw.get("precheck_timeout_seconds", 8.0)),
        precheck_concurrency=int(proxy_raw.get("precheck_concurrency", 300)),
        revalidate_after_minutes=int(proxy_raw.get("revalidate_after_minutes", 60)),
        max_assign_attempts=int(proxy_raw.get("max_assign_attempts", 3)),
        require_unique_real_ip=bool(proxy_raw.get("require_unique_real_ip", True)),
        ip_uniqueness_window_hours=int(proxy_raw.get("ip_uniqueness_window_hours", 24)),
        allowed_countries=allowed_countries,
    )

    if app.concurrency <= 0:
        raise ValueError("app.concurrency must be > 0")
    if app.max_attempts <= 0:
        raise ValueError("app.max_attempts must be > 0")
    if proxy.precheck_concurrency <= 0:
        raise ValueError("proxy.precheck_concurrency must be > 0")
    if proxy.max_assign_attempts <= 0:
        raise ValueError("proxy.max_assign_attempts must be > 0")
    if proxy.mode not in {"sticky_pool", "gateway"}:
        raise ValueError("proxy.mode must be 'sticky_pool' or 'gateway'")
    if proxy.mode == "gateway" and not proxy.gateway_proxy:
        raise ValueError("proxy.gateway_proxy is required when proxy.mode='gateway'")

    return CheckerConfig(app=app, twitter=twitter, proxy=proxy, source_path=config_path)
