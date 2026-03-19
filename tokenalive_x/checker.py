from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import asyncio
import logging
import re
import time

import aiohttp
from curl_cffi import requests as curl_requests
from rich.console import Console
from rich.table import Table
import twitter
from twitter import errors as twitter_errors

from .config import CheckerConfig
from .db import AccountRow, Database, iso
from .proxy_pool import ProxyPool


LOGGER = logging.getLogger("tokenalive_x")

KNOWN_FINAL_STATUSES = {
    "GOOD",
    "BAD_TOKEN",
    "SUSPENDED",
    "LOCKED",
    "CONSENT_LOCKED",
    "NOT_FOUND",
}
ALIVE_STATUSES = {"GOOD"}
TOKEN_PATTERN = re.compile(r"^[a-f0-9]{40}$")


@dataclass(slots=True)
class ProxyContext:
    gateway: str
    real_ip: str | None
    country: str | None


@dataclass(slots=True)
class ProxyProbeResult:
    ok: bool
    real_ip: str | None
    country: str | None
    error: str | None


@dataclass(slots=True)
class ProbeResult:
    status: str | None
    retryable: bool
    outcome: str
    error_kind: str | None
    error_message: str | None
    http_status: int | None


@dataclass(slots=True)
class FinalResult:
    account_id: int
    token_hint: str
    final_status: str
    alive: bool
    attempts_used: int
    error_kind: str | None
    error_message: str | None


class ProxyPrechecker:
    def __init__(self, config: CheckerConfig):
        self.config = config
        self._sem = asyncio.Semaphore(config.proxy.precheck_concurrency)
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        timeout = aiohttp.ClientTimeout(
            total=self.config.proxy.precheck_timeout_seconds
        )
        connector = aiohttp.TCPConnector(
            limit=self.config.proxy.precheck_concurrency * 2
        )
        self._session = aiohttp.ClientSession(timeout=timeout, connector=connector)

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def check(self, proxy: str) -> ProxyProbeResult:
        if self._session is None:
            raise RuntimeError("ProxyPrechecker is not started")

        async with self._sem:
            try:
                async with self._session.get(
                    self.config.proxy.ip_check_url,
                    proxy=proxy,
                    headers={"accept": "application/json"},
                ) as response:
                    if response.status != 200:
                        return ProxyProbeResult(
                            ok=False,
                            real_ip=None,
                            country=None,
                            error=f"proxy check HTTP {response.status}",
                        )
                    payload = await response.json(content_type=None)
            except asyncio.TimeoutError:
                return ProxyProbeResult(False, None, None, "proxy check timeout")
            except Exception as exc:  # noqa: BLE001
                return ProxyProbeResult(False, None, None, f"proxy check error: {exc}")

        if isinstance(payload, dict) and payload.get("success") is False:
            reason = (
                payload.get("message") or payload.get("error") or "proxy check failed"
            )
            return ProxyProbeResult(False, None, None, str(reason))

        real_ip = self._extract_ip(payload)
        country = self._extract_country(payload)

        if self.config.proxy.allowed_countries:
            if not country or country not in self.config.proxy.allowed_countries:
                return ProxyProbeResult(
                    False,
                    real_ip,
                    country,
                    "country is not allowed",
                )

        return ProxyProbeResult(True, real_ip, country, None)

    @staticmethod
    def _extract_ip(payload: object) -> str | None:
        if not isinstance(payload, dict):
            return None
        for key in ("ip", "query", "address"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
        return None

    @staticmethod
    def _extract_country(payload: object) -> str | None:
        if not isinstance(payload, dict):
            return None
        for key in ("country_code", "countryCode"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip().upper()
        return None


class TwitterChecker:
    def __init__(self, config: CheckerConfig):
        self.config = config
        self.db = Database(config.app.db_path)
        self.proxy_pool = ProxyPool(
            config.app.proxy_file, consume=config.app.consume_proxy_file
        )
        self.proxy_prechecker = ProxyPrechecker(config)
        self._sem = asyncio.Semaphore(config.app.concurrency)
        self.console = Console()

    async def run(self) -> int:
        started_at = time.perf_counter()
        await self.db.connect()
        if self.config.proxy.mode == "sticky_pool":
            await self.proxy_pool.load()
            await self.proxy_prechecker.start()

        source_mode = "db"
        run_id: int | None = None

        try:
            source_mode, accounts = await self._resolve_targets()
            run_details = {
                "config_path": self.config.source_path.as_posix(),
                "max_attempts": self.config.app.max_attempts,
                "concurrency": self.config.app.concurrency,
                "proxy_mode": self.config.proxy.mode,
            }
            run_id = await self.db.create_run(source_mode, len(accounts), run_details)

            if not accounts:
                LOGGER.warning("No accounts to check")
                await self.db.finish_run(
                    run_id,
                    good_count=0,
                    dead_count=0,
                    unknown_count=0,
                    details={"status_counts": {}, "error_counts": {}},
                )
                return 0

            LOGGER.info(
                "Start run #%s | source=%s | accounts=%s | concurrency=%s | max_attempts=%s",
                run_id,
                source_mode,
                len(accounts),
                self.config.app.concurrency,
                self.config.app.max_attempts,
            )

            tasks = [
                asyncio.create_task(self._check_account(run_id=run_id, account=account))
                for account in accounts
            ]
            results = await asyncio.gather(*tasks)

            status_counts = Counter(result.final_status for result in results)
            error_counts = Counter(
                result.error_kind for result in results if result.error_kind
            )
            good_count = status_counts.get("GOOD", 0)
            unknown_count = status_counts.get("UNKNOWN", 0)
            dead_count = len(results) - good_count - unknown_count

            await self.db.finish_run(
                run_id,
                good_count=good_count,
                dead_count=dead_count,
                unknown_count=unknown_count,
                details={
                    "status_counts": dict(status_counts),
                    "error_counts": dict(error_counts),
                    "duration_seconds": round(time.perf_counter() - started_at, 3),
                },
            )

            self._print_summary(
                run_id=run_id,
                source_mode=source_mode,
                total=len(results),
                status_counts=status_counts,
                error_counts=error_counts,
                duration_seconds=time.perf_counter() - started_at,
            )
            return 0
        finally:
            if self.config.proxy.mode == "sticky_pool":
                await self.proxy_prechecker.close()
            await self.db.close()

    async def _resolve_targets(self) -> tuple[str, list[AccountRow]]:
        twitters_file = self.config.app.twitters_file
        if twitters_file.exists() and self.config.app.check_only_file_if_exists:
            source_mode = "file"
            content = twitters_file.read_text(encoding="utf-8")
            valid_tokens: list[str] = []
            keep_lines: list[str] = []

            for raw in content.splitlines():
                line = raw.strip()
                if not line:
                    continue
                if line.startswith("#"):
                    keep_lines.append(raw)
                    continue

                candidate = line.split(":", 1)[0].strip().lower()
                if TOKEN_PATTERN.fullmatch(candidate):
                    valid_tokens.append(candidate)
                    if not self.config.app.consume_twitters_file:
                        keep_lines.append(raw)
                else:
                    keep_lines.append(raw)
                    LOGGER.warning("Skip invalid token line: %s", raw)

            valid_tokens = list(dict.fromkeys(valid_tokens))
            await self.db.upsert_accounts(valid_tokens)
            accounts = await self.db.get_accounts_by_tokens(valid_tokens)

            if self.config.app.consume_twitters_file:
                data = "\n".join(keep_lines)
                if data:
                    data += "\n"
                twitters_file.write_text(data, encoding="utf-8")

            return source_mode, accounts

        source_mode = "db"
        accounts = await self.db.get_all_accounts()
        return source_mode, accounts

    async def _check_account(self, *, run_id: int, account: AccountRow) -> FinalResult:
        async with self._sem:
            return await self._check_account_inner(run_id=run_id, account=account)

    async def _check_account_inner(
        self, *, run_id: int, account: AccountRow
    ) -> FinalResult:
        force_new_proxy = False
        final_status = "UNKNOWN"
        final_error_kind: str | None = None
        final_error_message: str | None = None
        attempt_no = 0

        for attempt_no in range(1, self.config.app.max_attempts + 1):
            started_dt = datetime.now(timezone.utc)
            started_at = iso(started_dt)
            t0 = time.perf_counter()

            proxy_ctx = await self._select_proxy_for_account(
                run_id=run_id,
                account_id=account.id,
                force_new_proxy=force_new_proxy,
            )

            if self.config.proxy.mode == "sticky_pool" and proxy_ctx is None:
                ended_dt = datetime.now(timezone.utc)
                latency_ms = int((time.perf_counter() - t0) * 1000)
                final_error_kind = "PROXY_UNAVAILABLE"
                final_error_message = "No working proxy available"
                await self.db.record_attempt(
                    run_id=run_id,
                    account_id=account.id,
                    attempt_no=attempt_no,
                    proxy_gateway=None,
                    proxy_ip=None,
                    proxy_country=None,
                    started_at=started_at,
                    ended_at=iso(ended_dt),
                    latency_ms=latency_ms,
                    outcome="retryable_error",
                    account_status="UNKNOWN",
                    error_kind=final_error_kind,
                    error_message=final_error_message,
                    http_status=None,
                )
                if attempt_no < self.config.app.max_attempts:
                    continue
                break

            probe = await self._probe_account_status(
                auth_token=account.auth_token,
                proxy_gateway=proxy_ctx.gateway if proxy_ctx else None,
            )
            ended_dt = datetime.now(timezone.utc)
            latency_ms = int((time.perf_counter() - t0) * 1000)
            await self.db.record_attempt(
                run_id=run_id,
                account_id=account.id,
                attempt_no=attempt_no,
                proxy_gateway=proxy_ctx.gateway if proxy_ctx else None,
                proxy_ip=proxy_ctx.real_ip if proxy_ctx else None,
                proxy_country=proxy_ctx.country if proxy_ctx else None,
                started_at=started_at,
                ended_at=iso(ended_dt),
                latency_ms=latency_ms,
                outcome=probe.outcome,
                account_status=probe.status,
                error_kind=probe.error_kind,
                error_message=probe.error_message,
                http_status=probe.http_status,
            )

            if probe.status in KNOWN_FINAL_STATUSES:
                final_status = probe.status
                final_error_kind = probe.error_kind
                final_error_message = probe.error_message
                break

            if probe.retryable and attempt_no < self.config.app.max_attempts:
                if probe.error_kind == "RATE_LIMITED" and attempt_no >= 2:
                    final_status = probe.status or "UNKNOWN"
                    final_error_kind = probe.error_kind
                    final_error_message = probe.error_message
                    break

                force_new_proxy = (
                    self.config.proxy.mode == "sticky_pool"
                    and probe.error_kind
                    in {
                        "PROXY_TIMEOUT",
                        "NETWORK_ERROR",
                        "TIMEOUT",
                        "SERVER_ERROR",
                        "HTTP_RETRYABLE",
                        "UNEXPECTED_ERROR",
                        "PROXY_UNAVAILABLE",
                    }
                )
                LOGGER.warning(
                    "[%s] attempt=%s retry | kind=%s | status=%s",
                    _token_hint(account.auth_token),
                    attempt_no,
                    probe.error_kind,
                    probe.http_status,
                )
                continue

            final_status = probe.status or "UNKNOWN"
            final_error_kind = probe.error_kind
            final_error_message = probe.error_message
            break

        alive = final_status in ALIVE_STATUSES
        await self.db.record_check_result(
            run_id=run_id,
            account_id=account.id,
            final_status=final_status,
            alive=alive,
            attempts_used=attempt_no,
            final_error_kind=final_error_kind,
            final_error_message=final_error_message,
        )

        LOGGER.info(
            "[%s] result=%s alive=%s attempts=%s",
            _token_hint(account.auth_token),
            final_status,
            "yes" if alive else "no",
            attempt_no,
        )
        return FinalResult(
            account_id=account.id,
            token_hint=_token_hint(account.auth_token),
            final_status=final_status,
            alive=alive,
            attempts_used=attempt_no,
            error_kind=final_error_kind,
            error_message=final_error_message,
        )

    async def _select_proxy_for_account(
        self,
        *,
        run_id: int,
        account_id: int,
        force_new_proxy: bool,
    ) -> ProxyContext | None:
        if self.config.proxy.mode == "gateway":
            return ProxyContext(
                gateway=self.config.proxy.gateway_proxy or "",
                real_ip=None,
                country=None,
            )

        assignment = await self.db.get_proxy_assignment(account_id)
        if assignment and not force_new_proxy:
            if self._assignment_is_fresh(assignment.last_verified_at):
                return ProxyContext(
                    gateway=assignment.proxy_gateway,
                    real_ip=assignment.last_ip,
                    country=assignment.last_country,
                )

            check = await self._check_proxy_candidate(
                account_id=account_id,
                proxy_gateway=assignment.proxy_gateway,
            )
            if check.ok:
                observed_at = iso()
                await self.db.update_proxy_observation(
                    account_id=account_id,
                    proxy_gateway=assignment.proxy_gateway,
                    real_ip=check.real_ip,
                    country=check.country,
                    observed_at=observed_at,
                )
                await self.db.add_proxy_observation(
                    account_id=account_id,
                    run_id=run_id,
                    proxy_gateway=assignment.proxy_gateway,
                    real_ip=check.real_ip,
                    country=check.country,
                    observed_at=observed_at,
                )
                return ProxyContext(
                    gateway=assignment.proxy_gateway,
                    real_ip=check.real_ip,
                    country=check.country,
                )

            await self.proxy_pool.mark_bad(assignment.proxy_gateway)

        tried: set[str] = set()
        for _ in range(self.config.proxy.max_assign_attempts):
            candidate = await self.proxy_pool.acquire(exclude=tried)
            if not candidate:
                return None
            tried.add(candidate)

            if await self.db.is_proxy_assigned_to_other(
                candidate, account_id=account_id
            ):
                await self.proxy_pool.release(candidate)
                continue

            check = await self._check_proxy_candidate(
                account_id=account_id,
                proxy_gateway=candidate,
            )
            if not check.ok:
                await self.proxy_pool.release(candidate, bad=True)
                LOGGER.warning(
                    "proxy candidate rejected | account_id=%s | reason=%s",
                    account_id,
                    check.error,
                )
                continue

            observed_at = iso()
            assigned = await self.db.set_proxy_assignment(
                account_id=account_id,
                proxy_gateway=candidate,
                real_ip=check.real_ip,
                country=check.country,
                observed_at=observed_at,
            )
            if not assigned:
                await self.proxy_pool.release(candidate)
                continue

            await self.proxy_pool.commit(candidate)
            await self.db.add_proxy_observation(
                account_id=account_id,
                run_id=run_id,
                proxy_gateway=candidate,
                real_ip=check.real_ip,
                country=check.country,
                observed_at=observed_at,
            )
            return ProxyContext(
                gateway=candidate, real_ip=check.real_ip, country=check.country
            )

        return None

    async def _check_proxy_candidate(
        self,
        *,
        account_id: int,
        proxy_gateway: str,
    ) -> ProxyProbeResult:
        check = await self.proxy_prechecker.check(proxy_gateway)
        if not check.ok:
            return check

        if (
            check.real_ip
            and self.config.proxy.require_unique_real_ip
            and self.config.proxy.ip_uniqueness_window_hours > 0
        ):
            cutoff = datetime.now(timezone.utc) - timedelta(
                hours=self.config.proxy.ip_uniqueness_window_hours
            )
            in_use = await self.db.is_real_ip_recently_used(
                real_ip=check.real_ip,
                cutoff_iso=iso(cutoff),
                exclude_account_id=account_id,
            )
            if in_use:
                return ProxyProbeResult(
                    ok=False,
                    real_ip=check.real_ip,
                    country=check.country,
                    error="real ip already used recently",
                )
        return check

    async def _probe_account_status(
        self,
        *,
        auth_token: str,
        proxy_gateway: str | None,
    ) -> ProbeResult:
        account = twitter.Account(auth_token=auth_token)
        client_kwargs = {
            "wait_on_rate_limit": self.config.twitter.wait_on_rate_limit,
            "max_unlock_attempts": 0,
            "auto_relogin": self.config.twitter.auto_relogin,
            "update_account_info_on_startup": self.config.twitter.update_account_info_on_startup,
            "timeout": self.config.twitter.request_timeout_seconds,
        }
        if proxy_gateway:
            client_kwargs["proxy"] = proxy_gateway

        try:
            async with twitter.Client(account, **client_kwargs) as client:
                await client.establish_status()

            status = str(account.status)
            if status not in KNOWN_FINAL_STATUSES:
                status = "UNKNOWN"
            return ProbeResult(
                status=status,
                retryable=False,
                outcome="status",
                error_kind=None,
                error_message=None,
                http_status=None,
            )
        except Exception as exc:  # noqa: BLE001
            status = str(account.status)
            http_status = _extract_http_status(exc)
            error_kind, retryable = _classify_exception(exc)
            error_message = _short_error(str(exc))

            if status in KNOWN_FINAL_STATUSES:
                return ProbeResult(
                    status=status,
                    retryable=False,
                    outcome="status",
                    error_kind=error_kind,
                    error_message=error_message,
                    http_status=http_status,
                )

            return ProbeResult(
                status="UNKNOWN",
                retryable=retryable,
                outcome="retryable_error" if retryable else "non_retryable_error",
                error_kind=error_kind,
                error_message=error_message,
                http_status=http_status,
            )

    def _assignment_is_fresh(self, last_verified_at: str | None) -> bool:
        if not last_verified_at:
            return False
        try:
            dt = datetime.fromisoformat(last_verified_at)
        except ValueError:
            return False
        age = datetime.now(timezone.utc) - dt
        return age.total_seconds() < self.config.proxy.revalidate_after_minutes * 60

    def _print_summary(
        self,
        *,
        run_id: int,
        source_mode: str,
        total: int,
        status_counts: Counter,
        error_counts: Counter,
        duration_seconds: float,
    ) -> None:
        meta = Table(title="Run Summary", show_lines=False)
        meta.add_column("Metric")
        meta.add_column("Value", justify="right")
        meta.add_row("run_id", str(run_id))
        meta.add_row("source", source_mode)
        meta.add_row("total_accounts", str(total))
        meta.add_row("duration_sec", f"{duration_seconds:.2f}")
        meta.add_row("good", str(status_counts.get("GOOD", 0)))
        meta.add_row(
            "dead",
            str(total - status_counts.get("GOOD", 0) - status_counts.get("UNKNOWN", 0)),
        )
        meta.add_row("unknown", str(status_counts.get("UNKNOWN", 0)))
        self.console.print(meta)

        status_table = Table(title="Status Counts", show_lines=False)
        status_table.add_column("status")
        status_table.add_column("count", justify="right")
        for status, count in sorted(
            status_counts.items(), key=lambda item: (-item[1], item[0])
        ):
            status_table.add_row(status, str(count))
        self.console.print(status_table)

        if error_counts:
            error_table = Table(title="Error Kinds", show_lines=False)
            error_table.add_column("error_kind")
            error_table.add_column("count", justify="right")
            for error, count in sorted(
                error_counts.items(), key=lambda item: (-item[1], item[0])
            ):
                error_table.add_row(error, str(count))
            self.console.print(error_table)


def _classify_exception(exc: Exception) -> tuple[str, bool]:
    if isinstance(exc, twitter_errors.BadAccount):
        return "BAD_ACCOUNT", False
    if isinstance(exc, twitter_errors.RateLimited):
        return "RATE_LIMITED", True
    if isinstance(exc, twitter_errors.ServerError):
        return "SERVER_ERROR", True
    if isinstance(exc, twitter_errors.HTTPException):
        status = _extract_http_status(exc)
        if status is not None and (status >= 500 or status in {408, 425, 429}):
            return "HTTP_RETRYABLE", True
        return "HTTP_ERROR", False
    if isinstance(exc, curl_requests.errors.RequestsError):
        code = getattr(exc, "code", None)
        if code == 28:
            return "PROXY_TIMEOUT", True
        return "NETWORK_ERROR", True
    if isinstance(exc, asyncio.TimeoutError):
        return "TIMEOUT", True
    return "UNEXPECTED_ERROR", True


def _extract_http_status(exc: Exception) -> int | None:
    response = getattr(exc, "response", None)
    if response is None:
        return None
    value = getattr(response, "status_code", None)
    if isinstance(value, int):
        return value
    return None


def _short_error(message: str, limit: int = 500) -> str:
    message = " ".join(message.split())
    if len(message) <= limit:
        return message
    return message[: limit - 3] + "..."


def _token_hint(auth_token: str) -> str:
    if len(auth_token) <= 10:
        return auth_token
    return f"{auth_token[:6]}...{auth_token[-4:]}"


async def run_checker(config: CheckerConfig) -> int:
    checker = TwitterChecker(config)
    return await checker.run()
