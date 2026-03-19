from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import asyncio
import json

import aiosqlite


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None = None) -> str:
    value = dt or utc_now()
    return value.isoformat()


@dataclass(slots=True)
class AccountRow:
    id: int
    auth_token: str
    last_status: str | None


@dataclass(slots=True)
class ProxyAssignmentRow:
    account_id: int
    proxy_gateway: str
    assigned_at: str
    last_verified_at: str | None
    last_ip: str | None
    last_country: str | None
    last_ip_observed_at: str | None


class Database:
    def __init__(self, path: Path):
        self.path = path
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected")
        return self._conn

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self.path.as_posix())
        self._conn.row_factory = aiosqlite.Row
        await self.conn.execute("PRAGMA journal_mode=WAL;")
        await self.conn.execute("PRAGMA synchronous=NORMAL;")
        await self.conn.execute("PRAGMA foreign_keys=ON;")
        await self._create_schema()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def _create_schema(self) -> None:
        await self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                auth_token TEXT NOT NULL UNIQUE,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                last_checked_at TEXT,
                last_status TEXT,
                last_alive INTEGER,
                last_error_kind TEXT,
                last_error_message TEXT
            );

            CREATE TABLE IF NOT EXISTS runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                source_mode TEXT NOT NULL,
                total_accounts INTEGER NOT NULL,
                good_count INTEGER NOT NULL DEFAULT 0,
                dead_count INTEGER NOT NULL DEFAULT 0,
                unknown_count INTEGER NOT NULL DEFAULT 0,
                details_json TEXT
            );

            CREATE TABLE IF NOT EXISTS current_proxy_assignments (
                account_id INTEGER PRIMARY KEY,
                proxy_gateway TEXT NOT NULL UNIQUE,
                assigned_at TEXT NOT NULL,
                last_verified_at TEXT,
                last_ip TEXT,
                last_country TEXT,
                last_ip_observed_at TEXT,
                FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS proxy_observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id INTEGER NOT NULL,
                run_id INTEGER,
                proxy_gateway TEXT NOT NULL,
                real_ip TEXT,
                country_code TEXT,
                observed_at TEXT NOT NULL,
                FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE,
                FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE SET NULL
            );

            CREATE TABLE IF NOT EXISTS attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER NOT NULL,
                account_id INTEGER NOT NULL,
                attempt_no INTEGER NOT NULL,
                proxy_gateway TEXT,
                proxy_ip TEXT,
                proxy_country TEXT,
                started_at TEXT NOT NULL,
                ended_at TEXT NOT NULL,
                latency_ms INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                account_status TEXT,
                error_kind TEXT,
                error_message TEXT,
                http_status INTEGER,
                FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE,
                FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS check_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id INTEGER NOT NULL,
                account_id INTEGER NOT NULL,
                final_status TEXT NOT NULL,
                alive INTEGER NOT NULL,
                attempts_used INTEGER NOT NULL,
                final_error_kind TEXT,
                final_error_message TEXT,
                checked_at TEXT NOT NULL,
                FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE,
                FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE,
                UNIQUE (run_id, account_id)
            );

            CREATE INDEX IF NOT EXISTS idx_accounts_auth_token ON accounts(auth_token);
            CREATE INDEX IF NOT EXISTS idx_proxy_observations_ip_time ON proxy_observations(real_ip, observed_at);
            CREATE INDEX IF NOT EXISTS idx_attempts_run_account ON attempts(run_id, account_id);
            CREATE INDEX IF NOT EXISTS idx_results_run_status ON check_results(run_id, final_status);
            """
        )
        await self.conn.commit()

    async def upsert_accounts(self, auth_tokens: list[str]) -> dict[str, int]:
        if not auth_tokens:
            return {}
        now = iso()
        unique_tokens = list(dict.fromkeys(auth_tokens))

        async with self._write_lock:
            await self.conn.executemany(
                """
                INSERT OR IGNORE INTO accounts (auth_token, created_at, updated_at)
                VALUES (?, ?, ?)
                """,
                [(token, now, now) for token in unique_tokens],
            )
            await self.conn.executemany(
                """
                UPDATE accounts
                SET updated_at = ?
                WHERE auth_token = ?
                """,
                [(now, token) for token in unique_tokens],
            )
            await self.conn.commit()

        placeholders = ",".join("?" for _ in unique_tokens)
        query = (
            f"SELECT id, auth_token FROM accounts WHERE auth_token IN ({placeholders})"
        )
        cursor = await self.conn.execute(query, unique_tokens)
        rows = await cursor.fetchall()
        await cursor.close()
        return {str(row["auth_token"]): int(row["id"]) for row in rows}

    async def get_accounts_by_tokens(self, auth_tokens: list[str]) -> list[AccountRow]:
        if not auth_tokens:
            return []
        unique_tokens = list(dict.fromkeys(auth_tokens))
        placeholders = ",".join("?" for _ in unique_tokens)
        query = (
            f"SELECT id, auth_token, last_status FROM accounts "
            f"WHERE auth_token IN ({placeholders})"
        )
        cursor = await self.conn.execute(query, unique_tokens)
        rows = await cursor.fetchall()
        await cursor.close()
        by_token = {str(row["auth_token"]): row for row in rows}
        ordered: list[AccountRow] = []
        for token in unique_tokens:
            row = by_token.get(token)
            if row is None:
                continue
            ordered.append(
                AccountRow(
                    id=int(row["id"]),
                    auth_token=str(row["auth_token"]),
                    last_status=row["last_status"],
                )
            )
        return ordered

    async def get_all_accounts(self) -> list[AccountRow]:
        cursor = await self.conn.execute(
            "SELECT id, auth_token, last_status FROM accounts ORDER BY id ASC"
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [
            AccountRow(
                id=int(row["id"]),
                auth_token=str(row["auth_token"]),
                last_status=row["last_status"],
            )
            for row in rows
        ]

    async def create_run(
        self, source_mode: str, total_accounts: int, details: dict
    ) -> int:
        async with self._write_lock:
            cursor = await self.conn.execute(
                """
                INSERT INTO runs (started_at, source_mode, total_accounts, details_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    iso(),
                    source_mode,
                    total_accounts,
                    json.dumps(details, ensure_ascii=True),
                ),
            )
            await self.conn.commit()
            run_id = int(cursor.lastrowid)
            await cursor.close()
        return run_id

    async def finish_run(
        self,
        run_id: int,
        *,
        good_count: int,
        dead_count: int,
        unknown_count: int,
        details: dict,
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                UPDATE runs
                SET finished_at = ?,
                    good_count = ?,
                    dead_count = ?,
                    unknown_count = ?,
                    details_json = ?
                WHERE id = ?
                """,
                (
                    iso(),
                    good_count,
                    dead_count,
                    unknown_count,
                    json.dumps(details, ensure_ascii=True),
                    run_id,
                ),
            )
            await self.conn.commit()

    async def record_attempt(
        self,
        *,
        run_id: int,
        account_id: int,
        attempt_no: int,
        proxy_gateway: str | None,
        proxy_ip: str | None,
        proxy_country: str | None,
        started_at: str,
        ended_at: str,
        latency_ms: int,
        outcome: str,
        account_status: str | None,
        error_kind: str | None,
        error_message: str | None,
        http_status: int | None,
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO attempts (
                    run_id,
                    account_id,
                    attempt_no,
                    proxy_gateway,
                    proxy_ip,
                    proxy_country,
                    started_at,
                    ended_at,
                    latency_ms,
                    outcome,
                    account_status,
                    error_kind,
                    error_message,
                    http_status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    account_id,
                    attempt_no,
                    proxy_gateway,
                    proxy_ip,
                    proxy_country,
                    started_at,
                    ended_at,
                    latency_ms,
                    outcome,
                    account_status,
                    error_kind,
                    error_message,
                    http_status,
                ),
            )
            await self.conn.commit()

    async def record_check_result(
        self,
        *,
        run_id: int,
        account_id: int,
        final_status: str,
        alive: bool,
        attempts_used: int,
        final_error_kind: str | None,
        final_error_message: str | None,
    ) -> None:
        checked_at = iso()
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO check_results (
                    run_id,
                    account_id,
                    final_status,
                    alive,
                    attempts_used,
                    final_error_kind,
                    final_error_message,
                    checked_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    account_id,
                    final_status,
                    int(alive),
                    attempts_used,
                    final_error_kind,
                    final_error_message,
                    checked_at,
                ),
            )
            await self.conn.execute(
                """
                UPDATE accounts
                SET updated_at = ?,
                    last_checked_at = ?,
                    last_status = ?,
                    last_alive = ?,
                    last_error_kind = ?,
                    last_error_message = ?
                WHERE id = ?
                """,
                (
                    checked_at,
                    checked_at,
                    final_status,
                    int(alive),
                    final_error_kind,
                    final_error_message,
                    account_id,
                ),
            )
            await self.conn.commit()

    async def get_proxy_assignment(self, account_id: int) -> ProxyAssignmentRow | None:
        cursor = await self.conn.execute(
            """
            SELECT
                account_id,
                proxy_gateway,
                assigned_at,
                last_verified_at,
                last_ip,
                last_country,
                last_ip_observed_at
            FROM current_proxy_assignments
            WHERE account_id = ?
            """,
            (account_id,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            return None
        return ProxyAssignmentRow(
            account_id=int(row["account_id"]),
            proxy_gateway=str(row["proxy_gateway"]),
            assigned_at=str(row["assigned_at"]),
            last_verified_at=row["last_verified_at"],
            last_ip=row["last_ip"],
            last_country=row["last_country"],
            last_ip_observed_at=row["last_ip_observed_at"],
        )

    async def is_proxy_assigned_to_other(
        self, proxy_gateway: str, *, account_id: int
    ) -> bool:
        cursor = await self.conn.execute(
            """
            SELECT 1
            FROM current_proxy_assignments
            WHERE proxy_gateway = ? AND account_id != ?
            LIMIT 1
            """,
            (proxy_gateway, account_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return row is not None

    async def set_proxy_assignment(
        self,
        *,
        account_id: int,
        proxy_gateway: str,
        real_ip: str | None,
        country: str | None,
        observed_at: str,
    ) -> bool:
        async with self._write_lock:
            try:
                await self.conn.execute(
                    """
                    INSERT INTO current_proxy_assignments (
                        account_id,
                        proxy_gateway,
                        assigned_at,
                        last_verified_at,
                        last_ip,
                        last_country,
                        last_ip_observed_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(account_id)
                    DO UPDATE SET
                        proxy_gateway = excluded.proxy_gateway,
                        last_verified_at = excluded.last_verified_at,
                        last_ip = excluded.last_ip,
                        last_country = excluded.last_country,
                        last_ip_observed_at = excluded.last_ip_observed_at
                    """,
                    (
                        account_id,
                        proxy_gateway,
                        observed_at,
                        observed_at,
                        real_ip,
                        country,
                        observed_at,
                    ),
                )
            except aiosqlite.IntegrityError:
                await self.conn.rollback()
                return False

            await self.conn.commit()
        return True

    async def update_proxy_observation(
        self,
        *,
        account_id: int,
        proxy_gateway: str,
        real_ip: str | None,
        country: str | None,
        observed_at: str,
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                UPDATE current_proxy_assignments
                SET
                    last_verified_at = ?,
                    last_ip = ?,
                    last_country = ?,
                    last_ip_observed_at = ?
                WHERE account_id = ?
                """,
                (observed_at, real_ip, country, observed_at, account_id),
            )
            await self.conn.commit()

    async def add_proxy_observation(
        self,
        *,
        account_id: int,
        run_id: int,
        proxy_gateway: str,
        real_ip: str | None,
        country: str | None,
        observed_at: str,
    ) -> None:
        async with self._write_lock:
            await self.conn.execute(
                """
                INSERT INTO proxy_observations (
                    account_id,
                    run_id,
                    proxy_gateway,
                    real_ip,
                    country_code,
                    observed_at
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (account_id, run_id, proxy_gateway, real_ip, country, observed_at),
            )
            await self.conn.commit()

    async def is_real_ip_recently_used(
        self,
        *,
        real_ip: str,
        cutoff_iso: str,
        exclude_account_id: int,
    ) -> bool:
        cursor = await self.conn.execute(
            """
            SELECT 1
            FROM proxy_observations
            WHERE real_ip = ?
              AND observed_at >= ?
              AND account_id != ?
            LIMIT 1
            """,
            (real_ip, cutoff_iso, exclude_account_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return row is not None
