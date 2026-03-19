from __future__ import annotations

from pathlib import Path
import asyncio


class ProxyPool:
    def __init__(self, path: Path, *, consume: bool):
        self.path = path
        self.consume = consume
        self._items: list[str] = []
        self._cursor = 0
        self._lock = asyncio.Lock()
        self._bad: set[str] = set()
        self._reserved: set[str] = set()

    async def load(self) -> None:
        if not self.path.exists():
            self._items = []
            return
        content = self.path.read_text(encoding="utf-8")
        lines = []
        for raw in content.splitlines():
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            lines.append(line)
        self._items = lines
        self._cursor = 0

    @property
    def size(self) -> int:
        return len(self._items)

    async def mark_bad(self, proxy: str) -> None:
        async with self._lock:
            self._bad.add(proxy)

    async def release(self, proxy: str, *, bad: bool = False) -> None:
        async with self._lock:
            self._reserved.discard(proxy)
            if bad:
                self._bad.add(proxy)

    async def commit(self, proxy: str) -> None:
        async with self._lock:
            self._reserved.discard(proxy)
            if self.consume and proxy in self._items:
                self._items.remove(proxy)
                self._persist_locked()

    async def acquire(self, *, exclude: set[str] | None = None) -> str | None:
        exclude = exclude or set()
        async with self._lock:
            if not self._items:
                return None

            if self.consume:
                index = self._find_index_for_consume(exclude)
                if index is None:
                    return None
                picked = self._items[index]
                self._reserved.add(picked)
                return picked

            index = self._find_index_round_robin(exclude)
            if index is None:
                return None
            picked = self._items[index]
            self._reserved.add(picked)
            self._cursor = (index + 1) % max(1, len(self._items))
            return picked

    def _find_index_for_consume(self, exclude: set[str]) -> int | None:
        for idx, value in enumerate(self._items):
            if value in exclude or value in self._bad or value in self._reserved:
                continue
            return idx
        return None

    def _find_index_round_robin(self, exclude: set[str]) -> int | None:
        total = len(self._items)
        if total == 0:
            return None

        for shift in range(total):
            idx = (self._cursor + shift) % total
            value = self._items[idx]
            if value in exclude or value in self._bad or value in self._reserved:
                continue
            return idx
        return None

    def _persist_locked(self) -> None:
        lines = "\n".join(self._items)
        if lines:
            lines += "\n"
        self.path.write_text(lines, encoding="utf-8")
