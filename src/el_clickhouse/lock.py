from __future__ import annotations

import os
from pathlib import Path
from types import TracebackType


class LockAlreadyHeldError(RuntimeError):
    """Raised when another pipeline instance already holds the lock."""


class ProcessLock:
    """Cross-platform single-instance file lock (fcntl on Linux, msvcrt on Windows)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fp: object | None = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fp = self.path.open("a+", encoding="utf-8")
        try:
            if os.name == "nt":
                import msvcrt

                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            fp.close()
            raise LockAlreadyHeldError(
                f"Another el_clickhouse instance is already running (lock: {self.path})"
            ) from exc

        fp.seek(0)
        fp.truncate()
        fp.write(f"{os.getpid()}\n")
        fp.flush()
        self._fp = fp

    def release(self) -> None:
        if self._fp is None:
            return
        fp = self._fp
        self._fp = None
        try:
            if os.name == "nt":
                import msvcrt

                fp.seek(0)  # type: ignore[attr-defined]
                msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_UN)  # type: ignore[attr-defined]
        except OSError:
            pass
        finally:
            fp.close()  # type: ignore[attr-defined]

    def __enter__(self) -> ProcessLock:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()
