import re
import sqlite3
from pathlib import Path

BUSY_TIMEOUT_S = 5.0

_PRAGMAS = (
    "PRAGMA foreign_keys = ON",
    "PRAGMA journal_mode = WAL",
    "PRAGMA synchronous = NORMAL",
    "PRAGMA trusted_schema = OFF",
)


def connect(path: Path | str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=BUSY_TIMEOUT_S)
    for pragma in _PRAGMAS:
        conn.execute(pragma)
    conn.row_factory = sqlite3.Row
    conn.autocommit = False
    return conn


MIGRATIONS_DIR = Path(__file__).parent / "migrations"

_MIGRATION_NAME = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")


def migration_files(directory: Path = MIGRATIONS_DIR) -> list[Path]:
    """The migration files in order. Raises on a bad name, a gap or a repeat."""
    files = sorted(p for p in directory.glob("*.sql"))
    for expected, path in enumerate(files, start=1):
        match = _MIGRATION_NAME.match(path.name)
        if match is None:
            raise RuntimeError(f"{path.name}: migration files are named NNNN_name.sql")
        if int(match.group(1)) != expected:
            raise RuntimeError(f"{path.name}: expected migration number {expected:04d}")
    return files


def migrate(conn: sqlite3.Connection, directory: Path = MIGRATIONS_DIR) -> int:
    files = migration_files(directory)
    current: int = conn.execute("PRAGMA user_version").fetchone()[0]
    if current > len(files):
        raise RuntimeError(
            f"database is at schema version {current}, but this code only knows {len(files)}"
        )

    for version, path in enumerate(files[current:], start=current + 1):
        try:
            conn.executescript(path.read_text())
            conn.execute(f"PRAGMA user_version = {version}")
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    return len(files)
