"""Copy stopped controller or Worker data to a new directory."""

import argparse
import shutil
import sqlite3
import stat
from contextlib import closing
from functools import partial
from pathlib import Path


def _regular_path(path: Path, expected_type: int | None = None) -> None:
    info = path.lstat()
    kind = stat.S_IFMT(info.st_mode)
    if (kind not in (stat.S_IFDIR, stat.S_IFREG)
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise ValueError(f"links and special files are unsupported: {path}")
    if expected_type is not None and kind != expected_type:
        raise ValueError(f"unexpected file type: {path}")


def _check_entries(directory: str, names: list[str], *, excluded: set[Path]) -> list[str]:
    ignored = []
    for name in names:
        path = Path(directory) / name
        if path in excluded:
            ignored.append(name)
        else:
            _regular_path(path)
    return ignored


def _copy_database(source: Path, target: Path, required_tables: set[str]) -> None:
    _regular_path(source, stat.S_IFREG)
    with (
        closing(sqlite3.connect(f"{source.resolve().as_uri()}?mode=ro", uri=True)) as original,
        closing(sqlite3.connect(target)) as copied,
    ):
        original.backup(copied)
        if copied.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError(f"SQLite integrity check failed: {source}")
        tables = {name for (name,) in copied.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if missing := required_tables - tables:
            raise ValueError(f"missing database tables: {', '.join(sorted(missing))}")


def _snapshot(args: argparse.Namespace) -> Path:
    if args.kind == "controller":
        _regular_path(args.data_dir, stat.S_IFDIR)
        roots = [args.data_dir]
        directories = {name: args.data_dir / name for name in ("artifacts", "workspace")}
        database = args.data_dir / "cluster.db"
        database_name = "cluster.db"
        required_tables = {"runs", "tasks", "events"}
    else:
        roots = [args.workspace]
        directories = {"workspace": args.workspace}
        database = args.receipt_db
        database_name = "worker-receipts.db"
        required_tables = {"receipts"}

    database_path = database.parent.resolve() / database.name
    excluded = {database_path.with_name(database_path.name + suffix) for suffix in ("", "-wal", "-shm", "-journal")}

    for source in directories.values():
        _regular_path(source, stat.S_IFDIR)
    destination = args.destination.parent.resolve(strict=True) / args.destination.name
    if any(destination.resolve().is_relative_to(root.resolve()) for root in roots):
        raise ValueError("destination is inside a source directory")
    destination.mkdir(mode=0o700)
    try:
        _copy_database(database, destination / database_name, required_tables)
        for name, source in directories.items():
            shutil.copytree(
                source.resolve(), destination / name, symlinks=True,
                ignore=partial(_check_entries, excluded=excluded),
            )
    except (Exception, KeyboardInterrupt):
        if destination.resolve() == destination:
            shutil.rmtree(destination)
        raise
    return destination


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="kind", required=True)
    controller = modes.add_parser("controller", help="copy cluster.db, artifacts and the default workspace")
    controller.add_argument("data_dir", type=Path)
    controller.add_argument("destination", type=Path)
    worker = modes.add_parser("worker", help="copy one workspace and its SQLite receipt database")
    worker.add_argument("workspace", type=Path)
    worker.add_argument("receipt_db", type=Path)
    worker.add_argument("destination", type=Path)
    args = parser.parse_args()
    try:
        destination = _snapshot(args)
    except FileExistsError as exc:
        parser.exit(1, f"backup failed: path already exists: {exc.filename}\n")
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f"backup failed: {exc}\n")
    print(f"Snapshot ready: {destination}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
