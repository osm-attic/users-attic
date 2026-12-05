#!/usr/bin/env python3
"""Build and query a username -> historical OSM user IDs index."""

from __future__ import annotations

import argparse
import csv
import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path


PREFIX_LENGTH = 3


def bucket_name(username: str, prefix_length: int = PREFIX_LENGTH) -> str:
    return hashlib.sha256(username.encode("utf-8")).hexdigest()[:prefix_length]


def build_index(uid_dir: Path, output: Path) -> None:
    uid_dir = uid_dir.resolve()
    output = output.absolute()
    resolved_output = output.resolve()
    if not uid_dir.is_dir():
        raise ValueError(f"UID directory not found: {uid_dir}")
    if output.is_symlink():
        raise ValueError(f"index directory must not be a symbolic link: {output}")
    if resolved_output == uid_dir or resolved_output in uid_dir.parents or uid_dir in resolved_output.parents:
        raise ValueError("UID and index directories must not contain one another")
    if output.exists():
        if not output.is_dir():
            raise ValueError(f"index path is not a directory: {output}")
        expected = {f"{i:0{PREFIX_LENGTH}x}.csv" for i in range(16 ** PREFIX_LENGTH)}
        unexpected = [p.name for p in output.iterdir() if p.name not in expected or not p.is_file() or p.is_symlink()]
        if unexpected:
            raise ValueError(f"index directory contains unexpected files: {', '.join(sorted(unexpected)[:5])}")

    paths = sorted(uid_dir.glob("*.csv"))
    if not paths:
        raise ValueError(f"no CSV files found in {uid_dir}")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f".{output.name}-build-", dir=output.parent) as temp:
        temp_dir = Path(temp)
        staging = temp_dir / "index"
        staging.mkdir()
        database = sqlite3.connect(temp_dir / "pairs.sqlite3")
        try:
            database.execute(
                "CREATE TABLE pairs (bucket TEXT, username TEXT, uid INTEGER, "
                "PRIMARY KEY (bucket, username, uid)) WITHOUT ROWID"
            )
            for number, path in enumerate(paths, 1):
                batch = []
                with path.open("r", encoding="utf-8", newline="") as source:
                    for row in csv.reader(source):
                        if not row:
                            continue
                        try:
                            uid = int(row[0])
                        except ValueError as error:
                            raise ValueError(f"{path}:{source.line_num}: invalid UID {row[0]!r}") from error
                        for username in row[1:]:
                            if username:
                                batch.append((bucket_name(username), username, uid))
                        if len(batch) >= 10000:
                            database.executemany("INSERT OR IGNORE INTO pairs VALUES (?, ?, ?)", batch)
                            batch.clear()
                database.executemany("INSERT OR IGNORE INTO pairs VALUES (?, ?, ?)", batch)
                if number % 250 == 0 or number == len(paths):
                    print(f"UID files read: {number}/{len(paths)}", flush=True)
            database.commit()
            count = database.execute("SELECT COUNT(*) FROM pairs").fetchone()[0]
            cursor = database.execute("SELECT bucket, username, uid FROM pairs ORDER BY bucket, username, uid")
            current_bucket = None
            current_name = None
            ids: list[int] = []
            output_file = None
            writer = None
            try:
                for bucket, username, uid in cursor:
                    if bucket != current_bucket:
                        if writer is not None:
                            writer.writerow([current_name, *ids])
                            output_file.close()
                        output_file = (staging / f"{bucket}.csv").open("w", encoding="utf-8", newline="")
                        writer = csv.writer(output_file, lineterminator="\n")
                        current_bucket, current_name, ids = bucket, username, [uid]
                    elif username != current_name:
                        writer.writerow([current_name, *ids])
                        current_name, ids = username, [uid]
                    else:
                        ids.append(uid)
                if writer is not None:
                    writer.writerow([current_name, *ids])
            finally:
                if output_file is not None:
                    output_file.close()
        finally:
            database.close()
        backup = temp_dir.with_name(temp_dir.name + "-previous")
        if backup.exists():
            raise ValueError(f"backup path already exists: {backup}")
        if output.exists():
            os.replace(output, backup)
        try:
            os.replace(staging, output)
        except BaseException:
            if backup.exists():
                try:
                    os.replace(backup, output)
                except OSError:
                    print(f"previous index preserved at: {backup}", file=sys.stderr)
            raise
        if backup.exists():
            shutil.rmtree(backup)
    print(f"pairs written: {count}; index directory: {output}")


def lookup(output: Path, username: str) -> list[int]:
    if not output.is_dir():
        raise ValueError(f"index directory not found: {output}")
    path = output / f"{bucket_name(username)}.csv"
    try:
        with path.open("r", encoding="utf-8", newline="") as source:
            for row in csv.reader(source):
                if row and row[0] == username:
                    return [int(uid) for uid in row[1:]]
    except FileNotFoundError:
        pass
    return []


def git_index_path(output: Path) -> tuple[Path, str]:
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"], check=True,
        capture_output=True, text=True,
    )
    root = Path(result.stdout.strip()).resolve()
    try:
        relative = output.resolve().relative_to(root)
    except ValueError as error:
        raise ValueError(f"index directory is outside the Git repository: {output}") from error
    if relative == Path("."):
        raise ValueError("index directory must not be the repository root")
    return root, ":(literal)" + relative.as_posix()


def commit_index(root: Path, pathspec: str) -> None:
    status = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=all", "--", pathspec],
        cwd=root, check=True, capture_output=True, text=True,
    )
    if not status.stdout:
        print("index unchanged; no commit needed")
        return
    subprocess.run(["git", "add", "-A", "--", pathspec], cwd=root, check=True)
    diff = subprocess.run(
        ["git", "diff", "--cached", "--quiet", "--", pathspec], cwd=root,
    )
    if diff.returncode == 0:
        print("index unchanged; no commit needed")
        return
    if diff.returncode != 1:
        raise subprocess.CalledProcessError(diff.returncode, diff.args)
    subprocess.run(
        ["git", "commit", "--only", "-m", "Update username index", "--", pathspec],
        cwd=root, check=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uid-dir", type=Path, default=Path("uid"), help="source CSV directory (default: uid)")
    parser.add_argument("--output", type=Path, default=Path("username"), help="index directory (default: username)")
    parser.add_argument("--lookup", metavar="USERNAME", help="find UIDs for a username instead of building the index")
    args = parser.parse_args()
    try:
        if args.lookup is not None:
            ids = lookup(args.output, args.lookup)
            if not ids:
                print("username not found", file=sys.stderr)
                return 1
            for uid in ids:
                print(uid)
        else:
            root, pathspec = git_index_path(args.output)
            build_index(args.uid_dir, args.output)
            commit_index(root, pathspec)
    except (OSError, ValueError, sqlite3.Error, csv.Error, subprocess.CalledProcessError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
