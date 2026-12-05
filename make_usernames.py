#!/usr/bin/env python3
"""Create a sorted list of unique usernames from uid CSV files."""

from __future__ import annotations

import argparse
import csv
import os
import tempfile
from pathlib import Path


def collect_usernames(uid_dir: Path) -> set[str]:
    usernames: set[str] = set()
    for path in sorted(uid_dir.glob("*.csv")):
        with path.open("r", encoding="utf-8", newline="") as input_file:
            for line_number, row in enumerate(csv.reader(input_file), 1):
                if not row:
                    continue
                for username in row[1:]:
                    if username:
                        if "\n" in username or "\r" in username:
                            raise ValueError(
                                f"{path}:{line_number}: username contains a newline"
                            )
                        usernames.add(username)
    return usernames


def write_usernames(path: Path, usernames: set[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as output_file:
            for username in sorted(usernames):
                output_file.write(f"{username}\n")
            output_file.flush()
            os.fsync(output_file.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass
        raise


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Create a sorted list of unique usernames from uid CSV files."
    )
    parser.add_argument(
        "--uid-dir",
        type=Path,
        default=Path("uid"),
        help="directory with uid CSV files (default: uid)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("usernames.txt"),
        help="output file (default: usernames.txt)",
    )
    args = parser.parse_args()

    if not args.uid_dir.is_dir():
        parser.error(f"uid directory does not exist: {args.uid_dir}")

    usernames = collect_usernames(args.uid_dir)
    write_usernames(args.output, usernames)
    print(f"usernames written: {len(usernames)}")
    print(f"file: {args.output}")


if __name__ == "__main__":
    main()
