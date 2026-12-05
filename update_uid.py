#!/usr/bin/env python3
"""Update the uid CSV files from the OSM changeset replication feed.

The local state file stores the last sequence that was handled.  Missing
replication files are treated as permanent gaps and are skipped, but the
state still advances past them.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


DEFAULT_PLANET_URL = "https://planet.openstreetmap.org"
DEFAULT_FEED = "changesets"
DEFAULT_BUCKET_SIZE = 10_000
GLOBAL_STATE_FILE = "state.yaml"
DEFAULT_RETRIES = 3
DEFAULT_RETRY_DELAY = 2.0
DEFAULT_DOWNLOAD_WORKERS = 2


@dataclass(frozen=True)
class DiffResult:
    pairs: set[tuple[int, str]]
    first_date: str | None
    download_seconds: float
    parse_seconds: float
    download_attempts: int
    missing: bool = False


def parse_state(text: str) -> int:
    """Read both the YAML global state and the legacy local state format."""
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if ":" in line:
            key, value = line.split(":", 1)
        elif "=" in line:
            key, value = line.split("=", 1)
        else:
            continue
        if key.strip() not in {"sequence", "sequenceNumber"}:
            continue
        value = value.strip().strip("'\"")
        try:
            return int(value)
        except ValueError as error:
            raise ValueError(f"invalid sequence value: {value!r}") from error
    raise ValueError("state file has no sequence or sequenceNumber field")


def read_state(path: Path) -> int:
    return parse_state(path.read_text(encoding="utf-8"))


def write_state(path: Path, sequence: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as state:
            state.write(f"sequenceNumber={sequence}\n")
            state.flush()
            os.fsync(state.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass
        raise


def resolve(root: Path, path: Path) -> Path:
    return path if path.is_absolute() else root / path


def sequence_fragment(sequence: int) -> str:
    digits = f"{sequence:09d}"
    if len(digits) % 3:
        raise ValueError(f"sequence number is too large: {sequence}")
    return "/".join(digits[index : index + 3] for index in range(0, len(digits), 3))


def feed_url(planet_url: str, feed: str, relative_path: str) -> str:
    return f"{planet_url.rstrip('/')}/replication/{feed}/{relative_path}"


def fetch_text(url: str, timeout: float) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": "osm-cemetery/1.0"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read().decode("utf-8")
    except urllib.error.HTTPError as error:
        raise RuntimeError(
            f"failed to fetch global state: GET {url} -> "
            f"HTTP {error.code} {error.reason}; check --planet-url and --feed"
        ) from error
    except urllib.error.URLError as error:
        raise RuntimeError(
            f"failed to fetch global state: GET {url} -> {error.reason}"
        ) from error


def diff_url(planet_url: str, feed: str, sequence: int) -> str:
    fragment = sequence_fragment(sequence)
    return feed_url(planet_url, feed, f"{fragment}.osm.gz")


def fetch_pairs(
    planet_url: str,
    feed: str,
    sequence: int,
    timeout: float,
    retries: int,
    retry_delay: float,
) -> DiffResult:
    """Download and parse one diff, returning pairs, date and timings."""
    url = diff_url(planet_url, feed, sequence)
    download_started = time.perf_counter()
    attempts = 0
    downloaded_file = None
    while True:
        attempts += 1
        request = urllib.request.Request(
            url, headers={"User-Agent": "osm-cemetery/1.0"}
        )
        candidate = tempfile.SpooledTemporaryFile(max_size=16 * 1024 * 1024)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                while chunk := response.read(1024 * 1024):
                    candidate.write(chunk)
            candidate.seek(0)
            downloaded_file = candidate
            break
        except urllib.error.HTTPError as error:
            candidate.close()
            if error.code == 404:
                return DiffResult(
                    set(),
                    None,
                    time.perf_counter() - download_started,
                    0.0,
                    attempts,
                    True,
                )
            retryable = error.code in {408, 429, 500, 502, 503, 504}
            reason = f"HTTP {error.code} {error.reason}"
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            candidate.close()
            retryable = True
            reason = str(getattr(error, "reason", error))

        if not retryable or attempts >= retries + 1:
            raise RuntimeError(
                f"failed to fetch diff {sequence}: GET {url} -> {reason}; "
                f"attempts: {attempts}"
            )
        delay_seconds = retry_delay * (2 ** (attempts - 1))
        print(
            f"  diff {sequence}: temporary error ({reason}); "
            f"retry {attempts + 1}/{retries + 1} in {delay_seconds:.1f} s",
            flush=True,
        )
        time.sleep(delay_seconds)

    assert downloaded_file is not None
    with downloaded_file:
        download_seconds = time.perf_counter() - download_started

        parse_started = time.perf_counter()
        result = parse_diff(downloaded_file, sequence, url)
        parse_seconds = time.perf_counter() - parse_started

    return DiffResult(
        result[0], result[1], download_seconds, parse_seconds, attempts
    )


def parse_diff(
    downloaded_file: tempfile.SpooledTemporaryFile[bytes],
    sequence: int,
    url: str,
) -> tuple[set[tuple[int, str]], str | None]:
    """Parse a downloaded gzip XML diff."""
    pairs: set[tuple[int, str]] = set()
    first_date: str | None = None
    try:
        with gzip.GzipFile(fileobj=downloaded_file, mode="rb") as compressed:
            for _event, element in ET.iterparse(compressed, events=("end",)):
                if element.tag.rsplit("}", 1)[-1] == "changeset":
                    if first_date is None:
                        first_date = (
                            element.attrib.get("created_at")
                            or element.attrib.get("closed_at")
                            or element.attrib.get("timestamp")
                        )
                    uid_text = element.attrib.get("uid")
                    username = element.attrib.get("user")
                    if uid_text is not None and username is not None:
                        try:
                            uid = int(uid_text)
                        except ValueError:
                            pass
                        else:
                            pairs.add((uid, username))
                    element.clear()
    except (OSError, ET.ParseError) as error:
        raise RuntimeError(
            f"diff {sequence} is corrupt or contains invalid XML/GZip: {url}"
        ) from error
    return pairs, first_date


def read_bucket(path: Path) -> dict[int, list[str]]:
    result: dict[int, list[str]] = {}
    if not path.exists():
        return result

    with path.open("r", encoding="utf-8", newline="") as input_file:
        for line_number, row in enumerate(csv.reader(input_file), 1):
            if not row:
                continue
            try:
                uid = int(row[0])
            except ValueError as error:
                raise ValueError(f"{path}:{line_number}: invalid uid {row[0]!r}") from error
            names = result.setdefault(uid, [])
            for name in row[1:]:
                if name not in names:
                    names.append(name)
    return result


def write_bucket(path: Path, rows: dict[int, list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as output_file:
            writer = csv.writer(output_file, lineterminator="\n")
            for uid in sorted(rows):
                writer.writerow([uid, *rows[uid]])
            output_file.flush()
            os.fsync(output_file.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass
        raise


def apply_pairs(
    uid_dir: Path,
    pairs: Iterable[tuple[int, str]],
    bucket_size: int,
) -> tuple[list[Path], int]:
    by_bucket: dict[int, set[tuple[int, str]]] = defaultdict(set)
    for uid, username in pairs:
        by_bucket[uid // bucket_size].add((uid, username))

    changed_paths: list[Path] = []
    new_pairs = 0
    for bucket, bucket_pairs in sorted(by_bucket.items()):
        path = uid_dir / f"{bucket}.csv"
        rows = read_bucket(path)
        changed = False
        for uid, username in sorted(bucket_pairs):
            names = rows.setdefault(uid, [])
            if username not in names:
                names.append(username)
                new_pairs += 1
                changed = True
        if changed:
            write_bucket(path, rows)
            changed_paths.append(path)
    return changed_paths, new_pairs


def git_commit(root: Path, paths: Iterable[Path], message: str) -> None:
    relative_paths = [str(path.relative_to(root)) for path in paths]
    if not relative_paths:
        return
    subprocess.run(["git", "add", "--", *relative_paths], cwd=root, check=True)
    subprocess.run(["git", "commit", "-m", message], cwd=root, check=True)


def last_commit_only_changes_path(root: Path, path: Path) -> bool:
    relative_path = str(path.relative_to(root))
    result = subprocess.run(
        ["git", "diff-tree", "--root", "--no-commit-id", "--name-only", "-r", "HEAD"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    changed_paths = [line for line in result.stdout.splitlines() if line]
    return changed_paths == [relative_path]


def git_commit_state_only(
    root: Path, state_path: Path, message: str, amend: bool = True
) -> bool:
    """Commit state, amending a previous state-only commit when possible."""
    relative_path = str(state_path.relative_to(root))
    subprocess.run(["git", "add", "--", relative_path], cwd=root, check=True)
    if amend and last_commit_only_changes_path(root, state_path):
        subprocess.run(["git", "commit", "--amend", "-m", message], cwd=root, check=True)
        return True
    subprocess.run(["git", "commit", "-m", message], cwd=root, check=True)
    return False


def process(args: argparse.Namespace) -> None:
    root = args.root.resolve()
    uid_dir = resolve(root, args.uid_dir)
    state_path = resolve(root, args.state_file)

    global_url = feed_url(args.planet_url, args.feed, GLOBAL_STATE_FILE)
    print(f"fetching global state: {global_url}")
    try:
        remote_sequence = parse_state(fetch_text(global_url, args.timeout))
    except ValueError as error:
        raise RuntimeError(
            f"global state was fetched but has an invalid format: {global_url}"
        ) from error

    if state_path.exists():
        local_sequence = read_state(state_path)
    elif args.start_sequence is not None:
        local_sequence = args.start_sequence
        write_state(state_path, local_sequence)
        print(f"created local state {state_path}: sequence {local_sequence}")
    else:
        raise RuntimeError(
            f"local state {state_path} does not exist; specify "
            "--start-sequence for the initial diff"
        )

    print(
        f"local sequence: {local_sequence}; "
        f"global sequence: {remote_sequence}"
    )

    if local_sequence >= remote_sequence:
        print("no update needed: local state is already up to date")
        return

    commits_enabled = not args.no_commit and not args.test
    downloaded = 0
    last_persisted_sequence = local_sequence
    pending_state_only = False
    sequence = local_sequence + 1
    next_to_schedule = sequence
    pending: dict[int, Future[DiffResult]] = {}

    def schedule_download(executor: ThreadPoolExecutor, sequence_number: int) -> None:
        url = diff_url(args.planet_url, args.feed, sequence_number)
        pending[sequence_number] = executor.submit(
            fetch_pairs,
            args.planet_url,
            args.feed,
            sequence_number,
            args.timeout,
            args.retries,
            args.retry_delay,
        )
        print(
            f"  queueing download of diff {sequence_number}: {url}"
        )

    def fill_download_queue(executor: ThreadPoolExecutor) -> None:
        nonlocal next_to_schedule
        while (
            next_to_schedule <= remote_sequence
            and len(pending) < args.download_workers
        ):
            schedule_download(executor, next_to_schedule)
            next_to_schedule += 1

    with ThreadPoolExecutor(
        max_workers=args.download_workers, thread_name_prefix="diff-download"
    ) as executor:
        fill_download_queue(executor)

        while sequence <= remote_sequence:
            iteration_started = time.perf_counter()
            current_future = pending.pop(sequence)
            # Start the next download before processing the current diff.
            fill_download_queue(executor)
            unfinished_downloads = sum(
                not future.done() for future in pending.values()
            ) + int(not current_future.done())
            print(
                f"processing diff {sequence}: "
                f"{diff_url(args.planet_url, args.feed, sequence)}; "
                f"unfinished downloads: {unfinished_downloads}"
            )
            diff_result = current_future.result()

            changed_paths: list[Path] = []
            new_pairs = 0
            if diff_result.missing:
                print(
                    f"  diff {sequence} is missing (HTTP 404), skipping: "
                    f"{diff_url(args.planet_url, args.feed, sequence)}; "
                f"request: {diff_result.download_seconds:.3f} s; "
                f"attempts: {diff_result.download_attempts}"
                )
                sequence += 1
                continue

            downloaded += 1
            pairs = diff_result.pairs
            first_date = diff_result.first_date
            processing_started = time.perf_counter()
            changed_paths, new_pairs = apply_pairs(
                uid_dir, pairs, args.bucket_size
            )
            print(f"  first date in diff: {first_date or 'not specified'}")
            print(
                f"  pairs found: {len(pairs)}, new pairs: {new_pairs}; "
                f"files changed: {len(changed_paths)}; "
                f"download: {diff_result.download_seconds:.3f} s; "
                f"parsing: {diff_result.parse_seconds:.3f} s; "
                f"download attempts: {diff_result.download_attempts}"
            )

            write_state(state_path, sequence)
            processing_seconds = time.perf_counter() - processing_started
            paths_to_commit = [state_path, *changed_paths]
            if commits_enabled and changed_paths:
                commit_started = time.perf_counter()
                git_commit(root, paths_to_commit, f"Update OSM changesets {sequence}")
                commit_seconds = time.perf_counter() - commit_started
                print(f"  commit: {commit_seconds:.3f} s")
                pending_state_only = False
            elif commits_enabled:
                pending_state_only = True
                print("  commit deferred")
                print("    reason: only state changed")
            else:
                print("  commit skipped (--test/--no-commit)")

            print(
                f"  state writing: {processing_seconds:.3f} s; "
                f"total iteration: {time.perf_counter() - iteration_started:.3f} s"
            )

            last_persisted_sequence = sequence
            sequence += 1
            if args.test and downloaded >= 1:
                for future in pending.values():
                    future.cancel()
                break

    # Missing files at the end of the range were checked already.  Persist
    # that fact once, instead of creating one empty commit per missing file.
    if not args.test and last_persisted_sequence < sequence - 1:
        skipped_through = sequence - 1
        write_state(state_path, skipped_through)
        if commits_enabled:
            pending_state_only = True
            print(
                f"state updated to {skipped_through}"
            )
            print("  commit deferred")
            print("    reason: only state changed")
        else:
            print("  commit skipped (--test/--no-commit)")
        last_persisted_sequence = skipped_through

    if commits_enabled and pending_state_only:
        commit_started = time.perf_counter()
        amended = git_commit_state_only(
            root,
            state_path,
            f"Advance OSM changesets state to {last_persisted_sequence}",
            amend=not args.no_amend_state,
        )
        commit_seconds = time.perf_counter() - commit_started
        action = "amended previous commit" if amended else "created"
        print(f"state-only commit {action}: {commit_seconds:.3f} s")

    print(f"last saved sequence: {last_persisted_sequence}")


def build_parser() -> argparse.ArgumentParser:
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root", type=Path, default=root, help="repository root (default: script directory)"
    )
    parser.add_argument(
        "--uid-dir", type=Path, default=Path("uid"), help="uid CSV directory"
    )
    parser.add_argument(
        "--state-file", type=Path, default=Path("state.txt"), help="local state file"
    )
    parser.add_argument(
        "--planet-url",
        default=DEFAULT_PLANET_URL,
        help=f"planet/mirror base URL (default: {DEFAULT_PLANET_URL})",
    )
    parser.add_argument(
        "--feed", default=DEFAULT_FEED, help=f"replication feed (default: {DEFAULT_FEED})"
    )
    parser.add_argument(
        "--bucket-size",
        type=int,
        default=DEFAULT_BUCKET_SIZE,
        help=f"uid grouping size (default: {DEFAULT_BUCKET_SIZE})",
    )
    parser.add_argument(
        "--timeout", type=float, default=60.0, help="HTTP timeout in seconds"
    )
    parser.add_argument(
        "--download-workers",
        type=int,
        default=DEFAULT_DOWNLOAD_WORKERS,
        help=f"parallel diff downloads (default: {DEFAULT_DOWNLOAD_WORKERS})",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help=f"additional download retries (default: {DEFAULT_RETRIES})",
    )
    parser.add_argument(
        "--retry-delay",
        type=float,
        default=DEFAULT_RETRY_DELAY,
        help=f"initial retry delay in seconds, doubled each time (default: {DEFAULT_RETRY_DELAY})",
    )
    parser.add_argument(
        "--start-sequence",
        type=int,
        help="initialize a missing local state at this last-processed sequence",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="process one available diff and change files, but do not commit",
    )
    parser.add_argument(
        "--no-commit",
        action="store_true",
        help="process all available diffs without creating git commits",
    )
    parser.add_argument(
        "--no-amend-state",
        action="store_true",
        help="create a new state-only commit instead of amending the previous commit",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.bucket_size <= 0:
        print("--bucket-size must be positive", file=sys.stderr)
        return 2
    if args.retries < 0:
        print("--retries must be non-negative", file=sys.stderr)
        return 2
    if args.retry_delay < 0:
        print("--retry-delay must be non-negative", file=sys.stderr)
        return 2
    if args.download_workers <= 0:
        print("--download-workers must be positive", file=sys.stderr)
        return 2
    if args.start_sequence is not None and args.start_sequence < 0:
        print("--start-sequence must be non-negative", file=sys.stderr)
        return 2
    try:
        process(args)
    except (
        OSError,
        RuntimeError,
        ValueError,
        urllib.error.URLError,
        subprocess.CalledProcessError,
    ) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
