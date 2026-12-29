"""Generate missing thumbnails from local media using Ritual's ffmpeg and convert helpers.
Sutra uses the files indexed in scanner_db_path by default.
Pause your Ritual instance before running this script and keep it paused until the script finishes.
"""

import argparse
import logging
import os
import re
import sqlite3
import sys
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from enum import IntEnum
from itertools import batched, groupby
from operator import itemgetter
from pathlib import Path
from typing import Any

import configs
from utils import (
    assert_thumbnail_deps,
    create_thumbnail_from_image,
    create_thumbnail_from_video,
    get_fs_safe_b64,
    is_video_path,
    makedir_p,
    supported_make_thumbnail_exts,
)


if configs.db_type == 'mysql':
    import mysql.connector as mysql_connector


class ThumbnailStatus(IntEnum):
    CREATED = 0
    FAILED = 1


def connect() -> Any:
    if configs.db_type == 'sqlite':
        uri = Path(configs.db_sqlite_path).resolve().as_uri()
        return sqlite3.connect(f'{uri}?mode=ro', uri=True)

    if configs.db_type == 'mysql':
        return mysql_connector.connect(
            host=configs.db_mysql_host, port=configs.db_mysql_port,
            user=configs.db_mysql_user, password=configs.db_mysql_password,
            database=configs.db_mysql_database, autocommit=True,
        )

    raise ValueError(f'Unknown database: {configs.db_type}')


class Progress:
    def __init__(self, dry_run: bool) -> None:
        self.dry_run = dry_run
        self.interactive = sys.stdout.isatty()

        self.scanned = self.missing = self.created = self.failed = 0
        self.last_line = None

    def show(self, final: bool = False) -> None:
        if not self.interactive and not final:
            return

        text = f'Missing: {self.missing}' if self.dry_run else f'Created: {self.created}, failed: {self.failed}'
        if self.interactive:
            text = f'\rScanned: {self.scanned:,} | {text}'

        if text != self.last_line:
            print(text, end='', flush=True)
            self.last_line = text

        if final:
            print()


def missing_on_disk(images: str, thumbs: str, suffix: str, progress: Progress) -> Iterator[tuple[str, str]]:
    existing = None

    with os.scandir(images) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                yield from missing_on_disk(entry.path, os.path.join(thumbs, entry.name), suffix, progress)
                continue

            if not entry.is_file():
                continue

            progress.scanned += 1
            stem, dot, ext = entry.name.rpartition('.')
            if not dot or ext not in supported_make_thumbnail_exts:
                continue

            if existing is None:
                try:
                    with os.scandir(thumbs) as thumbnails:
                        existing = {item.name for item in thumbnails}
                except FileNotFoundError:
                    existing = set()
                    if not progress.dry_run:
                        makedir_p(thumbs)

            thumb = stem + suffix
            if thumb in existing:
                continue

            existing.add(thumb)
            yield entry.path, os.path.join(thumbs, thumb)


def board_media(boards: Sequence[str], hashes_only: bool = False) -> Iterator[tuple[str, str | None]]:
    columns = 'media_hash' if hashes_only else 'media_hash, media_orig'
    queries = [f'select {columns} from `{board}` where media_hash is not null' for board in boards]

    with closing(connect()) as conn, closing(conn.cursor()) as cursor:
        cursor.execute(' union all '.join(queries) + ' order by 1')

        for media_hash, rows in groupby(cursor, key=itemgetter(0)):
            if isinstance(media_hash, bytes):
                media_hash = media_hash.decode('ascii')

            stem = get_fs_safe_b64(media_hash)
            if hashes_only:
                yield stem, None
                continue

            for _, original in rows:
                ext = original.rpartition('.')[2] if original and '.' in original else None
                yield stem, ext


def scanner_media(boards: Sequence[str]) -> Iterator[tuple[str, str]]:
    uri = Path(configs.scanner_db_path).resolve().as_uri()
    sql = '''
        select h.filename_no_ext, e.ext
        from hashtab h join extension e using (ext_id)
    '''

    with closing(sqlite3.connect(f'{uri}?mode=ro', uri=True)) as scanner:
        if not boards:
            yield from scanner.execute(sql + ' order by h.filename_no_ext')
            return

        # The scanner indexes filesystem-safe names, but has no board column.
        stems = (stem for stem, _ in board_media(boards, hashes_only=True))
        for batch in batched(stems, 512):
            params = ','.join('?' for _ in batch)
            query = sql + f' where h.filename_no_ext in ({params}) order by h.filename_no_ext'
            yield from scanner.execute(query, batch)


def missing_sutra(root: Path, media: Iterator[tuple[str, str | None]], progress: Progress) -> Iterator[tuple[str, str]]:
    images = os.path.join(root, 'img')
    thumbs = os.path.join(root, 'thb')
    prepared = set()

    for stem, rows in groupby(media, key=itemgetter(0)):
        if not stem or not re.fullmatch(r'[\w-]{2,}={0,2}', stem):
            continue

        progress.scanned += 1
        dest = os.path.join(thumbs, stem[0], stem[1])
        target = os.path.join(dest, stem + '.jpg')
        if os.path.lexists(target):
            continue

        extensions = {ext for _, ext in rows if ext}
        for ext in extensions or supported_make_thumbnail_exts:
            if ext not in supported_make_thumbnail_exts:
                continue

            source = os.path.join(images, stem[0], stem[1], f'{stem}.{ext}')
            if not os.path.isfile(source):
                continue

            if not progress.dry_run and dest not in prepared:
                makedir_p(dest)
                prepared.add(dest)

            yield source, target
            break


def generate(job: tuple[str, str]) -> tuple[ThumbnailStatus, str | None]:
    source, target = job

    try:
        if is_video_path(source):
            create_thumbnail_from_video(source, target)
        else:
            create_thumbnail_from_image(source, target)

        if not os.path.getsize(target):
            os.unlink(target)
            return ThumbnailStatus.FAILED, f'Empty thumbnail: {source}'
    except (OSError, ValueError) as exc:
        return ThumbnailStatus.FAILED, f'{source}: {exc}'

    return ThumbnailStatus.CREATED, None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--boards', nargs='+', action='extend', default=[], metavar='BOARD', help='Restrict to one or more boards')
    parser.add_argument(
        '--no-scanner-db', action='store_true',
        help='Sutra: check files using the selected boards’ post records, or scan img/ directly if no boards are selected',
    )
    parser.add_argument('--dry-run', action='store_true', help='Only count missing thumbnails')
    parser.add_argument('--workers', type=int, default=2)
    args = parser.parse_args()

    boards = list(dict.fromkeys(args.boards))
    if any(not re.fullmatch(r'[\w-]+', b) for b in boards):
        parser.error('Invalid board name')

    if args.workers < 1:
        parser.error('--workers must be positive')

    if configs.media_fp == 'sutra' and not args.no_scanner_db:
        if not configs.scanner_db_path or not os.path.isfile(configs.scanner_db_path):
            parser.error('Set scanner_db_path in configs.py or use --no-scanner-db')

    try:
        assert_thumbnail_deps(logging.getLogger(__name__))
    except (OSError, ValueError):
        parser.error('Cannot start: both ffmpeg and convert must be available on PATH.')

    root = Path(configs.media_save_path)
    if not configs.media_save_path or not root.is_dir():
        parser.error('Check media_save_path in configs.py')

    progress = Progress(args.dry_run)
    errors = []

    if configs.media_fp == 'asagi':
        if not boards:
            with os.scandir(root) as entries:
                boards = [entry.name for entry in entries if os.path.isdir(os.path.join(entry.path, 'image'))]

        scans = [
            missing_on_disk(os.path.join(root, b, 'image'), os.path.join(root, b, 'thumb'), 's.jpg', progress)
            for b in boards
        ]
    elif configs.media_fp == 'sutra':
        if not args.no_scanner_db:
            scans = [missing_sutra(root, scanner_media(boards), progress)]
        elif boards:
            scans = [missing_sutra(root, board_media(boards), progress)]
        else:
            scans = [missing_on_disk(os.path.join(root, 'img'), os.path.join(root, 'thb'), '.jpg', progress)]
    else:
        parser.error('Unknown media_fp')

    with ExitStack() as stack:
        if not args.dry_run:
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=args.workers))

        for scan in scans:
            for batch in batched(scan, 512):
                progress.missing += len(batch)

                if args.dry_run:
                    progress.show()
                    continue

                for status, error in pool.map(generate, batch):
                    if status == ThumbnailStatus.CREATED:
                        progress.created += 1
                    elif status == ThumbnailStatus.FAILED:
                        progress.failed += 1
                        if len(errors) < 5:
                            errors.append(error)

                progress.show()

    progress.show(final=True)

    for error in errors:
        print(error, file=sys.stderr)


if __name__ == '__main__':
    main()
