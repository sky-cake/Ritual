import asyncio
import time
import configs
from db.base import BaseDb
from utils import get_d_board

# Run ./install_asagi_tables.sh to install asagi-tables
from asagi_tables.main import execute_action
from asagi_tables.db import close_pool as asagi_close_pool


class RitualDb:
    def __init__(self, db: BaseDb):
        self.db = db

        boards_list = list(configs.boards.keys())
        side_tables = ['threads', 'images', 'deleted', 'users', 'daily']

        async def setup_tables():
            configs.logger.info('Creating base tables.')
            await execute_action('base', 'table_add', boards_list)

            configs.logger.info('Creating side tables.')
            await execute_action('side', 'table_add', boards_list, side_tables=side_tables)

            configs.logger.info('Creating base indexes.')
            await execute_action('base', 'index_add', boards_list)

            configs.logger.info('Creating side indexes.')
            await execute_action('side', 'index_add', boards_list, side_tables=side_tables)

            # python process will hang if not closed
            await asagi_close_pool()

        asyncio.run(setup_tables())
        self.db.save()


    def get_tid_2_existing_pids(self, board: str, tids: list[int]) -> dict[int, set[int]]:
        if not tids:
            return {}

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(tids))
        sql = f'select thread_num, num from `{board}` where thread_num in ({placeholders})'
        rows = self.db.run_query_tuple(sql, params=tuple(tids))

        result: dict[int, set[int]] = {tid: set() for tid in tids}
        if rows:
            for thread_num, num in rows:
                result[thread_num].add(num)
        return result


    def get_recently_active_thread_ids(self, board: str, since_seconds: int = 3600) -> set[int]:
        # 1 hour is a long time for an OP to withstand being deleted by a mod
        # utc epoch seconds
        cutoff = int(time.time()) - since_seconds
        sql = f'select distinct thread_num from `{board}` where thread_num = num and deleted = 0 and locked != 1 and timestamp > {self.db.placeholder}'
        rows = self.db.run_query_tuple(sql, params=(cutoff,))
        return {row[0] for row in rows} if rows else set()


    def set_posts_deleted(self, board: str, pids: list[int]) -> None:
        if not pids:
            return

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(pids))
        sql = f"update `{board}` set deleted = 1 where num in ({placeholders});"
        self.db.run_query_tuple(sql, params=tuple(pids), commit=True)


    def set_threads_deleted(self, board: str, tids: list[int]) -> None:
        if not tids:
            return

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(tids))
        sql = f"update `{board}` set deleted = 1 where num in ({placeholders});"
        self.db.run_query_tuple(sql, params=tuple(tids), commit=True)


    def set_threads_expired(self, board: str, tids: list[int]) -> None:
        if not tids:
            return

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(tids))
        now = int(time.time())
        sql = f"update `{board}` set timestamp_expired = {ph} where thread_num in ({placeholders}) and timestamp_expired = 0;"
        self.db.run_query_tuple(sql, params=(now, *tids), commit=True)


    def set_threads_archived(self, board: str, tids: list[int]) -> None:
        if not tids:
            return

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(tids))
        sql = f"update `{board}` set locked = 1 where num in ({placeholders}) and thread_num = num;"
        self.db.run_query_tuple(sql, params=tuple(tids), commit=True)


    def upsert_many(self, board: str, rows: list[dict], conflict_col: str, batch_size: int=500):
        if not rows:
            return

        keys = list(rows[0])
        ph = self.db.placeholder
        placeholder = '(' + ','.join([ph] * len(keys)) + ')'
        sql_cols = ', '.join(keys)
        sql_conflict = self.db.get_upsert_clause(conflict_col, tuple(keys))

        for i in range(0, len(rows), batch_size):
            chunk = rows[i:i + batch_size]
            placeholders = ', '.join([placeholder] * len(chunk))
            sql = f"insert into `{board}` ({sql_cols}) values {placeholders} {sql_conflict};"
            flat_values = [v for row in chunk for v in row.values()]
            self.db.run_query_tuple(sql, params=tuple(flat_values), commit=True)


    def get_existing_media_hashes(self, board: str, media_hashes: list[str]) -> set[str]:
        if not media_hashes:
            return set()

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(media_hashes))
        sql = f"""
            select distinct media_hash
            from `{board}`
            where
                media_hash in ({placeholders})
                and media_hash is not null;
        """
        rows = self.db.run_query_tuple(sql, params=tuple(media_hashes))
        return {row[0] for row in rows} if rows else set()


    def get_banned_media_hashes(self, board: str, media_hashes: list[str]) -> set[str]:
        if not media_hashes:
            return set()

        ph = self.db.placeholder
        placeholders = ','.join([ph] * len(media_hashes))
        sql = f"""
            select media_hash
            from `{board}_images`
            where media_hash in ({placeholders}) and banned = 1;
        """
        rows = self.db.run_query_tuple(sql, params=tuple(media_hashes))
        if not rows:
            return set()

        return set([row[0] for row in rows if row[0]])


    def get_media_posts_for_tids(self, board: str, tids: list[int]) -> dict[int, list[dict]]:
        """
        Deleted posts are excluded because this is used to fetch needed media.
        """
        if not tids:
            return {}

        result: dict[int, list[dict]] = {tid: [] for tid in tids}

        ph = self.db.placeholder
        batch_size = 256

        for i in range(0, len(tids), batch_size):
            chunk = tids[i:i + batch_size]
            placeholders = ','.join([ph] * len(chunk))
            sql = f"""
                select num, thread_num, op, title, comment, media_hash, media_orig, media_size
                from `{board}`
                where
                    thread_num in ({placeholders})
                    and deleted = 0
                    and media_hash is not null
                    and media_orig is not null;
            """
            rows = self.db.run_query_dict(sql, params=tuple(chunk))
            for row in rows:
                result.setdefault(row['thread_num'], []).append(row)

        return result


    def upsert_images(self, board: str, images: list[tuple[str, str | None]]):
        if not images:
            return

        ph = self.db.placeholder
        if self.db.db_type == 'sqlite':
            conflict_clause = 'on conflict(media_hash) do update set total = total + 1, media = coalesce(media, excluded.media)'
        elif self.db.db_type == 'mysql':
            conflict_clause = 'on duplicate key update total = total + 1, media = coalesce(media, values(media))'
        else:
            raise ValueError(f'Unsupported db_type: {self.db.db_type}')
        sql = f"""
            insert into `{board}_images` (media_hash, media, total, banned)
            values ({ph}, {ph}, 1, 0)
            {conflict_clause};
        """
        self.db.run_query_many(sql, params=images, commit=True)


    def upsert_image(self, board: str, media_hash: str, media: str | None):
        if not media_hash:
            return

        self.upsert_images(board, [(media_hash, media)])


    def upsert_posts(self, board: str, posts: list[dict]):
        posts_to_insert = []

        for post in posts:
            d_board = get_d_board(post, unescape_data_b4_db_write=configs.unescape_data_b4_db_write)
            posts_to_insert.append(d_board)

        self.upsert_many(board, posts_to_insert, 'num, subnum')


    def upsert_thread_stats(self, board: str, thread_stats: dict):
        ph = self.db.placeholder
        update_cols = ('time_op', 'time_last', 'time_bump', 'time_ghost', 'time_ghost_bump', 'time_last_modified', 'nreplies', 'nimages', 'sticky', 'locked')
        conflict_clause = self.db.get_upsert_clause('thread_num', update_cols)
        placeholders = ', '.join([ph] * (len(update_cols) + 1))
        sql = f"""
            insert into `{board}_threads` (
                thread_num, time_op, time_last, time_bump, time_ghost, time_ghost_bump, time_last_modified, nreplies, nimages, sticky, locked
            )
            values ({placeholders})
            {conflict_clause}
        """
        self.db.run_query_tuple(
            sql,
            params=(
                thread_stats['thread_num'],
                thread_stats['time_op'],
                thread_stats['time_last'],
                thread_stats['time_bump'],
                thread_stats.get('time_ghost'),
                thread_stats.get('time_ghost_bump'),
                thread_stats['time_last_modified'],
                thread_stats['nreplies'],
                thread_stats['nimages'],
                thread_stats['sticky'],
                thread_stats['locked'],
            ),
            commit=True
        )


    def save_and_close(self):
        self.db.save_and_close()


def create_ritual_db() -> RitualDb:
    if configs.db_type == 'mysql':
        from db.mysql import MysqlDb

        db = MysqlDb(
            host=configs.db_mysql_host,
            user=configs.db_mysql_user,
            password=configs.db_mysql_password,
            database=configs.db_mysql_database,
            port=configs.db_mysql_port,
            sql_echo=configs.db_echo
        )
    elif configs.db_type == 'sqlite':
        from db.sqlite import SqliteDb

        db = SqliteDb(configs.db_sqlite_path, configs.db_echo)
    else:
        raise ValueError(configs.db_type)

    return RitualDb(db)
