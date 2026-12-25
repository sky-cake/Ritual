import json
import sys
from pathlib import Path

import configs


def toml_str(value) -> str:
    return json.dumps(str(value))


def build_config() -> str:
    return '\n'.join([
        '[db]',
        f'db_type = {toml_str(configs.db_type)}',
        f'echo = {"true" if getattr(configs, "db_echo", False) else "false"}',
        '',
        '[db.sqlite]',
        f'database = {toml_str(getattr(configs, "db_sqlite_path", ""))}',
        '',
        '[db.mysql]',
        f'host = {toml_str(getattr(configs, "db_mysql_host", "localhost"))}',
        f'port = {int(getattr(configs, "db_mysql_port", 3306))}',
        f'db = {toml_str(getattr(configs, "db_mysql_database", "ritual"))}',
        f'user = {toml_str(getattr(configs, "db_mysql_user", "root"))}',
        f'password = {toml_str(getattr(configs, "db_mysql_password", ""))}',
        'minsize = 1',
        'maxsize = 50',
        '',
    ])


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(f'Usage: {sys.argv[0]} <output_path>')

    output_path = Path(sys.argv[1])
    content = build_config()

    if output_path.exists() and output_path.read_text() == content:
        print(f'Config already up to date: {output_path}')
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(content)
    print(f'Wrote config: {output_path}')


if __name__ == '__main__':
    main()
