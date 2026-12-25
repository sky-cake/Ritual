#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Prefer a sibling git checkout (e.g. ../asagi-tables) so both repos can be developed together.
ASAGI_TABLES_DIR="${ASAGI_TABLES_DIR:-$SCRIPT_DIR/../asagi-tables}"
if [ ! -f "$ASAGI_TABLES_DIR/pyproject.toml" ]; then
    ASAGI_TABLES_DIR="$SCRIPT_DIR/asagi-tables"
fi

if [ -n "$VIRTUAL_ENV" ]; then
    PYTHON="python"
else
    PYTHON="python3"
fi

if [ ! -f "$ASAGI_TABLES_DIR/pyproject.toml" ]; then
    read -p "Fetch https://github.com/sky-cake/asagi-tables? [y/n] " -r
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        exit 1
    fi

    curl -L --fail --silent --show-error https://github.com/sky-cake/asagi-tables/archive/refs/heads/master.zip  -o /tmp/asagi-tables.zip

    mkdir -p "$ASAGI_TABLES_DIR"
    unzip -q /tmp/asagi-tables.zip -d /tmp/asagi-tables
    cp -a /tmp/asagi-tables/asagi-tables-master/. "$ASAGI_TABLES_DIR/"
    rm -rf /tmp/asagi-tables /tmp/asagi-tables.zip
fi

TOML_PATH="$ASAGI_TABLES_DIR/asagi.toml"
if [ -f "$TOML_PATH" ]; then
    read -p "Overwrite existing $TOML_PATH with configs.py values? [y/n] " -r
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        "$PYTHON" "$SCRIPT_DIR/generate_asagi_config.py" "$TOML_PATH"
    else
        echo "Keeping existing $TOML_PATH."
    fi
else
    "$PYTHON" "$SCRIPT_DIR/generate_asagi_config.py" "$TOML_PATH"
fi

DB_TYPE=$("$PYTHON" -c "import tomllib; print(tomllib.load(open('$TOML_PATH', 'rb'))['db']['db_type'])")

read -p "Install with uv (1) or pip (2)? " -r INSTALLER
case "$INSTALLER" in
    uv|UV|1)
        INSTALL_CMD="uv pip install"
        ;;
    pip|PIP|2)
        if [ -n "$VIRTUAL_ENV" ]; then
            INSTALL_CMD="$PYTHON -m pip install"
        else
            INSTALL_CMD="$PYTHON -m pip install --break-system-packages"
        fi
        ;;
    *)
        echo "Invalid choice. Please enter 'uv', '1', 'pip', or '2'."
        exit 1
        ;;
esac

read -p "Install as editable so code changes take effect immediately? [y/n] " -r
if [[ $REPLY =~ ^[Yy]$ ]]; then
    EDITABLE_FLAG="-e "
else
    EDITABLE_FLAG=""
fi

TARGET="$ASAGI_TABLES_DIR[$DB_TYPE]"
read -p "Run: $INSTALL_CMD ${EDITABLE_FLAG}\"$TARGET\"? [y/n] " -r
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    exit 1
fi

$INSTALL_CMD $EDITABLE_FLAG "$TARGET"
