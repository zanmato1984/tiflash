#!/usr/bin/env bash
set -euo pipefail

adapter=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
source_dir=$(cd "${1:?provide the TiForth source checkout}" && pwd -P)
test -f "$source_dir/crates/tiforth-pipeline/Cargo.toml"

link="$adapter/source"
if [[ -L "$link" ]]; then
    if [[ "$(cd "$link" && pwd -P)" != "$source_dir" ]]; then
        printf 'Adapter is already linked to another TiForth checkout: %s\n' "$link" >&2
        exit 1
    fi
elif [[ -e "$link" ]]; then
    printf 'Adapter source path already exists: %s\n' "$link" >&2
    exit 1
else
    ln -s "$source_dir" "$link"
fi

if [[ "${2:-}" == replay ]]; then
    shift 2
    exec python3 -B "$adapter/replay.py" "$source_dir" "$@"
fi
