#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "$0")" && pwd)"
tool_dir="$project_dir/.tools"
mkdir -p "$tool_dir"
if [[ -x /opt/homebrew/opt/bison/bin/bison ]]; then
    export PATH="/opt/homebrew/opt/bison/bin:$PATH"
fi

if [[ ! -x "$tool_dir/pg18/bin/postgres" ]]; then
    build_dir="$(mktemp -d "$tool_dir/pg-build.XXXXXX")"
    (
        cd "$build_dir"
        curl -fsSL --retry 2 -O https://ftp.postgresql.org/pub/source/v18.7/postgresql-18.7.tar.bz2
        printf '%s  %s\n' 441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd \
            postgresql-18.7.tar.bz2 | shasum -a 256 -c -
        tar -xjf postgresql-18.7.tar.bz2
        cd postgresql-18.7
        ./configure --prefix="$tool_dir/pg18" --without-icu --without-readline > ../configure.log 2>&1
        make -j8 -s > ../build.log 2>&1
        make -s install > ../install.log 2>&1
        make -s -C contrib/pageinspect install >> ../install.log 2>&1
        make -s -C contrib/pg_walinspect install >> ../install.log 2>&1
    )
fi

if [[ ! -d "$tool_dir/apache-geode-2.0.3/lib" ]]; then
    (
        cd "$tool_dir"
        curl -fsSL --retry 2 -O https://archive.apache.org/dist/geode/2.0.3/apache-geode-2.0.3.tgz
        printf '%s  %s\n' 23dd1cbf5c6ed49909a596f0b49c0ec73f6f3c7e6fec20c07d32af3543684825 \
            apache-geode-2.0.3.tgz | shasum -a 256 -c -
        tar -xzf apache-geode-2.0.3.tgz
    )
fi

cd "$project_dir"
if [[ ! -x .venv/bin/python ]]; then
    uv venv --python 3.11 .venv
fi
uv pip install --python .venv/bin/python -r requirements.txt
"$tool_dir/pg18/bin/postgres" --version
java -version
