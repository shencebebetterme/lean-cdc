#!/bin/sh
# Turn the pinned PostgreSQL source release into a project-local installation.
set -eu
cd "$(dirname "$0")/.."
version=16.16
archive="postgresql-$version.tar.bz2"
digest=9d5cd8633043b75740d5d59749c6b7365e6aeb53c47098b1a5e80bb18f87881a
prefix="$(pwd -P)/.venv/pg"
test -x .venv/bin/python || { echo "Create .venv first" >&2; exit 1; }
if test -x "$prefix/bin/postgres" && test "$("$prefix/bin/postgres" --version)" = "postgres (PostgreSQL) $version"; then
    echo "PostgreSQL $version is already installed in $prefix"
    exit 0
fi
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
curl -fsSL --retry 3 --proto '=https' --proto-redir '=https' \
    "https://ftp.postgresql.org/pub/source/v$version/$archive" -o "$archive"
printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -
tar -xjf "$archive"
cd "postgresql-$version"
./configure --prefix="$prefix" --without-readline --without-zlib --without-icu
make -s -j4
make -s install
"$prefix/bin/postgres" --version
