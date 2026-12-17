#!/usr/bin/env bash
# Builds the pinned upstream go-carbon oracle (v0.19.1) and the Whisper dump helper.
set -euo pipefail
commit=9a857e8fb988b2ca75d15669d789f617ab014328
root=$(cd "$(dirname "$0")/.." && pwd)
src="$root/target/oracle-src"
if [ ! -d "$src/.git" ]; then
  mkdir -p "$root/target"
  git clone -q https://github.com/go-graphite/go-carbon.git "$src"
fi
git -C "$src" checkout -q "$commit"
rm -rf "$src/cmd/bro3-whisperdump"
mkdir -p "$src/cmd"
cp -r "$root/scripts/oracle/whisperdump" "$src/cmd/bro3-whisperdump"
mkdir -p "$root/target/oracle"
(
  cd "$src"
  GOFLAGS=-mod=vendor CGO_ENABLED=0 go build -o "$root/target/oracle/go-carbon" .
  GOFLAGS=-mod=vendor CGO_ENABLED=0 go build -o "$root/target/oracle/whisperdump" ./cmd/bro3-whisperdump
)
echo "$root/target/oracle/go-carbon"
echo "$root/target/oracle/whisperdump"
