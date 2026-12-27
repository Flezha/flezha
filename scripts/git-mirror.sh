#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Anuar Alfetahe
#
# SPDX-License-Identifier: MPL-2.0
#
# Write a directory of bare repositories named as on GitHub: this checkout,
# tagged with the version it carries, and every submodule at its checked-out
# commit. The wheels and the gems take the core at its tag, so with
# FLEZHA_GIT_MIRROR naming this directory `build-dist.sh` builds a release
# before the tag exists.
#
#   scripts/git-mirror.sh <dir>
#
# The checkout needs its whole history: git refuses to fetch from a shallow one.
set -euo pipefail

mkdir -p "$1"
mirror="$(cd "$1" && pwd)"
cd "$(dirname "${BASH_SOURCE[0]}")/.."

version="$(awk -F'"' '/^version = / { print $2; exit }' Cargo.toml)"
git clone -q --bare . "${mirror}/flezha"
git -C "${mirror}/flezha" tag -f "v${version}" "$(git rev-parse HEAD)" >/dev/null
while read -r key url; do
  path="$(git config -f .gitmodules --get "${key%.url}.path")"
  git clone -q --bare "${path}" "${mirror}/${url##*/}"
done < <(git config -f .gitmodules --get-regexp '\.url$')
