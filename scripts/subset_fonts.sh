#!/usr/bin/env bash
# Cuts the official Inter and JetBrains Mono woff2 files down to the characters the UI uses (ADR 0029, part 2.0b1).
# Dev machine only: needs pyftsubset from fonttools 4.69.1 with brotli 1.2.1, installed in a dev-only venv
# (owner approval, 4 Dec 2026), never on the server.
#
# Usage: scripts/subset_fonts.sh <dir with Inter-Regular.woff2, Inter-SemiBold.woff2, JetBrainsMono-Regular.woff2> <out dir>
# The inputs are the files from the official releases listed in web/static/vendor/SOURCES.md.
set -euo pipefail

src=${1:?source directory}
out=${2:?output directory}
pyftsubset=${PYFTSUBSET:-$HOME/.local/share/isp-dev/venv/bin/pyftsubset}

# Basic Latin and Latin-1, the Latin Extended-A letters of common European names, general punctuation (dashes,
# quotes, ellipsis, bullet), superscripts, the euro and trade marks, arrows, the minus and division signs, the
# up and down triangles used in KPI deltas, and the replacement character.
# Urdu (owner, 4 Dec 2026: right-to-left later) needs an Arabic-script font; it is a separate file, not a wider
# subset of these two.
unicodes="U+0000-00FF,U+0100-017F,U+0192,U+02C6,U+02DA,U+02DC,U+2000-206F,U+2070-209F,U+20AC,U+2122,U+2190-2199,\
U+2212,U+2215,U+2219,U+25B2,U+25BC,U+FEFF,U+FFFD"

for font in Inter-Regular Inter-SemiBold JetBrainsMono-Regular; do
  "$pyftsubset" "$src/$font.woff2" \
    --unicodes="$unicodes" \
    --layout-features='*' \
    --flavor=woff2 \
    --no-hinting \
    --desubroutinize \
    --output-file="$out/$font.woff2"
done
