#!/usr/bin/env bash
# The full check: every row of the `@clean` group in scripts/gate_rows.py (the
# list CI selects from), run by scripts/run_gates.py four at a time. It covers
# compiles with warnings as errors, the core suite, the `:system` tier, most of the
# `:multi_node` tier, the Rust crates, every SDK, the plugins and the repo's
# gates. A row is PASS, FAIL, NOISY (green but with stray warnings or log
# lines) or NO ANSWER. The run is stopped at ten minutes and fails: a row
# belongs here only if a change can break what no other row checks, and what the
# nightly or an SDK's own workflow already runs stays out.
#
#   scripts/test-full.sh          run it; logs land in storage/test-runs/<time>/
#   TEST_JOBS=2 scripts/test-full.sh  fewer rows at once, on a machine busy with other work
#   TEST_WALL=1200 scripts/test-full.sh  a later stop, on a slower machine
#   scripts/test-full.sh --list   print every row and its command, run nothing
#
# Each row's output is <logs>/<row>.log and the verdicts are <logs>/summary.txt.
# One row again: python3 scripts/run_gates.py --run <row>
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" = "--list" ]; then
  exec python3 scripts/run_gates.py --list @clean
fi

logs="storage/test-runs/$(date +%Y%m%d-%H%M%S)"
echo "logs: $logs"
exec nice -n 15 python3 scripts/run_gates.py --logs "$logs" --jobs "${TEST_JOBS:-4}" --wall "${TEST_WALL:-600}" --run @clean
