#!/usr/bin/env bash
# Rebuild the newspipe orchestrator from source.
#
# The orchestrator assembly resolves the pipeline and plugin packages from the
# local ivy repository as published SNAPSHOT artifacts, so a plain `sbt
# assembly` can embed stale pipeline code. Publish every consumed module first.
# --check prints the ordered commands without running them.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
action="${1:-build}"

modules=(
  plugins/runtime-contract
  plugins/queue
  plugins/spark-runtime
  plugins/logger
  pipelines/bronze/between_layers/ingestion
  pipelines/bronze/inner_layer/identity_grouping
  pipelines/bronze/between_layers/to_silver
  pipelines/gold/inner_layer/enrichment
)

for module in "${modules[@]}"; do
  if [[ "$action" == "--check" ]]; then
    echo "(cd $module && sbt -batch publishLocal)"
  else
    (cd "$root/$module" && sbt -batch publishLocal)
  fi
done

if [[ "$action" == "--check" ]]; then
  echo "(cd orchestration && sbt -batch assembly)"
else
  (cd "$root/orchestration" && sbt -batch assembly)
fi
