#!/usr/bin/env bash
set -euo pipefail

runtime_roots=(pipelines/ingestion/src/main pipelines/enrichment/src/main conf plugins orchestration/src/main scripts/newspipe)

if grep -RIn -i 'kafka' "${runtime_roots[@]}"; then
  echo "FAIL: a Kafka reference remains in the runtime path"
  exit 1
fi

if grep -q 'newspipe-enrichment' pipelines/ingestion/build.sbt; then
  echo "FAIL: ingestion depends on enrichment"
  exit 1
fi

if grep -q 'newspipe-ingestion' pipelines/enrichment/build.sbt; then
  echo "FAIL: enrichment depends on ingestion"
  exit 1
fi

children="$(grep -c 'start_new_session=True' scripts/newspipe)"
if [ "$children" -ne 1 ]; then
  echo "FAIL: the launcher must start exactly one child"
  exit 1
fi

builders="$(grep -Rl 'SparkSession.builder' plugins/*/src/main orchestration/src/main pipelines/*/src/main | wc -l)"
if [ "$builders" -ne 1 ]; then
  echo "FAIL: exactly one SparkSession builder must exist"
  exit 1
fi

echo "PASS: feat-18 static checks"
