#!/usr/bin/env bash
set -euo pipefail

project_dir="${1:-orchestration}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

(cd "$project_dir" && NEWSPIPE_LAUNCHER_DIR="$work/bin" sbt -batch installLauncher >/dev/null)

launcher="$work/bin/newspipe"
jar_abs="$(cd "$project_dir" && pwd)/target/newspipe-orchestrator.jar"

test -f "$launcher"
test -x "$launcher"
grep -Fqx '#!/usr/bin/env bash' "$launcher"
grep -Fqx "exec java -jar \"$jar_abs\" \"\$@\"" "$launcher"

echo "launcher spec: PASS"
