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
grep -Fq -- "-jar \"$jar_abs\" \"\$@\"" "$launcher"

while IFS= read -r flag; do
  if ! grep -Fq -- "$flag" "$launcher"; then
    echo "launcher spec: missing $flag"
    exit 1
  fi
done <<'FLAGS'
--add-opens=java.base/java.lang=ALL-UNNAMED
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED
--add-opens=java.base/java.io=ALL-UNNAMED
--add-opens=java.base/java.net=ALL-UNNAMED
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED
--add-opens=java.base/java.util.regex=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED
--add-opens=java.base/sun.security.action=ALL-UNNAMED
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED
FLAGS

echo "launcher spec: PASS"
