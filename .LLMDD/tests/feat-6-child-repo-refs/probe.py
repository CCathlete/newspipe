"""Baseline probes for the next-spec-id child-repo ref fix (feat-6 phase)."""
import json
import subprocess
import sys
from pathlib import Path

root: Path = Path(__file__).resolve().parents[3]
tool: Path = root / ".LLMDD/tools/next-spec-id.py"
test: Path = root / ".LLMDD/tools/test_next_spec_id.py"
child_git: Path = root / ".LLMDD/.git"
parent_git: Path = root / ".git"
validator: Path = root / ".LLMDD/tools/validate-steps.py"

tool_text: str = tool.read_text(encoding="utf-8") if tool.is_file() else ""
test_text: str = test.read_text(encoding="utf-8") if test.is_file() else ""


def refs(repo: Path) -> str:
    done: subprocess.CompletedProcess[str] = subprocess.run(
        ["git", "-C", str(repo), "for-each-ref", "--format=%(refname)", "refs/heads", "refs/remotes"],
        capture_output=True, text=True, check=False,
    )
    return done.stdout if done.returncode == 0 else ""


checks: dict[str, tuple[bool, str]] = {
    "1": (child_git.exists(), ".LLMDD is its own git repository (child .git present)"),
    "2": (parent_git.exists(), "parent repo exists alongside the child repo"),
    "3": ("def repo_root()" in tool_text and "parent.parent.parent" in tool_text,
          "current root walker resolves two parents above .LLMDD/tools, i.e. the parent repo"),
    "4": ("git_root" not in tool_text and "git_prefix" not in tool_text and "make_repo" not in tool_text,
          "current tool has no child-aware git root or prefix"),
    "5": (bool(refs(child_git.parent)) and refs(child_git.parent) != refs(root),
          "child and parent ref sets differ, so repo selection changes the allocated serial"),
    "6": ("def allocate(" in test_text and "/tmp/opencode" in test_text,
          "test harness can host a throwaway child-repo fixture"),
    "7": ("make_child_fixture" not in test_text,
          "test suite has no child-repo fixture yet"),
    "8": (validator.is_file() and "IMPLEMENTATION_STEPS" in validator.read_text(encoding="utf-8"),
          "dummy-proof CU gate is available for the fix batch"),
}

if __name__ == "__main__":
    key: str = sys.argv[1]
    passed: bool
    detail: str
    passed, detail = checks[key]
    print(json.dumps({"passed": passed, "detail": detail}))
