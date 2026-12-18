"""Contract checks for create-story: skill delegation and tool shape."""
import unittest
from pathlib import Path
from typing import Sequence

root: Path = Path(__file__).resolve().parents[3]
skill: Path = root / ".LLMDD/skills/create-story/SKILL.md"
tool: Path = root / ".LLMDD/tools/create-story.py"
readme: Path = root / ".LLMDD/tools/README.md"

skill_text: str = skill.read_text(encoding="utf-8") if skill.is_file() else ""
tool_text: str = tool.read_text(encoding="utf-8") if tool.is_file() else ""
readme_text: str = readme.read_text(encoding="utf-8") if readme.is_file() else ""

SKILL_MARKERS: Sequence[str] = (
    "name: create-story", "@hypothesize", "validation", "GREEN_LIGHT",
    "--merge", "--into", "iteration of its story", "fixes_bugs",
    "## Phase <phase-name>: <title>", "Suggested implementation DTR coordinates",
    "### Edge cases", "--dry-run", "Stop boundary", "Book tracking (MANDATORY)",
)
TOOL_MARKERS: Sequence[str] = (
    "from __future__ import annotations", "@dataclass(slots=True, frozen=True)",
    "class Ok", "class Err", "class StoryPayload", "def parse_payload",
    "def validate_spec", "def validate_dtr", "def validate_verdict",
    "def render", "def merge_sections", "--dry-run", "--merge", "--into", "GREEN_LIGHT", "NEW:",
    "fixes_bugs", "Fixes bug(s)",
)
TOOL_FORBIDDEN: Sequence[str] = ("typing.Any", "Any]", "import any")


class CreateStoryContractTest(unittest.TestCase):
    def test_skill_markers(self) -> None:
        for marker in SKILL_MARKERS:
            with self.subTest(marker=marker):
                self.assertIn(marker, skill_text)

    def test_tool_markers(self) -> None:
        for marker in TOOL_MARKERS:
            with self.subTest(marker=marker):
                self.assertIn(marker, tool_text)

    def test_tool_python_discipline(self) -> None:
        for marker in TOOL_FORBIDDEN:
            with self.subTest(marker=marker):
                self.assertNotIn(marker, tool_text)

    def test_tool_is_in_readme_map(self) -> None:
        self.assertIn("create-story.py", readme_text)


    def test_fix_story_bug_reference(self) -> None:
        self.assertIn("fixes_bugs", skill_text)
        self.assertIn("fixes_bugs", tool_text)
        self.assertIn("Fixes bug(s)", tool_text)


if __name__ == "__main__":
    unittest.main()
