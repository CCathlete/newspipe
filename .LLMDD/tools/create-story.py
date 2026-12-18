"""Append or merge validated story phases in a feature spec.

Append mode validates a JSON story payload, DTR coordinates and a
GREEN_LIGHT verdict, then appends one phase section to the spec.
Merge mode collapses accidentally separate phase sections into one
target phase, deduplicates moved rows and records the reason.
A fix is an iteration of its story: record it in the existing phase
section instead of creating a parallel fix phase.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Generic, Literal, Sequence, TypeAlias, TypeVar

T = TypeVar("T")
E = TypeVar("E")

Status: TypeAlias = Literal["Proposed", "In Progress", "Implemented"]

PHASE_HEADING_RE: re.Pattern[str] = re.compile(
    r"^## Phase ([a-z0-9]+(?:-[a-z0-9]+)*)(?:\s*(?::|—|–|-)\s*.*)?$"
)
KEBAB_RE: re.Pattern[str] = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
FEATURE_STEM_RE: re.Pattern[str] = re.compile(
    r"(?:feat-(?:\d+-)?[a-z0-9]+(?:-[a-z0-9]+)*"
    r"|bugfix-feature-(?:\d+-)?[a-z0-9]+(?:-[a-z0-9]+)*)"
)


@dataclass(slots=True, frozen=True)
class Ok(Generic[T]):
    value: T


@dataclass(slots=True, frozen=True)
class Err(Generic[E]):
    error: E


@dataclass(slots=True, frozen=True)
class UserStory:
    role: str
    capability: str
    benefit: str


@dataclass(slots=True, frozen=True)
class StoryPayload:
    phase: str
    title: str
    status: Status
    user_story: UserStory
    synopsis: str
    dtr_coordinates: Sequence[str]
    acceptance_criteria: Sequence[str]
    tests: Sequence[str]
    edge_cases: Sequence[str]
    fixes_bugs: Sequence[str] = ()


def as_str(value: object, field: str) -> Ok[str] | Err[str]:
    if isinstance(value, str) and value.strip():
        return Ok(value.strip())
    return Err(f"{field} must be a non-empty string")


def as_str_tuple(value: object, field: str) -> Ok[Sequence[str]] | Err[str]:
    if isinstance(value, list) and value and all(
        isinstance(item, str) and item.strip() for item in value
    ):
        return Ok(tuple(item.strip() for item in value))
    return Err(f"{field} must be a non-empty list of non-empty strings")


def as_optional_str_tuple(value: object, field: str) -> Ok[Sequence[str]] | Err[str]:
    if value is None:
        return Ok(())
    return as_str_tuple(value, field)


def as_status(value: object) -> Ok[Status] | Err[str]:
    if value in ("Proposed", "In Progress", "Implemented"):
        return Ok(value)
    return Err("status must be Proposed, In Progress or Implemented")


def read_text(path: Path) -> Ok[str] | Err[str]:
    if not path.is_file():
        return Err(f"file not found: {path}")
    try:
        text: str = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        return Err(f"cannot read {path}: {exc}")
    return Ok(text)


def extract_phase_id(heading_line: str) -> str | None:
    match: re.Match[str] | None = PHASE_HEADING_RE.match(heading_line.strip())
    if match is None:
        return None
    phase: str = match.group(1)
    return phase


def is_kebab_phase(value: str) -> bool:
    return KEBAB_RE.fullmatch(value) is not None


def parse_payload(path: Path) -> Ok[StoryPayload] | Err[str]:
    if not path.is_file():
        return Err(f"story payload not found: {path}")
    text_result: Ok[str] | Err[str] = read_text(path)
    if isinstance(text_result, Err):
        return text_result
    raw_text: str = text_result.value
    try:
        decoded: object = json.loads(raw_text)
    except ValueError as exc:
        return Err(f"story payload is not valid JSON: {exc}")
    if not isinstance(decoded, dict):
        return Err("story payload must be a JSON object")
    phase_result: Ok[str] | Err[str] = as_str(decoded.get("phase"), "phase")
    if isinstance(phase_result, Err):
        return phase_result
    title_result: Ok[str] | Err[str] = as_str(decoded.get("title"), "title")
    if isinstance(title_result, Err):
        return title_result
    status_result: Ok[Status] | Err[str] = as_status(decoded.get("status"))
    if isinstance(status_result, Err):
        return status_result
    story_raw: object = decoded.get("user_story")
    if not isinstance(story_raw, dict):
        return Err("user_story must be an object")
    role_result: Ok[str] | Err[str] = as_str(story_raw.get("role"), "user_story.role")
    if isinstance(role_result, Err):
        return role_result
    capability_result: Ok[str] | Err[str] = as_str(story_raw.get("capability"), "user_story.capability")
    if isinstance(capability_result, Err):
        return capability_result
    benefit_result: Ok[str] | Err[str] = as_str(story_raw.get("benefit"), "user_story.benefit")
    if isinstance(benefit_result, Err):
        return benefit_result
    synopsis_result: Ok[str] | Err[str] = as_str(decoded.get("synopsis"), "synopsis")
    if isinstance(synopsis_result, Err):
        return synopsis_result
    fixes_result: Ok[Sequence[str]] | Err[str] = as_optional_str_tuple(
        decoded.get("fixes_bugs"), "fixes_bugs")
    if isinstance(fixes_result, Err):
        return fixes_result
    coords_result: Ok[Sequence[str]] | Err[str] = as_str_tuple(decoded.get("dtr_coordinates"), "dtr_coordinates")
    if isinstance(coords_result, Err):
        return coords_result
    criteria_result: Ok[Sequence[str]] | Err[str] = as_str_tuple(decoded.get("acceptance_criteria"), "acceptance_criteria")
    if isinstance(criteria_result, Err):
        return criteria_result
    tests_result: Ok[Sequence[str]] | Err[str] = as_str_tuple(decoded.get("tests"), "tests")
    if isinstance(tests_result, Err):
        return tests_result
    edges_result: Ok[Sequence[str]] | Err[str] = as_str_tuple(decoded.get("edge_cases"), "edge_cases")
    if isinstance(edges_result, Err):
        return edges_result
    if not is_kebab_phase(phase_result.value):
        return Err("phase must be kebab-case")
    return Ok(StoryPayload(
        phase=phase_result.value,
        title=title_result.value,
        status=status_result.value,
        user_story=UserStory(
            role=role_result.value,
            capability=capability_result.value,
            benefit=benefit_result.value,
        ),
        synopsis=synopsis_result.value,
        fixes_bugs=fixes_result.value,
        dtr_coordinates=coords_result.value,
        acceptance_criteria=criteria_result.value,
        tests=tests_result.value,
        edge_cases=edges_result.value,
    ))


def spec_in_features_dir(path: Path) -> bool:
    resolved_parent: Path = path.resolve().parent
    parts: tuple[str, ...] = resolved_parent.parts
    suffix: tuple[str, ...] = ("spec-driven", "features")
    return len(parts) >= len(suffix) and parts[-len(suffix):] == suffix


def validate_spec(path: Path, phase: str) -> Ok[str] | Err[str]:
    features_dir: Path = Path(".LLMDD/spec-driven/features")
    if not spec_in_features_dir(path):
        return Err(f"spec must live in {features_dir}")
    text_result: Ok[str] | Err[str] = read_text(path)
    if isinstance(text_result, Err):
        return text_result
    text: str = text_result.value
    lines: list[str] = text.splitlines()
    first_line: str = lines[0] if lines else ""
    stem: str = path.stem
    if FEATURE_STEM_RE.fullmatch(stem) is None:
        return Err(f"spec filename is not a feature id: {stem}")
    if not first_line.startswith("# "):
        return Err("spec header id does not match filename")
    header_body: str = first_line[2:].strip()
    header_match: re.Match[str] | None = re.match(
        r"([a-z0-9]+(?:-[a-z0-9]+)*)", header_body
    )
    if header_match is None:
        return Err("spec header id does not match filename")
    header_id: str = header_match.group(1)
    if header_id != stem and not stem.startswith(f"{header_id}-"):
        return Err("spec header id does not match filename")
    existing_phases: list[str] = []
    for line in lines:
        found_phase: str | None = extract_phase_id(line)
        if found_phase is not None:
            existing_phases.append(found_phase)
    if phase in existing_phases or f"## Phase {phase}:" in text:
        return Err(f"phase already exists: {phase}")
    return Ok(stem)


def load_dtr_keys(path: Path) -> Ok[frozenset[str]] | Err[str]:
    if not path.is_file():
        return Err(f"DTR not found: {path}")
    text_result: Ok[str] | Err[str] = read_text(path)
    if isinstance(text_result, Err):
        return text_result
    text: str = text_result.value
    key_tokens: frozenset[str] = frozenset(
        line.split("=", 1)[0].strip() for line in text.splitlines() if "=" in line
    )
    full_lines: frozenset[str] = frozenset(text.splitlines())
    keys: frozenset[str] = key_tokens | full_lines
    if "META.GENERATOR=dtr-builder" not in text:
        return Err("DTR lacks META.GENERATOR=dtr-builder")
    for section in ("FILE.", "CODEX.", "TYPE."):
        if not any(key.startswith(section) for key in keys):
            return Err(f"DTR lacks {section} entries")
    return Ok(keys)


def validate_dtr(path: Path, coordinates: Sequence[str]) -> Ok[Sequence[str]] | Err[str]:
    keys_result: Ok[frozenset[str]] | Err[str] = load_dtr_keys(path)
    if isinstance(keys_result, Err):
        return keys_result
    keys: frozenset[str] = keys_result.value
    rendered: list[str] = []
    for coordinate in coordinates:
        creation: bool = coordinate.startswith("NEW:")
        key: str = coordinate[4:] if creation else coordinate
        if creation and not key:
            return Err("NEW coordinate must name an absent DTR key")
        if creation and key in keys:
            return Err(f"NEW coordinate already exists in DTR: {key}")
        if not creation and key not in keys:
            return Err(f"coordinate absent from DTR (use NEW:): {key}")
        label: str = "creation coordinate, absent from baseline" if creation else "existing coordinate"
        rendered.append(f"- `{coordinate}` — {label}")
    return Ok(tuple(rendered))


def validate_verdict(path: Path) -> Ok[str] | Err[str]:
    if not path.is_file():
        return Err(f"verdict not found: {path}")
    text_result: Ok[str] | Err[str] = read_text(path)
    if isinstance(text_result, Err):
        return text_result
    text: str = text_result.value
    for line in text.splitlines():
        if line.startswith("GREEN_LIGHT"):
            return Ok(line)
    return Err(f"no GREEN_LIGHT verdict in {path}")


def render(payload: StoryPayload, coordinates: Sequence[str], verdict: str) -> str:
    criteria: str = "\n".join(
        f"{index}. {item}" for index, item in enumerate(payload.acceptance_criteria, 1)
    )
    tests: str = "\n".join(f"- {item}" for item in payload.tests)
    edges: str = "\n".join(f"- {item}" for item in payload.edge_cases)
    coord_lines: str = "\n".join(coordinates)
    fixes_line: str = ""
    if payload.fixes_bugs:
        fixes_line = "Fixes bug(s): " + ", ".join(payload.fixes_bugs) + "\n\n"
    return (
        f"\n## Phase {payload.phase}: {payload.title}\n\n"
        f"- Status: {payload.status}\n"
        f"- Phase ID: {payload.phase}\n\n"
        f"### User story\n\n"
        f"As a {payload.user_story.role}, I want {payload.user_story.capability}, "
        f"so that {payload.user_story.benefit}.\n\n"
        f"### Synopsis\n\n"
        f"{payload.synopsis}\n\n"
        f"Validated by `{verdict}`.\n\n"
        f"{fixes_line}"
        f"Suggested implementation DTR coordinates:\n{coord_lines}\n\n"
        f"### Acceptance criteria\n\n{criteria}\n\n"
        f"### Tests\n\n{tests}\n\n"
        f"### Edge cases\n\n{edges}\n"
    )


def render_section(payload: StoryPayload, coordinates: Sequence[str], verdict: str) -> str:
    section: str = render(payload, coordinates, verdict)
    return section


def normalize_row(line: str) -> str:
    stripped: str = line.strip()
    without_number: str = re.sub(r"^\d+[.)]\s+", "", stripped)
    without_bullet: str = re.sub(r"^[-*+]\s+", "", without_number)
    return without_bullet.strip()


def canonical_subsection(heading: str) -> str | None:
    normalized: str = re.sub(r"\s+", " ", heading.strip().lower()).rstrip(":").strip()
    if normalized.startswith("acceptance"):
        return "acceptance criteria"
    if normalized.startswith("test"):
        return "tests"
    if normalized.startswith("edge case"):
        return "edge cases"
    if "note" in normalized:
        return "notes"
    return None


def subsection_title(canonical: str) -> str:
    titles: dict[str, str] = {
        "acceptance criteria": "Acceptance criteria",
        "tests": "Tests",
        "edge cases": "Edge cases",
        "notes": "Notes",
    }
    title: str = titles.get(canonical, canonical.title())
    return title


def movable_rows_from_section(section_lines: Sequence[str]) -> list[tuple[str, str]]:
    rows: list[tuple[str, str]] = []
    current: str = "notes"
    in_preamble: bool = True
    for raw_line in section_lines[1:]:
        stripped: str = raw_line.strip()
        if stripped.startswith("### "):
            in_preamble = False
            heading_text: str = stripped[4:].strip()
            canonical: str | None = canonical_subsection(heading_text)
            current = canonical if canonical is not None else ""
            continue
        if not stripped:
            continue
        if in_preamble:
            lowered: str = stripped.lower()
            if (
                lowered.startswith("- status:")
                or lowered.startswith("status:")
                or lowered.startswith("- phase id:")
                or lowered.startswith("phase id:")
            ):
                continue
        if current == "":
            continue
        rows.append((current, stripped))
    return rows


def insert_row(lines: list[str], canonical: str, row: str) -> None:
    start: int = -1
    end: int = len(lines)
    index: int = 0
    while index < len(lines):
        stripped_heading: str = lines[index].strip()
        if stripped_heading.startswith("### "):
            heading_canonical: str | None = canonical_subsection(stripped_heading[4:].strip())
            if heading_canonical == canonical and start == -1:
                start = index + 1
                end = len(lines)
            elif start != -1:
                end = index
                break
        elif stripped_heading.startswith("## ") and start != -1:
            end = index
            break
        index += 1
    if start == -1:
        if lines and lines[-1].strip() != "":
            lines.append("")
        title: str = subsection_title(canonical)
        lines.append(f"### {title}")
        lines.append(row)
        return
    insert_at: int = end
    while insert_at > start and lines[insert_at - 1].strip() == "":
        insert_at -= 1
    lines.insert(insert_at, row)


def merge_sections(
    text: str,
    sources: Sequence[str],
    target: str,
    reason: str,
) -> Ok[str] | Err[str]:
    reason_text: str = reason.strip()
    if not reason_text:
        return Err("merge reason must be a non-empty string")
    target_phase: str = target.strip()
    if not is_kebab_phase(target_phase):
        return Err("target phase must be kebab-case")
    sources_tuple: tuple[str, ...] = tuple(source.strip() for source in sources)
    if not sources_tuple or any(not is_kebab_phase(source) for source in sources_tuple):
        return Err("merge sources must be non-empty kebab-case phase ids")
    seen_sources: set[str] = set()
    for source in sources_tuple:
        if source in seen_sources:
            return Err(f"duplicate merge source phase: {source}")
        seen_sources.add(source)
    if target_phase in seen_sources:
        return Err("merge source must differ from target phase: duplicate target/source")
    lines: list[str] = text.splitlines()
    level2_indices: list[int] = [
        index
        for index, line in enumerate(lines)
        if line.strip().startswith("## ") and not line.strip().startswith("### ")
    ]
    phase_spans: dict[str, tuple[int, int]] = {}
    segment_index: int = 0
    while segment_index < len(level2_indices):
        seg_start: int = level2_indices[segment_index]
        seg_end: int = (
            level2_indices[segment_index + 1]
            if segment_index + 1 < len(level2_indices)
            else len(lines)
        )
        seg_phase: str | None = extract_phase_id(lines[seg_start])
        if seg_phase is not None:
            if seg_phase in phase_spans:
                return Err(f"duplicate phase section: {seg_phase}")
            phase_spans[seg_phase] = (seg_start, seg_end)
        segment_index += 1
    target_span: tuple[int, int] | None = phase_spans.get(target_phase)
    if target_span is None:
        return Err(f"target phase not found: {target_phase}")
    movable_rows: list[tuple[str, str]] = []
    for source in sources_tuple:
        source_span: tuple[int, int] | None = phase_spans.get(source)
        if source_span is None:
            return Err(f"source phase not found: {source}")
        source_lines: list[str] = lines[source_span[0]:source_span[1]]
        if len(source_lines) <= 1:
            return Err(f"malformed phase section: {source}")
        movable_rows.extend(movable_rows_from_section(source_lines))
    new_target_lines: list[str] = list(lines[target_span[0]:target_span[1]])
    existing_rows: set[str] = {
        normalize_row(line) for line in new_target_lines if line.strip()
    }
    for canonical, row in movable_rows:
        normalized_row: str = normalize_row(row)
        if not normalized_row or normalized_row in existing_rows:
            continue
        insert_row(new_target_lines, canonical, row)
        existing_rows.add(normalized_row)
    if new_target_lines and new_target_lines[-1].strip() != "":
        new_target_lines.append("")
    source_list: str = ", ".join(f"`{source}`" for source in sources_tuple)
    new_target_lines.append("### Merge note")
    new_target_lines.append("")
    new_target_lines.append(f"Merged phase(s) {source_list} into `{target_phase}`: {reason_text}")
    output_lines: list[str] = []
    first_heading: int = level2_indices[0] if level2_indices else len(lines)
    output_lines.extend(lines[:first_heading])
    segment_index = 0
    while segment_index < len(level2_indices):
        seg_start = level2_indices[segment_index]
        seg_end = (
            level2_indices[segment_index + 1]
            if segment_index + 1 < len(level2_indices)
            else len(lines)
        )
        seg_phase = extract_phase_id(lines[seg_start])
        if seg_phase is not None and seg_phase in seen_sources:
            segment_index += 1
            continue
        if seg_phase == target_phase:
            output_lines.extend(new_target_lines)
        else:
            output_lines.extend(lines[seg_start:seg_end])
        segment_index += 1
    joined: str = "\n".join(output_lines)
    result_text: str = joined.rstrip("\n") + "\n"
    return Ok(result_text)


def run_merge(
    spec: Path,
    sources: Sequence[str],
    target: str,
    reason: str,
    dry_run: bool,
) -> int:
    if not spec.is_file():
        print(f"spec not found: {spec}", file=sys.stderr)
        return 1
    text_result: Ok[str] | Err[str] = read_text(spec)
    if isinstance(text_result, Err):
        print(text_result.error, file=sys.stderr)
        return 1
    original_text: str = text_result.value
    merged_result: Ok[str] | Err[str] = merge_sections(original_text, sources, target, reason)
    if isinstance(merged_result, Err):
        print(merged_result.error, file=sys.stderr)
        return 1
    merged_text: str = merged_result.value
    if dry_run:
        sys.stdout.write(merged_text)
        if not merged_text.endswith("\n"):
            sys.stdout.write("\n")
        return 0
    try:
        spec.write_text(merged_text, encoding="utf-8")
    except OSError as exc:
        print(f"cannot write spec {spec}: {exc}", file=sys.stderr)
        return 1
    source_list: str = ", ".join(sources)
    print(f"merged phase(s) {source_list} into {target} in {spec}")
    return 0


def main() -> int:
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Append a validated user-story phase to a feature spec (append mode), or merge phases (merge mode)."
    )
    parser.add_argument("--spec", required=True, type=Path)
    parser.add_argument("--story", required=False, default=None, type=Path)
    parser.add_argument("--dtr", required=False, default=None, type=Path)
    parser.add_argument("--verdict", required=False, default=None, type=Path)
    parser.add_argument("--merge", required=False, default=None, type=str, help="comma-separated source phase ids (merge mode)")
    parser.add_argument("--into", required=False, default=None, type=str, help="target phase id (merge mode)")
    parser.add_argument("--reason", required=False, default=None, type=str, help="merge reason recorded in the merge note (merge mode)")
    parser.add_argument("--dry-run", action="store_true")
    args: argparse.Namespace = parser.parse_args()
    spec_path: Path = args.spec
    merge_raw: str | None = args.merge
    into_raw: str | None = args.into
    reason_raw: str | None = args.reason
    if merge_raw is not None or into_raw is not None or reason_raw is not None:
        if merge_raw is None or into_raw is None or reason_raw is None:
            parser.error("merge mode requires --merge, --into and --reason")
        if args.story is not None or args.dtr is not None or args.verdict is not None:
            parser.error("--merge cannot be combined with --story, --dtr or --verdict")
        sources: tuple[str, ...] = tuple(
            part.strip() for part in merge_raw.split(",") if part.strip()
        )
        target_phase: str = into_raw.strip()
        reason_text: str = reason_raw.strip()
        if not sources or not target_phase or not reason_text:
            parser.error("--merge, --into and --reason must be non-empty")
        return run_merge(spec_path, sources, target_phase, reason_text, bool(args.dry_run))
    story_path: Path | None = args.story
    dtr_path: Path | None = args.dtr
    verdict_path: Path | None = args.verdict
    if story_path is None or dtr_path is None or verdict_path is None:
        parser.error("append mode requires --story, --dtr and --verdict")
    if not spec_path.is_file():
        print(f"spec not found: {spec_path}", file=sys.stderr)
        return 1
    payload_result: Ok[StoryPayload] | Err[str] = parse_payload(story_path)
    if isinstance(payload_result, Err):
        print(payload_result.error, file=sys.stderr)
        return 1
    payload: StoryPayload = payload_result.value
    spec_result: Ok[str] | Err[str] = validate_spec(spec_path, payload.phase)
    if isinstance(spec_result, Err):
        print(spec_result.error, file=sys.stderr)
        return 1
    coordinate_result: Ok[Sequence[str]] | Err[str] = validate_dtr(dtr_path, payload.dtr_coordinates)
    if isinstance(coordinate_result, Err):
        print(coordinate_result.error, file=sys.stderr)
        return 1
    verdict_result: Ok[str] | Err[str] = validate_verdict(verdict_path)
    if isinstance(verdict_result, Err):
        print(verdict_result.error, file=sys.stderr)
        return 1
    section: str = render_section(payload, coordinate_result.value, verdict_result.value)
    if args.dry_run:
        print(section)
        return 0
    try:
        with spec_path.open("a", encoding="utf-8") as handle:
            handle.write(section)
    except OSError as exc:
        print(f"cannot write spec {spec_path}: {exc}", file=sys.stderr)
        return 1
    print(f"appended Phase {payload.phase} to {spec_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
