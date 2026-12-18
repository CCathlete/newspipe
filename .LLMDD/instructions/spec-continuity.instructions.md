# Spec continuity

- Unless the Designer explicitly requests it, do not open a new feature spec, bug spec, or user-story phase section.
- Default: continue on the existing user story/phase and update that same spec section until it is implemented.
- A fix is an iteration of its story, not a new story. Record the fix by updating the same story/phase section (status, acceptance/tests, edge cases, notes, commit links).
- "Update the same section" means record status, test results (Passed/Failed with evidence), edge-case handling, notes, and commit links in place; do not fork a parallel story.
- A new spec or phase is allowed only when the Designer explicitly asks for it in the current conversation.
- When in doubt, ask the Designer before creating any new spec artifact.
- A bug keeps its own bug specfile and remains a child of the user story/phase where it was discovered; record that parent feature id and phase in the bug file. Once linked, record the Bug work item key/URL in the bug specfile.
- A fix is a user-story phase section inside the same feature specfile as the story where the bug was discovered, never a bugfix-feature specfile. The fix phase lists the bug id(s) it fixes; linkage flows fix -> bugs only.
