# Git instructions

## Child repo: pull before every commit

`.LLMDD/` is its own child git repo. Every commit in the child repo MUST be
preceded by a pull whenever the child repo has a remote:

```sh
if git -C .LLMDD remote | grep -q .; then git -C .LLMDD pull --rebase; fi
git -C .LLMDD add <paths>
git -C .LLMDD commit -m "<message>"
```

- Pull first so the child repo is always in sync with its remote.
- No remote (`git -C .LLMDD remote` prints nothing) → skip the pull and
  commit.
- Never commit `.LLMDD` artifacts in the parent repo.
- Never push from any repo — the Designer pushes.

## Push protocol: never recurse into .LLMDD from the parent

`.LLMDD` has exactly one branch, `main`. A parent push that recurses into
submodules — via `--recurse-submodules=on-demand`, `push.recurseSubmodules`,
or `submodule.recurse=true` — tries to push the submodule's `main` to a branch
named after the parent branch being pushed and fails with
`fatal: src refspec '<parent-branch>' must name a ref`.

The Designer therefore pushes the parent with recursion explicitly disabled:

```sh
git push --no-recurse-submodules <remote> <branch>
```

`--no-recurse-submodules` overrides `push.recurseSubmodules` and
`submodule.recurse=true`, so this form is safe regardless of local config.
Push `.LLMDD` separately, only to its single branch, when it has a remote:

```sh
if git -C .LLMDD remote | grep -q .; then git -C .LLMDD push origin main; fi
```

Agents never push — the global pre-push hook blocks them; this rule is for
the Designer's interactive push.
