# Git from a sandboxed Codex session (`sys_git`)

A linked git worktree keeps its index and refs in the main repository's `.git`
directory, outside the workspace. A sandboxed Codex session (checked with Codex
0.174) cannot write there, so it can edit files but not commit them. Widening the
sandbox is unsafe: the agent could plant a `commondir`, create paths the sandbox
masks only when they exist, or add `exec` lines to a rebase todo.

`sys_git` runs a fixed set of git actions in the runner process, outside the
Codex sandbox. The worktree is always the workspace in the server's session
record; the call cannot name another one.

## Enable it

It is off by default. Turn it on in the agent spec:

```yaml
tool_groups:
  git: true
```

This registers the tool and, in `codex-native` sessions, pre-approves it, so
calls raise no approval prompt.

Start a builder with its worktree as the session workspace:
`omni-role run --workspace <worktree>` or
`sys_session_create(..., workspace=<worktree>)` or `sys_session_send(..., workspace=<worktree>)` when creating a child. The workspace must be inside the
creating session's workspace (same git work tree) or a linked worktree of its
repository; anything else is refused before the session is created.

## Actions

| `action` | Arguments | Effect |
| --- | --- | --- |
| `commit` | `message`, and either `paths` (relative to the workspace, taken literally) or `all: true` | Stages the selection, then commits the index, including anything staged earlier. |
| `branch_create` | `name` | Creates the branch and switches to it. |
| `switch` | `name` | Switches to an existing branch. |
| `continue` | none | Continues the rebase, cherry-pick or merge in progress. |
| `abort` | none | Aborts it. |

## Hooks do not run

Git hooks are disabled on the host. Before committing, the agent must run the
checks inside its sandbox:

```sh
pre-commit run --files <changed files>
```

This is the one exception to a repository rule of "never `--no-verify`". The
pre-push hook and CI remain the backstop.

## How git is run

Hooks are off (`core.hooksPath=/dev/null`), the environment is built from
scratch, system and global config are ignored except `user.name` and
`user.email`, signing and editors are off, no transport is allowed, and each git
call has a 120 s timeout.

## What is refused

- A workspace that is not a valid linked worktree: its metadata must point back
  to it, sit under a common directory named `.git`, belong to the runner's user,
  contain no symlinks, and lie outside the workspace and temporary directories
  (`/tmp`, `/var/tmp`, `/dev/shm`, `$TMPDIR`). A main checkout is refused.
- Committing or continuing on `main` or `master` (including a rebase of either),
  and creating or switching to them.
- Committing or continuing on a detached HEAD with no operation in progress.
- Repository config with `filter.*` sections (including Git LFS), custom merge
  drivers or includes. Bare, partial-clone, promisor, alternates and per-worktree
  config setups are refused too.
- Gitlinks (submodules) and embedded repositories.
- Continuing a rebase whose todo has `exec` or another unsupported instruction.
- A commit whose selection has more than 200,000 untracked, non-ignored entries
  (a wholly untracked directory counts as one).
