# Repo worktree config, hooks and proposals

A repository's shared settings live in `.suite/worktree.toml`. This page covers
what Omnigent reads from a repo, the limits on session hooks, and how an agent
proposes a change that the session owner decides on.

## Repo reads

Both routes are read-only, owner-only, and take `path`, any directory inside the
repository on the host. A host that is offline or too old answers 409; a path
outside a git repository answers 400.

- `GET /v1/hosts/{id}/repo-native-hooks` lists the hooks the checked-out work
  tree holds for Claude Code, Codex and Cursor: `.claude/settings.json`,
  `.claude/settings.local.json`, `.codex/hooks.json`, `.codex/config.toml` and
  `.cursor/hooks.json`. Symlinks are not followed and files are capped at
  64 KiB. Each file reports `sha256`, `size`, `hooks`, `skipped` (non-command
  hooks) and `error`. Entries Omnigent wrote itself carry
  `omnigent_managed: true`.
- `GET /v1/hosts/{id}/repo-remote` returns the `origin` URL without credentials,
  query or fragment, plus `remote_key`, a lowercase `host/path` that is the same
  for SSH and HTTPS forms. Either is `null` when it cannot be given safely, and
  `remote_key` is also `null` for a local remote.
  `remote_key` follows the shared repository-key spec, so Suite and Omnigent
  agree on repo identity: lowercase, with no scheme, user, port or `.git`
  suffix (`git@GitHub.com:A/B.git` and `https://github.com/a/b` both give
  `github.com/a/b`). A single path segment, `..`, `%`, spaces or a non-git
  scheme give `null`. Test vectors: `tests/host/data/repo-key-vectors.json`.

`POST /v1/hosts/{id}/repo-clone` is the one write: only the user may call it
(agents and runners get 403). It takes `url` (https, ssh, git+ssh or
`git@host:path`, without credentials), an absolute `destination` that is absent
or empty, and an optional `repo_key` the URL must match. The destination must be
under the home directory (after resolving symlinks) and must not itself be a
symlink; one missing parent level is created. The host clones with its own git
credentials, never prompting, and returns `path`, `remote_url` and `remote_key`.
The clone goes into a temporary sibling directory that is renamed to the
destination on success, so a failed or timed-out clone leaves nothing behind.
Only https and ssh may be used. Over ssh the host adds `-o BatchMode=yes` to
your own `GIT_SSH_COMMAND` or `core.sshCommand` (or plain `ssh`); when
`GIT_SSH` picks the program, it is used unchanged and no option is added.
A host that is offline or too old to know the route answers 409.
Errors: 400 `invalid_clone_url`, `repo_key_mismatch`, `invalid_destination` or
`destination_not_allowed`, 409 `destination_not_empty`, 422 `clone_failed`
(including the 120 s limit).

## Session hooks

The session owner can pass `hooks` when creating a session on a host; agents and
runners get 403. `GET /v1/session-hooks/limits` returns the accepted events per
harness, which harnesses apply hooks, and the size, count and timeout caps, so a
client can check before it creates.

Only Claude native, Codex native and Cursor native apply hooks. The Claude,
Codex and Cursor SDK harnesses refuse hooks of their own family with 400. For
the Cursor SDK this is because it only reads the workspace's shared
`.cursor/hooks.json`, which every Cursor process there runs.

## Agent proposals

Agents use the `sys_worktree_config` tool (on by default; see
[tool groups](AGENT_YAML_SPEC.md#tool-groups)):

- `get` returns the shared file, the repo's hook files and the proposals made in
  this session tree. The owner's personal layer is not included.
- `propose` takes `scope` (`shared` or `personal`), an optional `branch` glob and
  `ops`: `add_hook`, `set_env`, `add_secret`, `add_policy`, `remove`,
  `set_script`.
- `status` reads one proposal by `id`.

The host and repository always come from the calling session. A proposal writes
nothing to the repository. Resolving one only records `confirmed`, `dismissed`
or `stale` (and an optional `result_sha`); the client that confirms it applies
the change.

| Route | Who |
| --- | --- |
| `GET /v1/sessions/{id}/worktree-config` | session owner or its agent |
| `POST /v1/sessions/{id}/worktree-config/proposals` | session owner or its agent |
| `GET /v1/sessions/{id}/worktree-config/proposals/{proposal_id}` | session owner or its agent |
| `GET /v1/worktree-config/proposals` | user only |
| `POST /v1/worktree-config/proposals/{proposal_id}/resolve` | owning user only |

User-only routes, and writing the shared file through the host's repo-config
`PUT`, answer agents and runners with 403 `approval_requires_user`.

**Known limit:** an agent is recognized by its request headers. A local request
without them counts as the user (single-user fallback), so this is not a
boundary against a process that calls the API directly.

A session tree may have 10 pending proposals, and the ops of one proposal are
capped at 64 KiB. Values that look like credentials (well-known token formats,
private keys, passwords in URLs) are refused without being echoed. `set_env`
with a secret-looking name accepts only an empty value or a `$VARIABLE`; use
`add_secret` with a `keychain:`, `env:` or `device:` reference.

Proposals are stored in the `worktree_config_proposals` table. Changes are
announced to the owner's session-updates stream as `worktree_config_changed`.
