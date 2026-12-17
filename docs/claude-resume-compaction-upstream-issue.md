# Upstream Issue Draft: Claude Code `--resume` Context Gauge Jumps to 88–94% and Immediately Compacts

## Summary

Resuming a long Claude Code session whose JSONL transcript contains multiple
`compact_boundary` records causes the context gauge to jump to **88–94%** and
trigger an immediate compaction, even when the live post-boundary history is
small (~456 KB of JSONL records; `compactMetadata.postTokens` = 17,275; next
turn input tokens = 62,472).

## Observed Numbers

- **Transcript size**: 9.4 MB, 4,086 JSONL lines, 4 `compact_boundary` records.
- **Last `compact_boundary`**: line 4,024, reporting `postTokens: 17275`.
- **Records after last `compact_boundary`**: ~456 KB total (62 lines).
  - Largest post-boundary records:
    - `prompt_snapshot` attachment: 127 KB (system prompt + tool definitions)
    - `api-request-shape`: 86 KB
    - System reminder listing 221 deferred MCP tool names: 45 KB
    - Instructions attachment (`CLAUDE.md` + memory): 32 KB
- **Next turn actual API input tokens**: 62,472 tokens.
- **Reported context gauge on `--resume`**: 88–94%, immediately followed by an
  auto-compaction.

## Ownership Breakdown

1. **Claude Code (upstream)**:
   - On `--resume`, the context gauge reports 88–94% and triggers compaction
     despite `postTokens` being 17,275 and the next turn using 62,472 input
     tokens. This gap between actual live token usage and the resume gauge is in
     Claude Code's resume/gauge calculation path.
2. **Omnigent (fixed in `omnigent/harnesses/claude_native/main.py`)**:
   - Forking a session via `_clone_claude_transcript` previously byte-copied the
     entire 9.4 MB JSONL file into the clone's project directory. It now trims
     cloned transcripts to the latest `compact_boundary` when a valid
     `isCompactSummary` record exists for that boundary, preserving any
     pre-boundary records referenced by `compactMetadata.preservedMessages` or
     `compactMetadata.preservedSegment` (and clearing `parentUuid` on preserved
     pre-boundary records whose parent was dropped, matching cold
     reconstruction). When `compactMetadata` is missing/malformed, the boundary
     has no valid compaction summary or anchor, or a post-boundary record has a
     dangling reference, cloning falls back to a full copy.
   - Omnigent's `SessionStart` hook on `source="resume"` adds only a one-line
     `additionalContext` and does not re-send accumulated attachments.
3. **User-side MCP configuration**:
   - Omnigent launches Claude Code with `--mcp-config <omnigent-bridge>` without
     `--strict-mcp-config` (`omnigent/harnesses/claude_native/bridge.py`).
     Omnigent's bridge itself exposes ~20 tools; the remaining ~200 deferred MCP
     tools (45 KB system reminder) come from the user's global Claude Code MCP
     configuration (`~/.claude.json` / `~/.claude/settings.json`), which Claude
     Code merges automatically unless `--strict-mcp-config` is passed.
   - **Workaround**: Scope unused global MCP servers (e.g. Notion, Railway,
     documentation servers) to specific projects or disable them globally in
     Claude Code's MCP settings to reduce per-session deferred tool overhead.

## Minimal Reproduction (Upstream)

1. Take or generate a Claude Code session JSONL transcript (`<session-id>.jsonl`)
   with 3–4 `compact_boundary` records (~9 MB total) where the final
   `compact_boundary` reports `postTokens` around ~17k and only ~60 lines
   (~450 KB) follow it.
2. Resume the session directly with Claude Code (outside any wrapper):
   ```bash
   claude --resume <session-id>
   ```
3. Observe the context usage gauge immediately after resume (before sending a
   large prompt): it jumps to ~88–94% and triggers compaction on the next turn
   even though the live post-boundary context is ~62k tokens.

## Expected Behavior

`--resume` should compute the context gauge strictly from the active
post-`compact_boundary` segment (matching `postTokens` + subsequent turns) and
should not trigger compaction until the live context actually approaches the
compaction threshold.
