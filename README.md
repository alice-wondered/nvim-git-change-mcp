# nvim-git-change-mcp

`nvim-git-change-mcp` is a local per-worktree Git change daemon with an MCP interface.

It is designed for agentic workflows where tools need fast, incremental answers to:

- "What changed since sequence N?"
- "What changed in this branch vs base?"
- "What changed in the working tree right now?"

## Highlights

- Per-worktree daemon with a root-scoped Unix socket (`<git-root>/.git-change-agent.sock`)
- Monotonic sequence events for incremental polling (`changes_since`)
- Snapshot of both branch diff (`base...HEAD`) and working tree status
- MCP stdio server mode (`mcp`) exposing repo tools
- Lease lifecycle support (register/heartbeat/unregister) with auto-stop grace period
- Safe fallback behavior: unavailable daemon/repo returns empty changes instead of hard failure

## Build

```bash
go build -o git-change-agent .
```

## CLI

```bash
git-change-agent start --path /path/to/repo
git-change-agent register --path /path/to/repo --client-id nvim-123
git-change-agent heartbeat --path /path/to/repo --client-id nvim-123
git-change-agent changes --path /path/to/repo --since 42
git-change-agent snapshot --path /path/to/repo
git-change-agent set-base --path /path/to/repo --base origin/main
git-change-agent unregister --path /path/to/repo --client-id nvim-123
git-change-agent stop --path /path/to/repo
```

## MCP

Run as an MCP server over stdio:

```bash
git-change-agent mcp
```

Tools:

- `repo_open`
- `repo_changes_since`
- `repo_snapshot`
- `repo_set_base`
- `repo_lease_acquire`
- `repo_lease_release`

## Lease lifecycle

- Lease TTL defaults to 45s.
- Daemon auto-stops 90s after the last lease expires or unregisters.
- This prevents socket/process leaks while preserving short edit-session continuity.

## Neovim usage pattern

Typical integration:

- On `VimEnter` / `DirChanged` / `BufEnter`: `start` + `register`
- On a timer: `heartbeat`
- On `BufWritePost`: `notify`
- On `VimLeavePre`: `unregister`

## License

MIT
