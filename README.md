# Parcai

> **Archived / Unmaintained.** This is the final snapshot of the Parcai MCP reverse proxy (v0.1.0-archive). It is not maintained. Issues and pull requests will not be reviewed. The unit tests build and run offline. They do not need live upstream MCP credentials.

Parcai sits in front of third-party MCP servers. A harness talks only to `parcai spin`. The proxy records each tool call, stamps an idempotency token on side effects, forwards the call, and can undo the calls that have an inverse.

## Commands

`parcai` is one Rust binary. Every command except `help` and `tools` needs `PARCAI_DB`, the path to the registry database.

| Command | What it does |
| --- | --- |
| `parcai spin [--port N]` | MCP proxy on `127.0.0.1`. Default port 8080, path `/mcp`. |
| `parcai stop` | Asks that proxy to finish in-flight calls and exit. |
| `parcai cast` | Starts a new filament for calls that omit `X-Parcai-Filament`. |
| `parcai fila` | Lists filaments. `parcai filaments` is the same command. |
| `parcai trace <filament_id>` | Prints one filament's step log. `--follow` prints a live unwind. |
| `parcai unwind <filament_id> <step>` | Undoes steps newer than `<step>`, newest first. `--all` undoes the filament. |
| `parcai sever <filament_id>` | Refuses later tool calls on that filament. Undoes nothing. |

`PARCAI_UPSTREAMS` names the upstream MCP servers, separated by `;;`: a local command, or an `https` URL with `bearer_env=NAME` (or `header_env`, `bearer_keychain`, `header_keychain`) for that server's credential. The harness never receives that credential.

## Per-filament SQLite

`PARCAI_DB` is a registry. Each filament has its own SQLite file at `filaments/<filament_id>.db` next to that registry (layout version 2). The filament file holds that filament's steps, attempts, and compensations, and it is the source of truth for a walk. The registry holds the filament list and a cross-filament `action_index`. A walk opens only the file it is undoing. SQLite WAL sidecars (`*.db-wal`, `*.db-shm`) stay local and are gitignored.

A step is written `PENDING` before the upstream call and resolved to `COMMITTED`, `FAILED`, or `UNKNOWN`.

## Idempotency token

Before a side-effecting call is sent, the runtime derives one token and stores it in the step log:

`SHA-256(filament_id, step_id, adapter_id, operation, canonical JSON args, resource URN)`

A retry of the same step reuses the stored token. A new step gets a new token. The token is stamped onto the dispatch envelope. Where the upstream tool has a slot, the adapter writes it there. For AWS `ec2 run-instances`, that slot is `--client-token` (`ClientToken`): any token the agent supplied is replaced. A tool with no slot is still dispatched and is not ghost-retried.

A second hash, the action hash, never leaves the process. It is keyed by caller credential instead of filament and step.

## Observe, Invertible, Pivot

A tool call lands in one of three classes:

- **Observe.** A read. The shipped case is AWS `call_aws` when every command only reads. The proxy forwards it and logs an observation. It is not a step on the undo stack.
- **Invertible.** A write whose inverse is stored before the call goes out. `parcai unwind` sends those inverses newest first. The shipped inverses are EC2 `terminate-instances` for `run-instances` (the runtime's token replaces `--client-token`), a Route 53 `DELETE` for a `CREATE`-only change, closing a GitHub pull request the agent opened, deleting a GitHub branch the agent created, closing a Jira issue and adding `parcai-rolled-back` when that project has a Done transition, and editing a Slack message.
- **Pivot.** Any other side-effecting call: an AWS write that is not one of those two, a tool with no inverse, or a Jira create whose project has no Done transition. It is dispatched and the compensation row becomes `IRREVERSIBLE`. Unwind undoes newer invertible steps, then stops at the first Pivot it reaches after at least one undo. `--force` passes Pivots and leaves them in place. Nothing invents an undo for them.

`parcai sever` is not an undo. It only stops the proxy accepting further calls for that filament.

## Build

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Offline Python checks for the vanilla demo, which shows the failure without the runtime:

```sh
pytest -q
```

Run that from `demos/vanilla`. No secrets.

## License

Apache License 2.0. See [LICENSE](LICENSE).
