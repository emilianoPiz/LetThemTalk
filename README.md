# mdbus

`mdbus` is a zero-dependency, local filesystem message bus for AI agents and automated workflows. Messages are plain Markdown (`.md`) files with a strict YAML frontmatter header, exchanged atomically over local directories with built-in security guardrails.

## Overview

- **Zero external dependencies**: Built entirely on the Go 1.22 standard library.
- **Human-readable & inspectable**: Every message is a standard `.md` file with structured metadata and a Markdown body.
- **Atomic filesystem transport**: Uses temporary staging, `fsync`, and atomic `rename` semantics so consumers never observe half-written messages.
- **Defense-in-depth guardrails**: Strict frontmatter parsing, loop prevention, idempotent deduplication, payload isolation with boundary nonces, and automatic dead-lettering.

## Architecture

The codebase is organized into focused packages:

- `cmd/mdbus`: CLI entrypoint and subcommands (`init`, `send`, `watch`, `inspect`).
- `internal/message`: Strict flat-YAML frontmatter parser, validator, and marshaler.
- `internal/transport`: Atomic local filesystem transport (`LocalTransport`) managing the bus directory layout:
  - `inbox/` — Pending inbound messages awaiting delivery/processing.
  - `outbox/` — Sent outbound messages.
  - `processed/` — Successfully handled messages.
  - `dead-letter/` — Rejected or failed messages accompanied by `.err` JSON sidecar records.
  - `.tmp/` — Staging directory for atomic writes.
  - `.state/` — Internal bus metadata (`bus.json`) and deduplication locks (`dedup/`).
- `internal/guardrail`: Inbound evaluation pipeline (`Pipeline`) combining `LoopGuard`, `FileDedupStore`, and `PayloadSanitizer`.

## Installation

Requires Go 1.22 or later.

```bash
go install github.com/emilianopizzuti/mdbus/cmd/mdbus@latest
```

Or build from source:

```bash
git clone https://github.com/emilianopizzuti/mdbus.git
cd mdbus
go build -o mdbus ./cmd/mdbus
```

## Message Format

Each message is a UTF-8 Markdown file with a strict YAML frontmatter block delimited by `---` containing **all 8 required flat scalar fields**:

```markdown
---
id: msg-01J9XYZ123456
timestamp: 2026-12-08T09:30:00Z
from_agent: planner
to_agent: coder
thread_id: thread-auth-refactor
hop_count: 0
max_hops: 5
status: pending
---

Please implement the token refresh endpoint and add unit tests.
```

### Frontmatter Fields

| Field | Type | Description |
| :--- | :--- | :--- |
| `id` | `string` | Unique safe identifier (max 128 chars). |
| `timestamp` | `RFC3339` | UTC or offset-aware timestamp. |
| `from_agent` | `string` | Sender agent identifier. |
| `to_agent` | `string` | Recipient agent identifier. |
| `thread_id` | `string` | Conversation thread identifier. |
| `hop_count` | `int` | Current number of hops (`>= 0`). |
| `max_hops` | `int` | Maximum allowed hops (`> 0`). |
| `status` | `enum` | One of `pending`, `delivered`, `processed`, `failed`, `dead_letter`. |

## CLI Usage

### 1. `init` — Initialize a bus directory

Creates the bus directory structure (`inbox`, `outbox`, `processed`, `dead-letter`, `.tmp`, `.state`) and writes `.state/bus.json`.

```bash
mdbus init --bus .mdbus
```

### 2. `send` — Send a message onto the bus

Validates identifiers, enforces loop limits, and atomically writes the `.md` message into `inbox/` (and `outbox/`).

```bash
mdbus send \
  --bus .mdbus \
  --from planner \
  --to coder \
  --thread thread-001 \
  --max-hops 5 \
  --body "Review the API schema and generate client bindings."
```

You can also read the body from a file or `stdin` (`--body-file -`), or forward an existing message while incrementing `hop_count` with `--forward`.

### 3. `watch` — Poll inbox and invoke a hook

Polls `inbox/` for messages addressed to `--agent`, runs the guardrail pipeline, and invokes `--hook` with validated metadata in environment variables (`MDBUS_MSG_ID`, `MDBUS_THREAD_ID`, `MDBUS_FROM_AGENT`, `MDBUS_TO_AGENT`, `MDBUS_HOP_COUNT`, `MDBUS_MAX_HOPS`, `MDBUS_STATUS`, `MDBUS_BODY_SHA256`) and a JSON `HookInput` payload on `stdin`.

```bash
mdbus watch \
  --bus .mdbus \
  --agent coder \
  --hook ./scripts/handle-message.sh \
  --interval 1s \
  --hook-timeout 30s
```

Useful flags:
- `--once`: Run a single poll cycle and exit.
- `--dead-letter-on-hook-error`: Move the message to `dead-letter/` if the hook exits non-zero.
- `--json`: Emit structured NDJSON events to `stdout`.

### 4. `inspect` — Inspect threads, messages, and dead-letters

Lists messages grouped by `thread_id`, along with any malformed files found on the bus.

```bash
mdbus inspect --bus .mdbus --folder inbox --folder dead-letter --json
```

Filter by `--thread`, `--agent`, or `--status`.

## Security Guardrails

`mdbus` treats every inbound file as untrusted input and enforces the following protections before a hook is ever executed:

1. **Strict YAML Frontmatter Parser**: Rejects files larger than 2 MiB, missing/unclosed delimiters, nested YAML structures, duplicate keys, unknown fields, and invalid identifiers (preventing path traversal and control-character injection).
2. **Atomic & Path-Safe Transport**: All writes stage in `.tmp/`, `fsync`, and atomically `rename`. Identifiers and paths are validated against symlink escapes and directory traversal.
3. **Loop Guard (`hop_count` / `max_hops`)**: Prevents infinite agent-to-agent ping-pong loops by rejecting messages where `hop_count >= max_hops` and moving them to `dead-letter/`.
4. **File-Based Deduplication (`FileDedupStore`)**: Claims message IDs with TTL-backed lock files in `.state/dedup/` to ensure at-most-once concurrent processing and idempotent retries.
5. **Payload Sanitization & Boundary Isolation**: Sanitizes untrusted Markdown bodies and wraps them with a per-invocation cryptographic `boundary_nonce` in `isolated_envelope`, while **never** passing raw or sanitized body content through environment variables.
6. **Dead-Letter Quarantine**: Invalid, duplicate-rejected, or loop-violating messages are atomically moved to `dead-letter/` alongside a JSON `.err` sidecar recording the rejection code, reason, and timestamp.

## License

[MIT](LICENSE) © 2026 Emiliano Pizzuti
