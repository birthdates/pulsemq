# PulseMQ

![CI](https://github.com/birthdates/pulsemq/actions/workflows/ci.yml/badge.svg)
![Elixir](https://img.shields.io/badge/Elixir-1.17%2B-purple)
![License](https://img.shields.io/badge/License-GPL--3.0-blue.svg)

A lightweight, persistent **event streaming & message broker** written in **pure Elixir/OTP** with **zero external Hex dependencies**. PulseMQ combines a partitioned Write-Ahead Log (WAL) with CRC32 integrity framing, consumer groups with offset lag tracking, dead-letter queues (DLQ), runtime transform hooks, and a built-in real-time Web Console served over HTTP/1.1 + Server-Sent Events (SSE).

## Why I built this

Most message brokers require heavy JVM or Erlang cluster setups just to experiment with partitioned logs, consumer lag, log compaction, or dead-letter replay. PulseMQ runs natively on the BEAM in a single zero-dependency project — ideal for learning broker internals, prototyping event-driven architectures, or embedding a lightweight streaming console.

## Features

| Feature | Description |
| :--- | :--- |
| **Partitioned WAL Storage** | Append-only binary frames (`<<size::32, crc32::32, payload>>`) with automatic CRC32 corruption recovery on replay |
| **Log Compaction** | Deduplicate keyed records per partition and atomically rewrite the WAL segment |
| **Consumer Groups & Lag** | Track committed offsets per partition, inspect live lag, and reset to `earliest` or `latest` |
| **Dead Letter Queue (DLQ)** | Capture failed events with retry metadata, inspect payloads, one-click **Replay**, or **Purge** |
| **Transform Hooks (Plugins)** | Toggle per-topic hooks at runtime: `timestamp_enricher`, `pii_redactor`, `schema_tagger`, `key_normalizer` |
| **Wildcard Topic Matching** | AMQP-style routing patterns (`orders.*`, `payments.#`) via `PulseMQ.TopicMatcher` |
| **Live Web Console (SSE)** | Real-time dashboard, sparkline throughput chart, message inspector/search, theme switcher (`Obsidian`, `Slate`, `Paper`) |
| **Keyboard Shortcuts** | Press `?` for help, `1`–`5` tabs, `p` quick publish, `/` search, `r` refresh, `Esc` close modals |
| **Local Persistence** | WAL segments, broker metadata (`data/broker_meta.json`), and UI config (`data/config.json`) |
| **Zero External Deps** | Uses Erlang/OTP built-in `:json`, `:gen_tcp`, and `:crypto` — compiles and runs offline |

## Quick Start

```bash
# Start broker + live web console (preloaded with demo topics, groups, and DLQ entries)
make demo
# Open http://localhost:4040
```

Other handy commands:

```bash
make test    # Run the ExUnit test suite
make build   # Compile with --warnings-as-errors and build ./pulsemq escript
make bench   # Run the reproducible 25,000-message benchmark
./pulsemq help
```

## REST API

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/stats` | Broker telemetry, throughput history, BEAM memory |
| `GET` | `/api/stream` | Live Server-Sent Events (SSE) event stream |
| `GET` | `/api/topics` | List topics (optional `?pattern=orders.*`) |
| `POST` | `/api/topics` | Create a partitioned topic |
| `DELETE` | `/api/topics/:name` | Delete a topic and its WAL files |
| `POST` | `/api/topics/:name/hooks` | Update active transform hooks for a topic |
| `POST` | `/api/topics/:name/compact` | Compact topic WAL segments |
| `GET` | `/api/topics/:name/messages` | Read/search persisted messages (`?q=...&limit=60`) |
| `POST` | `/api/topics/:name/messages` | Publish a message (`{"key":"k1","payload":{...}}`) |
| `GET` | `/api/groups` | List consumer groups and partition lag |
| `POST` | `/api/groups` | Create a consumer group |
| `POST` | `/api/groups/:name/reset` | Reset group offsets (`earliest` or `latest`) |
| `GET` | `/api/dlq` | List dead-letter queue entries |
| `POST` | `/api/dlq/:id/replay` | Replay a DLQ entry back to its topic |
| `DELETE` | `/api/dlq` | Purge all DLQ entries |

## Benchmark

Measured on Apple Silicon (macOS), **Elixir 1.20.5 / Erlang/OTP 29** (JIT enabled), in-memory mode (`persist: false`), 4 partitions, 25,000 messages:

```text
=== PulseMQ Benchmark (25000 messages, pure Elixir/OTP) ===
  Messages:    25000
  Elapsed:     1485.01 ms
  Throughput:  16834 msg/s
  Latency p50: 37 us | p95: 115 us | p99: 186 us
  BEAM delta:  12.07 MB
  OTP / Elixir: 29 / 1.20.5
```

Reproduce anytime with:

```bash
make bench
```

## License

Licensed under the [GNU General Public License v3.0 (GPL-3.0)](LICENSE).
