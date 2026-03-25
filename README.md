# dmcp-nats

A comprehensive **Model Context Protocol (MCP) Server** for [NATS](https://nats.io) messaging infrastructure, written in Go.

Provides 66 tools, 8 resources, and 6 prompts that let LLM-powered agents inspect, operate, and manage NATS servers — including JetStream streams/consumers, Key-Value stores, Object Stores, Micro Services, benchmarking, backup, schema registry, and deep system inspection.

## Features

| Domain | Capabilities |
|--------|-------------|
| **JetStream** | Stream & consumer CRUD, list, info, lag reports, seal, purge |
| **Key-Value** | Bucket CRUD, key get/put/delete/purge, history |
| **Object Store** | Bucket CRUD, object metadata, delete |
| **Messaging** | Publish, request/reply, subscribe, batch publish |
| **Services** | Discover, info, ping, stats, request micro services |
| **Monitoring** | Server/stream/consumer/service health snapshots |
| **Inspection** | System account, stream health, consumer health deep reports |
| **Backup** | Stream/KV/ObjectStore backup, cluster manifest, restore dry-run |
| **Benchmark** | Pub/sub throughput, request/reply latency, mesh probe |
| **Schema Registry** | Register, validate, bind schemas to subjects |
| **Context** | Multi-context management (compatible with `nats context`) |
| **Prompts** | 6 operational workflow prompts for guided diagnostics |

## Requirements

- Go 1.24+
- NATS Server 2.10+ with JetStream enabled

## Quick Start

```bash
# Clone and build
git clone https://github.com/ducmami/dmcp-nats.git
cd dmcp-nats
go build -o dmcp-nats ./cmd/dmcp-nats/

# Create a context configuration
mkdir -p contexts
cat > contexts/local.json <<'EOF'
{
  "name": "local",
  "url": "nats://127.0.0.1:4222",
  "environment": "dev",
  "safety_mode": "permissive"
}
EOF

# Run the MCP server (stdio transport)
./dmcp-nats
```

## CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-context-dir` | `contexts` | Directory for NATS context config files |
| `-active-context` | *(env: `DMCP_NATS_CONTEXT`)* | Default active NATS context name |
| `-audit-dir` | `audit` | Directory for audit log output |
| `-transport` | `stdio` | MCP transport (`stdio`) |
| `-version` | `v0.1.0` | Server version |

If `-active-context` is not set and no `DMCP_NATS_CONTEXT` env var exists, the server auto-selects the context when only one `.json` file is present in the context directory.

## MCP Client Configuration

### Cursor / Claude Desktop

Add to your MCP settings (`.cursor/mcp.json` or `claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "nats": {
      "command": "/path/to/dmcp-nats",
      "args": ["-context-dir", "/path/to/contexts", "-active-context", "local"]
    }
  }
}
```

Or using environment variable:

```json
{
  "mcpServers": {
    "nats": {
      "command": "/path/to/dmcp-nats",
      "args": ["-context-dir", "/path/to/contexts"],
      "env": { "DMCP_NATS_CONTEXT": "local" }
    }
  }
}
```

## Architecture

```
cmd/dmcp-nats/          Entry point
internal/
  server/               MCP server bootstrap, transport
  context/              NATS context management (file-based store)
  connection/           Connection pool, JetStream/KV/ObjStore factories
  policy/               Read/Write/Destructive operation policy engine
  audit/                Structured JSON audit logger
  errors/               Typed error taxonomy
  jobs/                 Async job manager for long-running tasks
domains/
  jetstream/            Stream & consumer tools + resources
  kv/                   Key-Value tools + resources
  objectstore/          Object Store tools + resources
  messaging/            Publish, subscribe, request tools
  services/             Micro service discovery tools + resources
  monitoring/           Health monitoring tools + resources
  inspection/           Deep inspection & reporting tools
  backup/               Backup & restore tools
  benchmark/            Performance benchmark tools
  schema/               Schema registry tools + resources
  prompts/              Operational workflow prompts
pkg/
  types/                Shared data types
  convert/              JSON conversion utilities
```

## Context Configuration

Each context is a JSON file in the `contexts/` directory:

```json
{
  "name": "production",
  "description": "Production NATS cluster",
  "url": "nats://nats.prod.internal:4222",
  "user": "operator",
  "password": "secret",
  "jetstream_domain": "main",
  "environment": "prod",
  "safety_mode": "strict"
}
```

### Authentication Options

| Field | Description |
|-------|-------------|
| `user` / `password` | Username/password auth |
| `token` | Token-based auth |
| `creds` | Path to `.creds` file (JWT + NKey) |
| `nkey` | Path to NKey seed file |
| `cert` / `key` | Client TLS certificate and key |
| `ca` | CA certificate for server verification |

### Safety Modes

| Mode | Writes | Destructive | Use Case |
|------|--------|-------------|----------|
| `strict` | Blocked | Blocked | Production read-only |
| `normal` | Allowed | Blocked | Standard operations |
| `permissive` | Allowed | Allowed | Dev/test environments |

## Audit Logging

All tool invocations are recorded as structured JSON in the `audit/` directory:

```json
{
  "timestamp": "2026-03-25T09:55:00Z",
  "actor": "mcp-client",
  "context": "local",
  "tool": "js_stream_list",
  "operation": "read",
  "result": "success",
  "duration_ms": 12,
  "correlation_id": "abc-123"
}
```

## Tool Reference (66 Tools)

### Context Management (6)

| Tool | Description |
|------|-------------|
| `context_list` | List all configured NATS contexts |
| `context_get` | Get details of a specific context |
| `context_set_active` | Set the active context |
| `context_validate` | Validate context configuration |
| `context_test_connectivity` | Test connection to NATS server |
| `context_get_account_capabilities` | Get JetStream account info and limits |

### JetStream Streams (7)

| Tool | Op | Description |
|------|----|-------------|
| `js_stream_list` | Read | List all streams with state summary |
| `js_stream_get` | Read | Get stream config and state |
| `js_stream_create` | Write | Create a new stream |
| `js_stream_update` | Write | Update stream configuration |
| `js_stream_delete` | Destructive | Delete a stream |
| `js_stream_purge` | Destructive | Purge all messages from a stream |
| `js_stream_seal` | Write | Seal a stream (make read-only) |

### JetStream Consumers (8)

| Tool | Op | Description |
|------|----|-------------|
| `js_consumer_list` | Read | List consumers on a stream |
| `js_consumer_get` | Read | Get consumer config and state |
| `js_consumer_get_lag_report` | Read | Detailed consumer lag analysis |
| `js_consumer_create` | Write | Create a new consumer |
| `js_consumer_update` | Write | Update consumer configuration |
| `js_consumer_delete` | Destructive | Delete a consumer |
| `js_consumer_pause` | Write | Pause a consumer |
| `js_consumer_resume` | Write | Resume a paused consumer |

### Key-Value (9)

| Tool | Op | Description |
|------|----|-------------|
| `kv_bucket_list` | Read | List all KV buckets |
| `kv_bucket_get` | Read | Get bucket status and config |
| `kv_key_get` | Read | Get value for a key |
| `kv_key_history` | Read | Get revision history for a key |
| `kv_bucket_create` | Write | Create a new KV bucket |
| `kv_bucket_delete` | Destructive | Delete a KV bucket |
| `kv_key_put` | Write | Put a key-value pair |
| `kv_key_delete` | Write | Delete a key (soft) |
| `kv_key_purge` | Destructive | Purge all revisions of a key |

### Object Store (6)

| Tool | Op | Description |
|------|----|-------------|
| `obj_bucket_list` | Read | List all object store buckets |
| `obj_bucket_get` | Read | Get bucket status |
| `obj_get_meta` | Read | Get object metadata |
| `obj_bucket_create` | Write | Create an object store bucket |
| `obj_bucket_delete` | Destructive | Delete an object store bucket |
| `obj_delete` | Destructive | Delete an object |

### Messaging (4)

| Tool | Op | Description |
|------|----|-------------|
| `msg_publish` | Write | Publish a message to a subject |
| `msg_request` | Write | Send request and wait for reply |
| `msg_subscribe_start` | Read | Subscribe and collect messages (bounded) |
| `msg_publish_batch` | Write | Publish multiple messages atomically |

### Services (5)

| Tool | Op | Description |
|------|----|-------------|
| `svc_list` | Read | Discover all micro services |
| `svc_get` | Read | Get service info |
| `svc_ping` | Read | Ping a service |
| `svc_stats` | Read | Get service statistics |
| `svc_request` | Write | Send a request to a service endpoint |

### Monitoring (4)

| Tool | Op | Description |
|------|----|-------------|
| `monitor_servers` | Read | Snapshot of server health |
| `monitor_streams` | Read | Snapshot of all streams |
| `monitor_consumers` | Read | Snapshot of consumers across streams |
| `monitor_services` | Read | Snapshot of running services |

### Inspection (3)

| Tool | Op | Description |
|------|----|-------------|
| `inspect_system_account` | Read | Deep system account report |
| `inspect_stream_health` | Read | Stream health analysis |
| `inspect_consumer_health` | Read | Consumer health analysis |

### Backup & Restore (5)

| Tool | Op | Description |
|------|----|-------------|
| `backup_stream_start` | Read | Start stream backup (config + data snapshot) |
| `backup_kv_start` | Read | Start KV bucket backup |
| `backup_object_store_start` | Read | Start object store backup |
| `backup_cluster_manifest_get` | Read | Generate full cluster manifest |
| `restore_dry_run` | Read | Simulate restore and report changes |

### Benchmark (3)

| Tool | Op | Description |
|------|----|-------------|
| `bench_pubsub_start` | Write | Pub/sub throughput benchmark |
| `bench_request_reply_start` | Write | Request/reply latency benchmark |
| `latency_mesh_probe_start` | Write | Multi-point latency probe |

### Schema Registry (6)

| Tool | Op | Description |
|------|----|-------------|
| `schema_list` | Read | List registered schemas |
| `schema_get` | Read | Get schema by ID |
| `schema_register` | Write | Register a new schema |
| `schema_update` | Write | Update an existing schema |
| `schema_validate_payload` | Read | Validate payload against a schema |
| `schema_bind_subject` | Write | Bind a schema to a NATS subject |

## Resources (8)

| URI | Description |
|-----|-------------|
| `nats://streams/{stream}/config` | Stream configuration |
| `nats://streams/{stream}/state` | Stream state |
| `nats://consumers/{stream}/{consumer}/state` | Consumer state |
| `nats://kv/{bucket}/keys` | KV bucket key listing |
| `nats://obj/{bucket}/inventory` | Object store inventory |
| `nats://services` | Running services listing |
| `nats://monitoring/health` | Cluster health snapshot |
| `nats://schemas` | Schema registry listing |

## Prompts (6)

| Prompt | Parameters | Purpose |
|--------|-----------|---------|
| `diagnose_consumer_lag` | stream, consumer, context? | Guide consumer lag investigation |
| `review_stream_configuration` | stream, context? | Review stream config best practices |
| `generate_cluster_health_report` | context? | Generate cluster health summary |
| `prepare_backup_plan` | context? | Plan backup strategy |
| `investigate_service_latency` | service, context? | Investigate service performance |
| `check_schema_compatibility_before_deploy` | subject, context? | Pre-deploy schema check |

## Testing

```bash
# Run integration tests (requires a running NATS server at 127.0.0.1:4222)
go test -v ./cmd/dmcp-nats/

# Build only
go build ./...
```

## Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `github.com/modelcontextprotocol/go-sdk` | v1.2.0 | MCP protocol implementation |
| `github.com/nats-io/nats.go` | v1.42.0 | NATS client (core, JetStream, KV, ObjectStore, Micro) |

## License

MIT
