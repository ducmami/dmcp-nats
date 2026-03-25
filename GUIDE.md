# dmcp-nats Usage Guide

This guide covers practical usage scenarios for the dmcp-nats MCP server — from initial setup through advanced operations.

## Table of Contents

- [Setup](#setup)
- [Context Management](#context-management)
- [JetStream Operations](#jetstream-operations)
- [Key-Value Store](#key-value-store)
- [Object Store](#object-store)
- [Messaging](#messaging)
- [Micro Services](#micro-services)
- [Monitoring & Inspection](#monitoring--inspection)
- [Backup & Restore](#backup--restore)
- [Benchmarking](#benchmarking)
- [Schema Registry](#schema-registry)
- [Prompts & Workflows](#prompts--workflows)
- [Security & Safety Modes](#security--safety-modes)
- [Troubleshooting](#troubleshooting)

---

## Setup

### 1. Build

```bash
go build -o dmcp-nats ./cmd/dmcp-nats/
```

### 2. Create a Context

Create a JSON file in the `contexts/` directory for each NATS environment:

**Local development** — `contexts/local.json`:

```json
{
  "name": "local",
  "url": "nats://127.0.0.1:4222",
  "environment": "dev",
  "safety_mode": "permissive"
}
```

**Production with credentials** — `contexts/prod.json`:

```json
{
  "name": "prod",
  "description": "Production NATS cluster",
  "url": "nats://nats-1.prod.internal:4222,nats://nats-2.prod.internal:4222",
  "creds": "/etc/nats/operator.creds",
  "jetstream_domain": "main",
  "environment": "prod",
  "safety_mode": "strict"
}
```

**With TLS** — `contexts/staging.json`:

```json
{
  "name": "staging",
  "url": "tls://nats.staging.internal:4222",
  "cert": "/etc/nats/client-cert.pem",
  "key": "/etc/nats/client-key.pem",
  "ca": "/etc/nats/ca.pem",
  "environment": "staging",
  "safety_mode": "normal"
}
```

### 3. Configure Your MCP Client

**Cursor** — `.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "nats": {
      "command": "C:/path/to/dmcp-nats",
      "args": ["-context-dir", "C:/path/to/contexts", "-active-context", "local"]
    }
  }
}
```

**Claude Desktop** — `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "nats": {
      "command": "/usr/local/bin/dmcp-nats",
      "args": ["-context-dir", "/home/user/.nats-contexts", "-active-context", "local"]
    }
  }
}
```

### 4. Verify Connectivity

Once the MCP server is running, use the following tools from your LLM client:

```
→ context_list
← { "contexts": [...], "active": "local", "total": 2 }

→ context_test_connectivity { "name": "local" }
← { "name": "local", "connected": true, "jetstream": true,
     "server_name": "my-server", "server_version": "2.12.1" }

→ context_get_account_capabilities
← { "streams": 23, "consumers": 122, "memory": 0, "storage": 551380, ... }
```

---

## Context Management

Contexts define which NATS server to connect to and what safety rules apply.

### Default Active Context

The active context can be set at startup so you don't need to call `context_set_active` every session:

- **CLI flag**: `-active-context local`
- **Environment variable**: `DMCP_NATS_CONTEXT=local`
- **Auto-select**: If only one context file exists in the context directory, it is automatically selected.

Priority: `-active-context` flag > `DMCP_NATS_CONTEXT` env > auto-select single context.

### Switch Between Environments

```
→ context_list
→ context_set_active { "name": "staging" }
→ context_test_connectivity
```

After setting the active context, all subsequent tools operate against that server. You can also pass `context` as a parameter to individual tools to override the active context per-call.

### Validate Configuration

```
→ context_validate { "name": "prod" }
← { "name": "prod", "valid": true, "issues": [] }
```

This checks that required fields (URL, credentials paths) are present and valid without actually connecting.

### Context Fields Reference

| Field | Required | Description |
|-------|----------|-------------|
| `name` | Yes | Unique identifier |
| `url` | Yes | NATS server URL(s), comma-separated for clusters |
| `description` | No | Human-readable description |
| `user` / `password` | No | Basic auth |
| `token` | No | Token auth |
| `creds` | No | Path to `.creds` file (NATS 2.0 JWT auth) |
| `nkey` | No | Path to NKey seed file |
| `cert` / `key` | No | Mutual TLS client certificate |
| `ca` | No | TLS CA certificate |
| `jetstream_domain` | No | JetStream domain (multi-tenant) |
| `jetstream_api_prefix` | No | Custom JetStream API prefix |
| `inbox_prefix` | No | Custom inbox prefix |
| `environment` | No | Environment tag (`dev`, `staging`, `prod`) |
| `safety_mode` | No | Policy mode: `strict`, `normal`, `permissive` |

---

## JetStream Operations

### List Streams

```
→ js_stream_list { "context": "local" }
← {
    "streams": [
      { "name": "orders", "subjects": ["order.>"], "messages": 1590,
        "bytes": 535084, "consumers": 16, "storage": "file" },
      ...
    ],
    "total": 23
  }
```

### Inspect a Stream

```
→ js_stream_get { "stream": "orders" }
← {
    "config": { "name": "orders", "subjects": ["order.>"],
                "retention": "limits", "max_age": "168h", ... },
    "state":  { "messages": 1590, "bytes": 535084, "first_seq": 1, "last_seq": 1590, ... }
  }
```

### Create a Stream

```
→ js_stream_create {
    "stream": "events",
    "subjects": ["event.>"],
    "storage": "file",
    "retention": "limits",
    "max_age": "72h",
    "replicas": 3
  }
```

### Update a Stream

```
→ js_stream_update {
    "stream": "events",
    "max_age": "168h",
    "max_bytes": 1073741824
  }
```

### Purge / Delete / Seal

```
→ js_stream_purge { "stream": "events" }        # Remove all messages
→ js_stream_seal  { "stream": "events" }         # Make immutable
→ js_stream_delete { "stream": "events" }        # Delete entirely
```

### Consumer Management

```
→ js_consumer_list { "stream": "orders" }

→ js_consumer_create {
    "stream": "orders",
    "consumer": "order-processor",
    "ack_policy": "explicit",
    "deliver_policy": "all",
    "max_deliver": 5,
    "ack_wait": "30s"
  }

→ js_consumer_get { "stream": "orders", "consumer": "order-processor" }

→ js_consumer_get_lag_report { "stream": "orders", "consumer": "order-processor" }
← { "pending": 42, "ack_pending": 3, "stream_messages": 1590, ... }

→ js_consumer_pause  { "stream": "orders", "consumer": "order-processor" }
→ js_consumer_resume { "stream": "orders", "consumer": "order-processor" }
→ js_consumer_delete { "stream": "orders", "consumer": "order-processor" }
```

---

## Key-Value Store

### Bucket Operations

```
→ kv_bucket_list
← { "buckets": [{ "bucket": "config", "values": 15, "bytes": 2048 }, ...] }

→ kv_bucket_create {
    "bucket": "app-config",
    "history": 10,
    "ttl": "24h",
    "replicas": 3
  }

→ kv_bucket_get { "bucket": "app-config" }

→ kv_bucket_delete { "bucket": "app-config" }
```

### Key Operations

```
→ kv_key_put { "bucket": "app-config", "key": "db.host", "value": "postgres:5432" }
← { "revision": 1 }

→ kv_key_get { "bucket": "app-config", "key": "db.host" }
← { "key": "db.host", "value": "postgres:5432", "revision": 1, "created": "..." }

→ kv_key_put { "bucket": "app-config", "key": "db.host", "value": "postgres-ha:5432" }
← { "revision": 2 }

→ kv_key_history { "bucket": "app-config", "key": "db.host" }
← { "entries": [
      { "revision": 1, "value": "postgres:5432", "operation": "PUT", ... },
      { "revision": 2, "value": "postgres-ha:5432", "operation": "PUT", ... }
    ] }

→ kv_key_delete { "bucket": "app-config", "key": "db.host" }   # Soft delete (tombstone)
→ kv_key_purge  { "bucket": "app-config", "key": "db.host" }   # Remove all revisions
```

---

## Object Store

### Bucket and Object Operations

```
→ obj_bucket_list
← { "buckets": [{ "bucket": "artifacts", "size": 10485760, "sealed": false }] }

→ obj_bucket_create {
    "bucket": "reports",
    "storage": "file",
    "max_bytes": 1073741824
  }

→ obj_get_meta { "bucket": "reports", "object": "2026-Q1-report.pdf" }
← { "name": "2026-Q1-report.pdf", "size": 245760, "chunks": 4, "digest": "SHA-256=..." }

→ obj_delete { "bucket": "reports", "object": "2026-Q1-report.pdf" }
→ obj_bucket_delete { "bucket": "reports" }
```

---

## Messaging

### Publish

```
→ msg_publish {
    "subject": "order.created",
    "data": "{\"order_id\": \"ORD-001\", \"total\": 99.99}",
    "headers": { "Content-Type": "application/json" }
  }
```

### Request/Reply

```
→ msg_request {
    "subject": "api.user.lookup",
    "data": "{\"user_id\": \"U123\"}",
    "timeout": "5s"
  }
← { "data": "{\"name\":\"John\"}", "headers": {...}, "rtt_ms": 2.3 }
```

### Subscribe (Bounded)

```
→ msg_subscribe_start {
    "subject": "order.>",
    "max_messages": 10,
    "timeout": "5s"
  }
← { "messages": [ { "subject": "order.created", "data": "...", ... }, ... ] }
```

The subscribe tool is bounded by `max_messages` and `timeout` for safety — it will not run indefinitely.

### Batch Publish

```
→ msg_publish_batch {
    "messages": [
      { "subject": "event.a", "data": "payload-1" },
      { "subject": "event.b", "data": "payload-2" },
      { "subject": "event.c", "data": "payload-3" }
    ]
  }
← { "published": 3, "errors": 0 }
```

---

## Micro Services

### Discover and Inspect Services

```
→ svc_list
← { "services": [{ "name": "auth-service", "version": "1.2.0", "id": "..." }] }

→ svc_get { "service": "auth-service" }
← { "name": "auth-service", "description": "...", "endpoints": [...] }

→ svc_ping { "service": "auth-service" }
← { "responses": [{ "name": "auth-service", "rtt_ms": 1.2 }] }

→ svc_stats { "service": "auth-service" }
← { "num_requests": 15000, "processing_time": "45ms", "errors": 12, ... }
```

### Send Service Requests

```
→ svc_request {
    "subject": "auth.validate",
    "data": "{\"token\": \"...\"}",
    "timeout": "3s"
  }
```

---

## Monitoring & Inspection

### Monitoring Snapshots

```
→ monitor_servers
← { "servers": [{ "name": "nats-1", "version": "2.12.1", "connections": 42, ... }] }

→ monitor_streams
← { "streams": [{ "name": "orders", "messages": 1590, "consumers": 16, ... }], "total": 23 }

→ monitor_consumers
← { "consumers": [{ "stream": "orders", "name": "processor", "pending": 42, ... }] }

→ monitor_services
← { "services": [{ "name": "auth-service", "instances": 3 }] }
```

### Deep Inspection

```
→ inspect_system_account
← { "server": {...}, "account": {...}, "jetstream": {...},
     "connections": 42, "subscriptions": 1200, ... }
```

```
→ inspect_stream_health { "stream": "orders" }
← { "name": "orders", "healthy": true, "messages": 1590,
     "consumer_count": 16, "storage_utilization": "51%", ... }
```

```
→ inspect_consumer_health { "stream": "orders", "consumer": "processor" }
← { "consumer": "processor", "healthy": true, "pending": 42,
     "ack_pending": 0, "redelivery_count": 5, ... }
```

### Health Resource

```
→ read resource "nats://monitoring/health"
← { "connected": true, "jetstream": true, "streams": 23,
     "consumers": 122, "server": "nats-1 v2.12.1" }
```

---

## Backup & Restore

### Stream Backup

```
→ backup_stream_start { "stream": "orders" }
← { "job_id": "backup-001", "status": "running",
     "stream": "orders", "messages": 1590 }
```

### KV Backup

```
→ backup_kv_start { "bucket": "app-config" }
← { "job_id": "backup-002", "status": "running",
     "bucket": "app-config", "keys": 15 }
```

### Object Store Backup

```
→ backup_object_store_start { "bucket": "artifacts" }
← { "job_id": "backup-003", "status": "running" }
```

### Cluster Manifest

Generates a complete snapshot of the cluster's configuration:

```
→ backup_cluster_manifest_get
← { "timestamp": "...", "server": {...},
     "streams": [...], "kv_buckets": [...], "object_stores": [...] }
```

### Restore Dry Run

Simulate a restore to see what would change without making modifications:

```
→ restore_dry_run { "manifest": {...} }
← { "actions": [
      { "type": "create_stream", "name": "events", "status": "would_create" },
      { "type": "skip_stream", "name": "orders", "status": "already_exists" }
    ] }
```

---

## Benchmarking

### Pub/Sub Throughput

```
→ bench_pubsub_start {
    "subject": "bench.test",
    "message_count": 10000,
    "message_size": 256,
    "publishers": 2,
    "subscribers": 2
  }
← { "job_id": "bench-001", "duration_ms": 450,
     "throughput_msgs_per_sec": 22222, "throughput_mb_per_sec": 5.42 }
```

### Request/Reply Latency

```
→ bench_request_reply_start {
    "subject": "bench.reqreply",
    "request_count": 1000,
    "payload_size": 128
  }
← { "job_id": "bench-002", "avg_latency_us": 120,
     "p50_us": 95, "p99_us": 450, "max_us": 1200 }
```

### Latency Mesh Probe

```
→ latency_mesh_probe_start {
    "probe_count": 100,
    "payload_size": 64
  }
← { "job_id": "bench-003", "avg_rtt_us": 80,
     "min_rtt_us": 45, "max_rtt_us": 350 }
```

---

## Schema Registry

### Register and Manage Schemas

```
→ schema_register {
    "id": "order-created-v1",
    "format": "json-schema",
    "schema": "{\"type\":\"object\",\"properties\":{\"order_id\":{\"type\":\"string\"},\"total\":{\"type\":\"number\"}},\"required\":[\"order_id\",\"total\"]}"
  }
← { "id": "order-created-v1", "version": 1 }

→ schema_list
← { "schemas": [{ "id": "order-created-v1", "format": "json-schema", "version": 1 }] }

→ schema_get { "id": "order-created-v1" }
```

### Validate Payloads

```
→ schema_validate_payload {
    "schema_id": "order-created-v1",
    "payload": "{\"order_id\": \"ORD-001\", \"total\": 99.99}"
  }
← { "valid": true, "errors": [] }

→ schema_validate_payload {
    "schema_id": "order-created-v1",
    "payload": "{\"order_id\": \"ORD-001\"}"
  }
← { "valid": false, "errors": ["missing required field: total"] }
```

### Bind Schema to Subject

```
→ schema_bind_subject {
    "schema_id": "order-created-v1",
    "subject": "order.created"
  }
← { "schema_id": "order-created-v1", "subject": "order.created", "status": "bound" }
```

### Update Schema

```
→ schema_update {
    "id": "order-created-v1",
    "schema": "{...updated schema...}"
  }
← { "id": "order-created-v1", "version": 2 }
```

---

## Prompts & Workflows

Prompts are pre-built workflow templates that guide an LLM through multi-step diagnostic or operational tasks. They output a structured sequence of tool calls with reasoning.

### Diagnose Consumer Lag

```
→ prompt: diagnose_consumer_lag
   params: { "stream": "orders", "consumer": "processor" }

← Guided workflow:
   1. Call js_stream_get to check stream state
   2. Call js_consumer_get for consumer info
   3. Call js_consumer_get_lag_report for detailed lag
   4. Analyze: pending messages, ack pending, redelivery rate
   5. Recommend: scale consumers, adjust ack_wait, check processing errors
```

### Review Stream Configuration

```
→ prompt: review_stream_configuration
   params: { "stream": "orders" }

← Guided workflow:
   1. Get current config with js_stream_get
   2. Check retention policy appropriateness
   3. Evaluate replication factor for environment
   4. Review max_age, max_bytes, max_msgs limits
   5. Check duplicate_window setting
   6. Provide recommendations
```

### Generate Cluster Health Report

```
→ prompt: generate_cluster_health_report

← Guided workflow:
   1. Call monitor_servers for server status
   2. Call monitor_streams for stream health
   3. Call monitor_consumers for consumer health
   4. Call inspect_system_account for account details
   5. Compile report with findings and recommendations
```

### Prepare Backup Plan

```
→ prompt: prepare_backup_plan

← Guided workflow:
   1. List all streams, KV buckets, object stores
   2. Assess data volumes and retention
   3. Identify critical vs. non-critical data
   4. Recommend backup frequency and strategy
   5. Generate backup commands
```

### Investigate Service Latency

```
→ prompt: investigate_service_latency
   params: { "service": "auth-service" }

← Guided workflow:
   1. Ping service for baseline RTT
   2. Get service stats for error rates
   3. Check consumer lag on backing streams
   4. Run quick benchmark against service endpoints
   5. Identify bottlenecks and recommend fixes
```

### Check Schema Compatibility Before Deploy

```
→ prompt: check_schema_compatibility_before_deploy
   params: { "subject": "order.created" }

← Guided workflow:
   1. Look up schema binding for the subject
   2. Retrieve current schema version
   3. Validate sample messages against schema
   4. Check for breaking changes
   5. Report compatibility status
```

---

## Security & Safety Modes

### How Safety Modes Work

Each context has a `safety_mode` that controls which operations are permitted:

| Mode | Read | Write | Destructive | Best For |
|------|------|-------|-------------|----------|
| **strict** | Allowed | Blocked | Blocked | Production monitoring, auditing |
| **normal** | Allowed | Allowed | Blocked | Day-to-day operations |
| **permissive** | Allowed | Allowed | Allowed | Development, testing |

**Operation classification:**

- **Read**: `js_stream_list`, `kv_key_get`, `monitor_*`, `inspect_*`, etc.
- **Write**: `js_stream_create`, `kv_key_put`, `msg_publish`, `bench_*`, etc.
- **Destructive**: `js_stream_delete`, `js_stream_purge`, `kv_bucket_delete`, `kv_key_purge`, etc.

### Policy Engine

The policy engine checks every tool invocation before execution:

1. Resolves the context's safety mode
2. Classifies the requested operation (read/write/destructive)
3. Checks allow/deny tool patterns
4. Checks allow/deny subject patterns
5. Blocks or permits the operation

If blocked, the tool returns an error with a clear message explaining why.

### Advanced Policy Fields

```json
{
  "safety_mode": "normal",
  "allow_write": true,
  "allow_destructive": false,
  "deny_tool_patterns": ["js_stream_delete", "js_stream_purge"],
  "allow_tool_patterns": ["js_stream_*", "kv_*"],
  "deny_subject_patterns": ["_INBOX.*", "$SYS.>"],
  "max_replay_messages": 10000,
  "max_benchmark_rate": 5000,
  "require_approval": true
}
```

### Audit Trail

Every tool invocation is logged to structured JSON files in the `audit/` directory, including:

- Timestamp, correlation ID
- Which context and tool were used
- Operation type (read/write/destructive)
- Success or failure with error details
- Duration in milliseconds

---

## Troubleshooting

### Connection Issues

**Problem**: `context_test_connectivity` returns `connected: false`

1. Verify NATS server is running: `nats-server --help` or check process
2. Check URL in context config: should be `nats://host:port` or `tls://host:port`
3. For auth errors, verify credentials file exists and is readable
4. For TLS errors, ensure cert/key/ca paths are correct and files are valid

### JetStream Not Available

**Problem**: `jetstream: false` in connectivity test

1. NATS server must have JetStream enabled (`jetstream {}` in server config)
2. Check `jetstream_domain` in context matches server's domain
3. Verify account has JetStream permissions

### Safety Mode Blocking Operations

**Problem**: Tool returns policy violation error

1. Check the context's `safety_mode` with `context_get`
2. For production contexts in `strict` mode, only read tools are allowed
3. Switch to a dev context or change `safety_mode` to `normal`/`permissive`

### Stale Connections

**Problem**: Tools fail with connection errors after server restart

1. The connection manager auto-reconnects, but you may need to wait
2. Use `context_test_connectivity` to force a fresh connection check
3. Restart the MCP server if reconnection fails

### Common Error Codes

| Code | Meaning |
|------|---------|
| `CONTEXT_NOT_FOUND` | Named context doesn't exist in contexts directory |
| `CONNECTION_FAILED` | Cannot connect to NATS server |
| `AUTH_FAILED` | Authentication credentials are invalid |
| `RESOURCE_NOT_FOUND` | Stream, consumer, bucket, or object doesn't exist |
| `POLICY_VIOLATION` | Operation blocked by safety mode |
| `VALIDATION_FAILED` | Input parameters are invalid |
| `TIMEOUT` | Operation timed out |
| `INTERNAL_ERROR` | Unexpected server error |
