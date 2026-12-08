# Neo X ↔ Neo N3 Bridge Indexer & Monitoring Backend

A Go-based backend service for indexing and monitoring bridge operations between Neo X and Neo N3 blockchain networks.

## Overview

This backend service provides comprehensive monitoring and indexing of bridge operations between Neo X and Neo N3 chains. It indexes on-chain data only (no reliance on validators, relayers, or off-chain systems) and provides real-time health monitoring, alerting, and API access for transparency and operational monitoring.

### Key Features

- **Real-time Bridge Monitoring**: Track Native, Token, and Message bridges
- **On-chain Data Indexing**: Sequential block and event indexing for both chains
- **Health & Status Monitoring**: Detect stuck operations and bridge pause states
- **Alerting System**: Email (SMTP) and Discord webhook notifications
- **RESTful APIs**: Comprehensive API for bridge operations and health data
- **Embedded Database**: Single binary deployment with BadgerDB

## Supported Bridge Types

The system monitors three distinct bridge types with independent status tracking:

1. **Native Bridge** - Native asset transfers between chains
2. **Token Bridge** - Token transfers between chains
3. **Message Bridge** - Cross-chain message passing

## Core Concepts

### Bridge Operations

- A **deposit** requests delivery of native assets, tokens, or a message from Neo N3 → Neo X.
- A **withdrawal** requests delivery of native assets, tokens, or a message from Neo X → Neo N3.
- A **directional instance** identifies the bridge type and source/destination chains, plus both token contracts for token bridges.
- A **nonce** identifies an operation within that directional instance. Correlating source and destination observations requires the instance and nonce together.

### Operation Lifecycle

1. A source-chain event requests a deposit or withdrawal.
2. Relaying establishes arrival on the destination chain.
3. Assets are distributed during relaying or become claimable. Executable messages can be executed after arrival. Store-only and result messages have no execution requirement.

Settlement and execution are being separated in the operation model. The current API retains its legacy completion fields during the additive rollout. See the [lifecycle specification](docs/operation-lifecycle.md) for event mappings, compatibility rules, and recovery requirements, and the [domain glossary](CONTEXT.md) for terminology.

## Requirements

### System Requirements

- **Go**: 1.24 or higher
- **Operating System**: Linux, macOS, or Windows
- **Memory**: Minimum 1GB RAM (4GB+ recommended for production)
- **Disk Space**: At least 10GB free space for blockchain data
- **Network**: Stable internet connection for RPC endpoints

### Dependencies

- **Language**: Go (Golang)  
- **HTTP Framework**: Echo
- **Database**: BadgerDB (preferred), alternatives: BoltDB, SQLite (embedded, lightweight, NoSQL)

## Installation

### Prerequisites

1. **Go Installation**:

   ```bash
   # Verify Go 1.24+ is installed
   go version
   ```

2. **Neo RPC Endpoints**:
   - Neo N3 JSON-RPC endpoint(s)
   - Neo X JSON-RPC endpoint(s)

### Setup

1. **Clone the repository**:

   ```bash
   git clone https://github.com/bane-labs/bridge-indexer-backend.git
   cd bridge-indexer-backend
   ```

2. **Install dependencies**:

   ```bash
   go mod tidy
   ```

3. **Configure environment variables** (see Configuration section)

4. **Build the application**:

   ```bash
   go build -o bin/bridge-indexer cmd/server/main.go
   ```

## Configuration

All configuration is done via environment variables. Copy `.env.example` to `.env` for local development:

```bash
cp .env.example .env
```

### Required

| Variable | Description |
|----------|-------------|
| `NEO_N3_RPC_ENDPOINTS` | Neo N3 JSON-RPC endpoints (comma-separated) |
| `NEOX_RPC_ENDPOINTS` | Neo X JSON-RPC endpoints (comma-separated) |

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8080` | HTTP server port |
| `MCP_ENABLED` | `true` | Serve the public, read-only [`/mcp` endpoint](docs/bridge-mcp.md) |
| `CORS_ALLOWED_ORIGINS` | _(empty — CORS disabled)_ | Comma-separated browser origins allowed for CORS |
| `CORS_ALLOW_CREDENTIALS` | `false` | Enables credentialed CORS requests; requires non-wildcard allowed origins |
| `DB_PATH` | `./data/badger` | BadgerDB data directory |
| `STUCK_THRESHOLD_MINUTES` | `5` | Stuck operation detection threshold (minutes) |
| `HEALTH_CHECK_INTERVAL_SECONDS` | `30` | `GET /health` evaluation schedule |
| `HEALTH_RPC_FAILURE_WINDOW_SECONDS` | `120` | A chain tip RPC failing longer than this is unhealthy |
| `HEALTH_STALL_WINDOW_SECONDS` | `300` | Chain tip ahead and no indexing progress longer than this is unhealthy |
| `HEALTH_RELAY_WINDOW_MINUTES` | `30` | Source nonce ahead with no relay progress longer than this is degraded |
| `N3_VERIFY_ENABLED` | `false` | Run the N3 recovery verification worker (#46); see docs/operation-lifecycle.md |
| `N3_VERIFY_RPC_ENDPOINT` | | The one N3 node the verification reads and scans |
| `N3_VERIFY_SCAN_BUDGET_BLOCKS` | `0` | Blocks verification may fully scan over the whole run |
| `N3_VERIFY_BATCH_BLOCKS` | `100` | Blocks per committed verification batch |
| `N3_VERIFY_CONCURRENCY` | `4` | Parallel block fetches for verification |
| `DISCORD_WEBHOOK_URL` | | Discord webhook URL for alerts |
| `SMTP_HOST` | | SMTP server host |
| `SMTP_PORT` | `587` | SMTP server port |
| `SMTP_USER` | | SMTP username |
| `SMTP_PASS` | | SMTP password |
| `SMTP_FROM` | | Alert sender email address |
| `ALERT_RECIPIENTS` | | Alert recipient emails (comma-separated) |
| `NEOX_TOKEN_BRIDGE` | `0x1212...0004` | Neo X TokenBridge contract address |
| `NEOX_MESSAGE_BRIDGE` | `0x1212...0009` | Neo X MessageBridge contract address |
| `N3_NEOX_BRIDGE` | `0xbb19...13d2` | Neo N3 NeoXBridge script hash |
| `N3_MESSAGE_BRIDGE` | `0xde9c...bd11` | Neo N3 MessageBridge script hash |

Alert channels are enabled only when full config is present. Missing optional alert config disables the channel without failing startup.

## Usage

### Development Mode

```bash
cp .env.example .env
# Edit .env with your RPC endpoints
go run ./cmd/server
```

### Production Mode

```bash
go build -o bin/bridge-indexer cmd/server/main.go
NEO_N3_RPC_ENDPOINTS="https://your-n3-rpc" \
NEOX_RPC_ENDPOINTS="https://your-neox-rpc" \
./bin/bridge-indexer
```

Run the package directory (recommended) so all command files are compiled:

```bash
go run ./cmd/server
```

Run backfill mode:

```bash
go run ./cmd/server backfill
```

Recover historical lifecycle evidence and missing source operations (server stopped; see the [recovery runbook](docs/operation-lifecycle.md#recovery-command-and-runbook)):

```bash
go run ./cmd/server recover begin --chain neo_x --start 0 --target checkpoint
go run ./cmd/server recover run --chain neo_x      # bridge logs only; claims deferred
go run ./cmd/server recover claims --chain neo_x   # reconcile silent token claims
go run ./cmd/server recover status
go run ./cmd/server recover verify-preflight      # N3 verification endpoint check and scan rate (#46)
```

Run live status dashboard:

```bash
go run ./cmd/server status
```

Must be able to run as a single binary. Suitable for long-running indexing workloads.

## Backend APIs (Proposed)

### Status & Health

- `GET /health` - Operational health snapshot; see [Operational health](#operational-health)
- `GET /health/bridges` - Health per bridge type (native/token/message)
- `GET /health/delays` - Average completion times (24h/7d)
- `GET /recovery/verification` - N3 recovery verification progress (#46)
- `GET /bridges/config` - Bridge contract configuration and contract-read state on both chains, refreshed every 5 minutes (#63); see [docs/bridge-config.md](docs/bridge-config.md)

### Indexing State

- `GET /indexer/state` - Last indexed block height per chain
- `GET /indexer/status` - Current syncing status

### Operations API

- `GET /operations` - Filter by bridge type, direction (deposit/withdrawal), status (pending/completed/stuck)
- `GET /operations/{nonce}` - Full lifecycle view of a specific nonce. A nonce alone matches every bridge type and direction (and scans all operations); add `bridge_type` and `direction` for one exact identity, read by key

`executionAvailability` (`executed`, `open`, `expired`, `unknown`, `not_applicable`) and `executionDeadline` say whether an unexecuted executable message can still execute, from the deadline its destination contract recorded for it. A bounded in-server reader stores each arrived executable message's deadline once (up to 20 contract reads a minute); requests never call a chain. See the [lifecycle specification](docs/operation-lifecycle.md#execution-deadline-and-availability).

Message operations also carry the observed `message.execution_result`, the `message.result_messages` sent back for an executable message (with their relay status and whether the lookup is complete), and, for a result message, the `message.related_message` it answers. `store_result` only asks the contract to store the result; nothing sends it back automatically. See [Execution results and result messages](docs/operation-lifecycle.md#execution-results-and-result-messages).

## Architecture

### Project Structure

```text
.
├── cmd/
│   └── server/          # Application entry point
├── internal/
│   ├── alert/           # Alerting boundary (email/discord)
│   ├── api/             # HTTP API handlers
│   ├── config/          # Environment configuration
│   ├── datastore/       # Existing BadgerDB adapter
│   ├── domain/          # Shared bridge domain model
│   ├── indexer/         # Indexing module boundary
│   ├── metrics/         # Metrics module boundary
│   ├── monitor/         # Monitoring module boundary
│   └── store/           # Storage module boundary
└── docs/                # Documentation
```

### Core Components

1. **Block Indexer**: Sequential processing of Neo N3 and Neo X blocks
2. **Event Processor**: Extraction and correlation of bridge events  
3. **Health Monitor**: Detection of stuck operations and bridge states
4. **Alert Manager**: Email and Discord notification system
5. **API Server**: RESTful endpoints for data access

## Indexing Responsibilities

### Block Indexing

Index blocks sequentially on Neo N3 and Neo X. Persist:

- Last indexed block height per chain
- Expose indexed block height via API for transparency

### Event Indexing (Key Events Only)

The backend should index only essential bridge-related events, not all contract events.

For each bridge type (Native/Token/Message), indexed fields per operation:

- Bridge type
- Direction (deposit/withdrawal)  
- Nonce
- Source chain / Destination chain
- Source block height / Destination block height (if completed)
- Source transaction hash / Destination transaction hash (if completed)
- Token contract (if applicable) / Amount (if applicable)
- From address / To address
- Timestamp (source event) / Completion timestamp (destination event)

## Operational health

`GET /health` serves the latest scheduled evaluation (every `HEALTH_CHECK_INTERVAL_SECONDS`); a request never triggers chain RPC or notifications. It always answers `200` with `apiVersion` `v1`, `overallStatus` (`healthy`, `degraded`, `unhealthy`, `paused`, `unknown`), `checkedAt` (null before the first evaluation, when the verdict is `unknown`), a `summary`, `issueCount` and at most 20 `issues` (`code`, `severity` `critical`/`warning`/`unknown`, `message`, and `chain`, `bridgeType`/`direction`, `instanceId` and `since` where applicable), `chains`, `bridges` and `sync`. During the additive rollout the pre-v1 fields stay in the same response and are deprecated: top-level `status` and `updated_at`, and `bridge_type`, `status`, `deposits_paused`, `withdrawals_paused` and the completion/uptime averages in each `bridges` entry (also served by `GET /health/bridges`). They are computed per request from stored state, as before. Until `checkedAt` is set, `bridges` entries carry only these fields and zero counts.

- `chains.neo_n3` / `chains.neo_x`: `rpcStatus` (`reachable`/`unreachable`), `indexedHeight`, `tipHeight`, `gap`, `lastProgressAt` (null when unavailable) and `indexing`: `current` (idle at the tip: a gap of at most one block), `catching_up` (behind and advancing), `stalled` (tip more than one block ahead and no progress past `HEALTH_STALL_WINDOW_SECONDS`, measured from the latest of the last progress, the tip moving ahead, and the process start) or `unavailable` (no tip or indexed height).
- `bridges`: per bridge type, each direction's pause state and `relay` counts (see *Relay counts* below), and the deprecated totals `pending`, `stuck` and `stuckUnverified`.
- `sync`: `counts` (`total`, `synced`, `source_ahead`, `root_mismatch`, `unknown`) over every operated directional instance from `GET /sync/instances`, including both native and message directions without stored state (unknown, missing state) and paused directions; `worst.byDeltaNonce` (at most 10, by descending nonce delta then instance ID) and `worst.rootMismatches` (at most 10, by instance ID). Token instances keep their token pair.

### Pause state

Each check reads the pause flags of the bridge contracts on both chains with read-only calls, so pause state is current after a restart from the first check. A direction is `paused: true` when any flag that blocks its request on the source chain or its arrival on the destination chain is set (`pausedBy`, e.g. `neo_x:withdrawals`), `false` when every such flag was read unset, and `null` when a flag could not be read and none is set (`pauseUnavailable`). Each chain is read independently: a set flag on one chain pauses a direction even when the other chain cannot be read.

| Direction | Source chain (request) | Destination chain (arrival) |
| --- | --- | --- |
| Native deposit | N3 `isPaused`, `depositsArePaused`, `getNativeBridge` | Neo X `bridgePaused`, `nativeBridge` |
| Native withdrawal | Neo X `bridgePaused`, `withdrawalsPaused`, `nativeBridge` | N3 `isPaused`, `getNativeBridge` |
| Token deposit | N3 `isPaused`, `depositsArePaused`, `getTokenBridge(token)` | Neo X `bridgePaused`, `tokenBridges(token)` |
| Token withdrawal | Neo X `bridgePaused`, `withdrawalsPaused`, `tokenBridges(token)` | N3 `isPaused`, `getTokenBridge(token)` |
| Message deposit | N3 MessageBridge `isPaused`, `sendingIsPaused` | Neo X `messageBridgePaused` |
| Message withdrawal | Neo X `messageBridgePaused`, `sendingPaused` | N3 MessageBridge `isPaused` |

The deployed N3 contracts (NeoXBridge 3.0.0, MessageBridge 1.0.0) push booleans as integers: `getNativeBridge` and `getTokenBridge` return an Array whose first field, `paused`, is Integer 0 or 1. A flag is read as a Boolean or as Integer 0 or 1, from a struct with exactly the documented fields (5 native, 4 token). Any other value, a FAULT or an RPC error leaves it unavailable.

Token-pair flags pause only that pair: it is listed in its direction's `pausedInstances`, and the direction's `paused` reflects the bridge-level flags. Message execution pauses (`executingPaused`) block neither request nor arrival and are not direction pauses. A `null` pause is not confirmation of a pause: the direction counts as open and raises `pause_unavailable`. The pre-v1 `deposits_paused`/`withdrawals_paused` fields still come from Neo X pause events observed since start.

### Verdict

Conditions are evaluated for open directions and token pairs. Both chains serve every direction, so a chain condition counts while any direction is open.

Evidence on a chain is *complete* after a block when the chain is indexed to its tip and either its history coverage is proven (a verified recovery handed off to live indexing) or the block was reached by live indexing in this process (above the checkpoint first seen at startup), since live indexing is contiguous from there.

| Condition affecting an open direction | Issue | Verdict |
| --- | --- | --- |
| Chain tip RPC failing past `HEALTH_RPC_FAILURE_WINDOW_SECONDS` | `rpc_unavailable` | unhealthy |
| Chain tip ahead and indexing stalled | `indexer_stalled` | unhealthy |
| Equal nonces with different roots | `root_mismatch` | unhealthy |
| Destination nonce ahead of source, source evidence complete after its latest observation, on two consecutive checks | `destination_ahead` | unhealthy |
| No destination progress for `HEALTH_RELAY_WINDOW_MINUTES` while the source nonce is ahead, destination evidence complete after its latest observation | `relay_delayed` | degraded |
| Relay overdue: operations not arrived past the relay threshold, destination evidence complete (proven coverage, indexed to its tip) | `operations_stuck` | degraded |
| Tip RPC failing within its window | `tip_unavailable` | unknown |
| A pause flag could not be read and none is set | `pause_unavailable` | unknown |
| History coverage could not be read | `coverage_unavailable` | unknown |
| No indexed height yet | `indexer_unobserved` | unknown |
| Instance state not observed | `sync_state_missing` | unknown |
| Equal nonces, but one side has no root to compare | `sync_root_unavailable` | unknown |
| Destination ahead, but the source observation may be stale or its history incomplete, or first seen | `destination_ahead_unverified` | unknown |
| No destination progress past the relay window, but destination evidence is not complete | `relay_assessment_unavailable` | unknown |
| Arrival unverified: no arrival evidence past the relay threshold, destination evidence not complete | `stuck_unverified` | unknown |

If every direction is confirmed paused the verdict is `paused`; otherwise `unhealthy` before `degraded` before `unknown` before `healthy`.

- **Relay delay** means the destination nonce has not advanced for the relay window while the source nonce stays ahead. Any destination progress restarts the window. It is a statement about the direction's progress, not about individual operations: progress does not prove that every operation below the destination nonce arrived, and a delay does not identify which one is missing. A brief source-ahead condition shows only in `sync` during its window.
- **Relay counts** (`directions[].relay`) say what the relayer still owes each direction. They come from arrival (settlement) evidence, not the legacy status:

  | Count | Meaning | Action |
  | --- | --- | --- |
  | `awaiting` | Requested on the source chain, not arrived yet, within the relay threshold (`STUCK_THRESHOLD_*`) | None: in flight |
  | `overdue` | Not arrived past the relay threshold, and the destination chain's evidence is complete (history verified, indexed to its tip) | Investigate the relayer; on a paused direction or token pair, check the pause first (it may block arrival): no health issue and no alert there |
  | `unverified` | Past the relay threshold without arrival evidence, but the destination evidence is incomplete (unverified history, indexing behind, or a record without a lifecycle identity) | None unless verification shows it missing; whether it arrived is unknown |

  Arrived operations are excluded from relay counts. See operation history for recorded execution or claim outcomes. Health does not report them; operation history has them in `settlementStatus`, `executionStatus`, `executionAvailability` and `lifecycle`. Relay is owed for every type and direction, messages included. Neo X to N3 store-only and result messages, which never execute, stay `pending` until their N3 arrival completes them, so an unrelayed one is counted and alerted like any other. `stuck` and `stuckUnverified` are the sums of `overdue` and `unverified` over both directions. The deprecated `pending` counts the legacy pending status, which includes operations that already arrived, so it is not a relay measure. Incomplete historical coverage (N3 recovered with the event-filter locator, #46) never yields an overdue relay.
- Times since a condition began, and the live-indexing start used for completeness, are kept in memory and restart with the process.

## Monitoring & Alerting Logic

### Stuck Operation Detection

For each deposit or withdrawal:

- If a source-chain event with nonce does not appear on the destination chain
- Within a configurable time threshold (Default: 5 minutes, configurable via environment variable)
- While the destination chain is not known to be indexed to its tip (from the latest `GET /health` check), the operation stays pending and is checked again: its arrival may be in unindexed blocks
- Otherwise mark it stuck (legacy status), and alert only when missing arrival is established: no alert when arrival is verified or when the destination chain's history coverage is not proven (logged instead). A missing arrival on a confirmed paused direction or token pair (from the latest `GET /health` check) is neither marked nor alerted, as health raises no issue there; it is checked again once the pause lifts. Neo X to N3 messages are marked and alerted only when missing arrival is established; an arrived message keeps its legacy pending status
- An operation marked stuck is not checked again, so one that was not alerted (unproven coverage) does not alert later when coverage is proven; `GET /health` reports it as `operations_stuck` from then on

### Bridge Pause Detection

The backend must detect and expose:

- Bridge paused/unpaused state separately for deposits and withdrawals
- Per bridge type
- This status must be included in health APIs

`GET /health` reads the pause flags of both chains' contracts on each check; see [Pause state](#pause-state).

## Health Metrics & Aggregations

The backend must compute and expose:

- **Average bridge completion time**: Last 24 hours, Last 7 days
- **Bridge uptime percentage**: Based on successful vs failed/stuck operations  
- **Current bridge status**: Healthy/Degraded/Unhealthy per-bridge-type health summary

## Alerting System

### Supported Channels

- Email (SMTP)
- Discord (Webhook)

### Configuration Rules

- Alert channels are optional
- Each channel is enabled only if required configuration is present:
  - SMTP credentials → Email enabled
  - Discord webhook URL → Discord enabled
- Missing configuration must disable, not fail, the system

## Development

### Testing

```bash
# Run all tests
go test ./...

# Run with race detection
go test -race ./...

# Test specific package
go test ./internal/indexer
```

### Building

```bash
# Development build
go build cmd/server/main.go

# Production build
go build -ldflags="-w -s" -o bin/bridge-indexer cmd/server/main.go

# Cross-compilation for Linux
GOOS=linux GOARCH=amd64 go build -o bin/bridge-indexer-linux cmd/server/main.go
```

### Code Guidelines

- Follow standard Go conventions (`go fmt`, `go vet`)
- Use meaningful names for bridge-related concepts
- Add comprehensive tests for indexing logic
- Document all exported functions and types

## Deployment

### Production Checklist

- [ ] Configure all required RPC endpoints  
- [ ] Set up monitoring thresholds
- [ ] Configure alerting channels (Email/Discord)
- [ ] Set up log aggregation
- [ ] Configure reverse proxy with SSL/TLS
- [ ] Set up database backups
- [ ] Configure firewall rules
- [ ] Set up process monitoring (systemd/supervisor)

### Monitoring

- Health endpoints for load balancer checks
- Structured JSON logging to stdout
- Metrics exported for Prometheus (future enhancement)

## Security Considerations

- **RPC Security**: Use authenticated RPC endpoints where possible
- **API Security**: Implement rate limiting and authentication (future)
- **Data Privacy**: Bridge operations contain sensitive address information
- **Network Security**: Secure communication between components
- **Database Security**: Protect BadgerDB files with appropriate permissions

## Roadmap

### Phase 1 (Current) - Core Infrastructure

- [ ] Basic HTTP server setup
- [ ] Configuration management
- [ ] Database integration (BadgerDB)

### Phase 2 - Indexing Engine

- [ ] Neo N3 block/event indexing
- [ ] Neo X block/event indexing
- [ ] Event correlation by nonce
- [ ] Data persistence layer

### Phase 3 - Monitoring & Alerting

- [ ] Health monitoring logic
- [ ] Stuck operation detection
- [ ] Email alerting (SMTP)
- [ ] Discord webhook alerts

### Phase 4 - APIs & Production

- [ ] Complete API implementation  
- [ ] Performance optimization
- [ ] Production deployment guides
- [ ] Monitoring dashboard data

### Future Enhancements

- [ ] Frontend dashboard
- [ ] Historical analytics
- [ ] Prometheus metrics
- [ ] Kubernetes deployment
- [ ] Multi-region support

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/indexer-enhancement`)
3. Write comprehensive tests
4. Ensure all tests pass (`go test ./...`)
5. Format code (`go fmt ./...`)
6. Commit changes (`git commit -m 'Add Neo N3 event indexing'`)
7. Push to branch (`git push origin feature/indexer-enhancement`)  
8. Create Pull Request

### Development Focus Areas

- **Blockchain Integration**: Neo N3 and Neo X RPC client implementations
- **Event Processing**: Efficient parsing and correlation of bridge events
- **Monitoring Logic**: Robust health checking and alerting algorithms
- **API Design**: Clean, RESTful endpoints for operational data
- **Performance**: Optimization for continuous blockchain indexing

## Support & Resources

- **Issues**: [GitHub Issues](https://github.com/bane-labs/bridge-indexer-backend/issues)
- **Documentation**: [docs/](./docs/)
- **Neo Developer Resources**: [Neo Documentation](https://docs.neo.org/)
- **Discord**: Neo community channels for blockchain-specific questions

## License

This project is licensed under the Apache License, Version 2.0 - see the [LICENSE](LICENSE) file for details.
