# Bridge MCP tool contract

The public Streamable HTTP endpoint `/mcp` exposes four read-only tools from the indexer backend. The tools use the same query logic and datastore as the REST API. Each successful call returns a JSON object in `structuredContent` and a text item containing the same JSON for clients that only read `content`. [MCP tools specification](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)

Connect a Streamable HTTP client to the running indexer's `/mcp` URL, for example `http://127.0.0.1:18080/mcp` when `SERVER_PORT=18080`. The stateless endpoint negotiates MCP `2025-11-25` and returns JSON for POST requests. MCP request bodies have a 64 KiB limit and a five-second read deadline. Browser clients need an exact origin in `CORS_ALLOWED_ORIGINS` and can send an `Authorization` header when the deployment proxy requires it. Requests with no `Origin` header are accepted.

Each direct peer gets 25 tool calls per second with a burst of 50. IPv4 peers are keyed by address and IPv6 peers by their /64 prefix. The backend tracks up to 4096 peers and evicts the least recently seen one when the table is full. Clients connecting through the same reverse proxy share the proxy's allowance at the backend. Configure per-client access controls and rate limits at that proxy for public deployments.

`MCP_ENABLED` defaults to `true`. Set it to `false` and restart the backend to remove `/mcp` while keeping the REST routes available. A reverse proxy can block `/mcp` without a backend restart.

## `lookup_bridge_operation`

Find indexed token bridge operations by decimal nonce and transfer direction. `deposit` means Neo N3 to Neo X. `withdrawal` means Neo X to Neo N3. The decimal string preserves the full `uint64` range across clients. The server validates both the digit format and the range `0` through `18446744073709551615`.

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["nonce", "direction"],
  "properties": {
    "nonce": { "type": "string", "pattern": "^[0-9]{1,20}$" },
    "direction": { "type": "string", "enum": ["deposit", "withdrawal"] }
  }
}
```

For example, `{"nonce":"108","direction":"deposit"}` returns `{"operations":[...]}` with every indexed token pair that matches the nonce and direction, using the operation projection from `GET /operations/{nonce}?bridge_type=token&direction=...`. Each item includes the source chain, source transaction hash, token pair and lifecycle evidence. `{"operations":[]}` means the indexer has no matching token row. Native and message bridges are outside the search. `amount_format` may be derived from the configuration for newly registered pairs outside the static list. [Operation projection](../internal/api/lifecycle.go#L23)

Interpret lifecycle fields together:

| Evidence | Meaning |
| --- | --- |
| `settlementStatus=settled` | Destination arrival was observed. `settlement_tx_hash` identifies the relay transaction. |
| `executionStatus=executed` | Distribution or claim was observed. `execution_tx_hash` identifies that transaction and can differ from the relay transaction. |
| `lifecycle.claimable` with `executionStatus=not_executed` | The transfer became claimable and the available coverage supports that it was still unexecuted as of that coverage. |
| `lifecycle.claimable` with unknown execution status | The transfer became claimable. Its current claim state cannot be confirmed. |
| A status field listed in `lifecycle.unknown` | Evidence or coverage is insufficient to determine that status. |

An absent `settlementStatus` or `executionStatus` means unknown. Only an explicit `not_settled` or `not_executed` states a negative result. `executionAvailability` is `not_applicable` for token transfers. Legacy `status` (`pending`, `completed`, `stuck`) is a separate assessment. Recorded hashes include their chain and evidence metadata. [Lifecycle rules](operation-lifecycle.md)

## `get_bridge_sync`

Accepts an empty object and returns `{"instances":[...]}`. Each entry is a `DirectionalInstanceSync` with instance ID, bridge type, source and destination chains, optional token identifiers, sync status and reason. Nonces, roots and observations are included when available. An empty result is returned as `{"instances":[]}`. Like `GET /sync/instances`, the tool computes sync on each call from persisted bridge state and the cached bridge configuration. Token symbols are omitted. `amount_format` may be present, including a derived value for an unlisted pair. [Sync result](../internal/types/sync.go#L29)

`src_initial` and `dst_initial` indicate registration state at nonce zero with a zero root. An unused registered pair can appear even without an indexed event. The corresponding `src_initial_evidence` or `dst_initial_evidence` is `registration_event` when the registration was indexed and `contract_state` when confirmed by a fresh, consistent configuration snapshot. Contract-state evidence omits the registration block and observation time. A synthetic destination has status `unknown` and reason `MISSING_STATE`. [Sync computation](../internal/monitor/sync.go)

## `get_bridge_health`

Accepts an empty object and returns `{"health":{...}}` with the scheduled snapshot used by `GET /health`, including `overallStatus`, `checkedAt`, `issues`, `chains`, `bridges` and `sync` when present. Before the first evaluation, `overallStatus` is `unknown` and `checkedAt` is null. Verdicts such as `paused` and `unhealthy` are successful results. Relay counts include Neo X to Neo N3 store-only and result messages until their N3 arrival. Calling the tool reads the cached snapshot without running an evaluation or making a chain RPC. [Health result](../internal/types/health.go#L38)

## `get_bridge_config`

Accepts an empty object and returns `{"config":{...}}` with the cached `GET /bridges/config` snapshot for the native, token and message bridges on both chains. Each section reports `fresh`, `stale` (last successful values), `unavailable` or `pending`. Contract-read state is separate from indexed state. It supplies `contract_state` evidence for initial sync rows when fresh, consistent reads confirm an unused registered side. The snapshot also supplies amount formats for unlisted pairs. Calling the tool leaves the refresh schedule intact and makes no chain RPC. [Configuration result](../internal/types/bridge_config.go)

The three no-argument tools advertise `{"type":"object","additionalProperties":false}` as their input schema.

## Errors and verification

Malformed protocol requests and unknown tools return JSON-RPC errors. Invalid tool arguments and query failures return MCP tool errors with `isError: true` and a short actionable message. Query failures use a generic public message that omits internal datastore details. Missing records and unknown statuses are successful query results. [MCP tool errors](https://modelcontextprotocol.io/specification/2025-11-25/server/tools#error-handling)

Operation lookup currently covers the token bridge in both directions and starts from a nonce, like the REST lookup. Lookup by source transaction hash and the native and message bridges are not yet supported. [REST lookup](../internal/api/api.go#L228)

Run `go test ./internal/api -run 'TestBridgeMCP|TestGetBridgeConfig'` to verify discovery, tool calls and REST parity for operation lookup and bridge configuration. The lifecycle and sync tests cover additional cases for recorded claims and unknown sync instances.
