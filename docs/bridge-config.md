# Bridge configuration

`GET /bridges/config` returns the configuration of the native, token and message bridges on Neo N3 and Neo X, and the contract-read state their configuration getters return ([#63](https://github.com/bane-labs/bridge-indexer-backend/issues/63), [frontend #7](https://github.com/bane-labs/bridge-indexer-frontend/issues/7)). The Swagger schema `types.BridgeConfig` and the field comments in `internal/types/bridge_config.go` are the contract. [`fixtures/bridge-config-mainnet-response.json`](fixtures/bridge-config-mainnet-response.json) is a complete mainnet response.

## Refresh

- **Schedule.** A collector refreshes an in-memory snapshot at startup, every 5 minutes, and as soon as an indexer decodes a configuration event of a watched contract (#68): a token registration, a pause or unpause, or a configuration change. On N3 that is `TokenRegister`, `NativeBridgeSet` and every `*Pause`, `*Unpause` and `*Change` notification; on Neo X, any log that is not a transfer, claim, root update, message, store, execution or `Fund` event. Each event carries its chain and block height:
  - **Follow-up refreshes:** they continue, coalesced and at least 15 seconds apart, until a complete refresh of that chain reads at or above that height. This matters because with several endpoints the first refresh may reach a node that is still behind.
  - **Bounded retries:** an event is retried at most 20 times (about 5 minutes); after that the schedule continues on its own.
  - **Events already read:** an event at or below a height any refresh has read needs no refresh, for example one decoded while the indexers catch up. That refresh read its state; a section that failed there shows as `stale` until the next refresh.

  So a newly registered token appears shortly after the indexer reaches its registration block, not up to 5 minutes later. One exception: Neo X `setNativeBridge` emits no event, so the native bridge's one-time setup is seen by the scheduled refresh. Each chain has its own 2-minute limit per refresh, so an outage of one chain does not fail the other. Requests only read the snapshot and never call a chain.
- **Persistence.** None. After a restart every read is `pending` until the first refresh.
- **Other endpoints.** The indexed state is unchanged, and contract-read state is not indexed state. Two links use this snapshot, both from the first refresh after startup:
  - **Amount formats:** an `amount_format` derived for a token pair without a configured entry (see [amount format](amount-format.md#pairs-not-in-the-table)) is shown on `/operations` and `/sync/instances`.
  - **Unused registered token sides (#72):** a token side with no stored state, whose pair's latest read is `consistent` and whose own token bridge reads nonce 0 with the zero root, is shown by `/sync/instances` and `/health` as the registration's initial state (`*_initial_evidence: contract_state`, no block or time). See [operation lifecycle](operation-lifecycle.md#token-pairs-from-their-registration-69).
  - `/health` stays the pause and relay assessment.
- **Calls per refresh.** With today's two token pairs:
  - N3: 8 invocations (`getNativeBridge`, `getMessageBridge` with `isPaused`, `sendingIsPaused` and `executingIsPaused`, `getRegisteredTokens`, `getTokenBridge` × 2), plus `getblockcount` once per configured N3 endpoint.
  - Neo X: 9 calls (`eth_blockNumber`, `nativeBridge()`, `messageBridgeState()`, `executionManager()`, `registeredTokens(0..2)`, `tokenBridges` × 2).
  - Token `symbol()` and `decimals()`: read until known, so about 10 calls once per process.

## Reads

Every section has a `read`.

| `status` | Meaning |
| --- | --- |
| `fresh` | Read in this chain's latest refresh. |
| `stale` | The latest refresh failed for this section. The values are the last good ones, from `last_success_at` and `as_of`. |
| `unavailable` | Never read successfully. `config` and `contract_state` are null. |
| `pending` | No refresh has run yet. |

`error` gives the latest failure: `rpc_error`, `reverted`, `fault`, `decode_error`, `height_unavailable` or `discovery_incomplete`. It never contains RPC text. A response that does not have the exact layout of the deployed contracts is a `decode_error` and is never partly read. Each message section succeeds or fails as a whole: the two Neo X calls, and on N3 `getMessageBridge` with the three pause getters. A pause flag that cannot be read therefore never appears as `false`: the section is `stale` with its last good flags, or `unavailable` with `contract_state: null`. `chains.*.last_complete_success_at` is the last refresh in which every section of that chain was read.

## Snapshot guarantees

- **Neo X:** every call of one refresh runs at block `as_of.height` (`height_kind: block`), so sections read in that refresh are mutually consistent.
- **N3:** each section is a single invocation, so it is internally consistent. Invocations run on the latest state of whichever pooled endpoint answers, so one refresh can span blocks. `as_of.height` (`height_kind: at_least`) is a lower bound: before the invocations the collector reads `getblockcount` from every configured N3 endpoint and takes the lowest. N3 blocks are final and a node's height only grows, so no later invocation runs below that height. An endpoint that balances over several nodes counts as one endpoint here, so the bound holds only if those nodes do not lag each other. While any configured N3 endpoint is unavailable, the bound cannot be read, so every N3 section (bridges, registry and token sides) becomes `stale`, or `unavailable` before its first read, with `height_unavailable`, even though indexing continues. Skipping that endpoint is not an option: invocations still reach it once it answers, and it may then lag the others.
- **Across chains:** N3 and Neo X are read independently. Values shown side by side, such as deposit nonces, are not an atomic cross-chain comparison, and a difference may be a relay in flight.

## Units

- **Amounts** are `{raw, asset, decimals}`:
  - `raw` is the exact integer the contract stores, as a string.
  - `asset` is `{chain, kind, contract, symbol}`, and only `chain` + `contract` identifies it. `kind: native_coin` is Neo X's native GAS, which has no contract.
  - `decimals` and `symbol` come from the token's own `symbol()` and `decimals()`. They are null while unknown, are never guessed, and a symbol never identifies an asset. Neo X native GAS has no contract to read: its 18 decimals and the symbol `GAS` are fixed by definition of the native currency.
  - A token side's `metadata.read_at` is when the latest of its `symbol` and `decimals` was read.
  - The decimal value is `raw / 10^decimals`.
- **Fees:**
  - On N3, fees are paid in N3 GAS (`0xd2a4cff31913016155e38e474a2c06d08be276cf`).
  - On Neo X, fees are paid in native GAS.
  - Token bridges never charge fees in the bridged token. For the native bridge, the fee asset and the bridged asset are both GAS.
- **Limits:** min and max are in that chain's units of the bridged asset, before scaling.
- **`decimal_scaling_exponent`** is the contract's `decimalScalingFactor`. It is a base-10 exponent, not a multiplier: an amount on that chain is the shared event amount × 10^exponent. A Neo X withdrawal must also be a multiple of 10^exponent. For example, NEO has 0 decimals on N3 and 18 on Neo X, with Neo X exponent 18. See [amount format](amount-format.md).
- **`execution_window`** is in milliseconds on N3 and seconds on Neo X. It is the current setting, which applies to messages stored after it was set. Each message's recorded deadline (`executionDeadline`, #55) stays authoritative, and this endpoint never feeds operation expiry.
- **Directions:**
  - N3: `deposit_state` and `neo_to_evm_state` are outgoing; `withdrawal_state` and `evm_to_neo_state` are incoming.
  - Neo X: the reverse.

## Message pause flags

`message.neo_n3.contract_state` and `message.neo_x.contract_state` carry the same three contract-read flags. They are independent; `/health` stays the pause and relay assessment.

| Field | N3 getter | Neo X `messageBridgeState()` field | Blocks |
| --- | --- | --- | --- |
| `paused` | `isPaused()` | `paused` | Sending, and storing messages that arrive from the other chain. On N3 it also blocks execution; on Neo X it does not. |
| `sending_paused` | `sendingIsPaused()` | `sendingPaused` | Sending from this chain only. |
| `executing_paused` | `executingIsPaused()` | `executingPaused` | Executing messages that have arrived on this chain. Not a relay pause: arrival is governed by `paused`. |

## Token registries and pairs

**Discovery** reads each chain's registry. It is `complete` only at the verified end:

- N3: `getRegisteredTokens` returns the whole list in one call.
- Neo X: `registeredTokens(i)` is read for i = 0, 1, … until it reverts with empty data (JSON-RPC code 3, data `0x`), which is the array getter's bounds check as the mainnet capture shows.

Every other outcome is `incomplete`, with the cause in `discovery_error`:

| `discovery_error` | Cause |
| --- | --- |
| `rpc_error` | An RPC failure, including a revert with another code. |
| `reverted_unexpected` | A revert that carries data, or an N3 FAULT. |
| `decode_error` | The response could not be decoded. |
| `bound_reached` | More than 64 tokens. |

An incomplete discovery is never taken as the end. The read becomes stale or unavailable, and `tokens` stays the last complete list. Pair getters are still read for that list, for the tokens this discovery found and for every token read before, so a side found by an earlier, longer discovery is refreshed too: it is fresh only when read in this refresh, and stale with its last good values otherwise. A complete discovery drops the sides of tokens it no longer lists.

**Pairs.** There is one pair per (N3 token, Neo X token) that either chain's pair getter names. Each side's `counterpart_token` is that contract's view.

| `consistency` | When |
| --- | --- |
| `consistent` | Both sides are fresh and name each other. |
| `mismatch` | Both sides are fresh and one names another token. |
| `one_sided` | One side is fresh, and the other chain's fresh, complete registry lacks its counterpart. |
| `unknown` | A side is stale or unavailable, or the other registry is not both fresh and complete. |

Stale and fresh values never confirm a pair: a side or registry confirms only when its `last_success_at` is its chain's latest `last_attempt_at`. `consistency_reason` gives the rule that applied.

## Fixtures

- **Capture:** [`fixtures/bridge-config-mainnet-capture.json`](fixtures/bridge-config-mainnet-capture.json) holds the request and response of every read-only call to the deployed contracts on both mainnets, with provenance in `_source`.
- **Mainnet test:** the tests replay the capture and compare the result with the mainnet response.
- **Synthetic tests:** these alter single answers and are labelled as synthetic. They cover failed refreshes, startup, partial failures, discovery failures and the bound, mismatched and one-sided pairs, decoding, and metadata.
