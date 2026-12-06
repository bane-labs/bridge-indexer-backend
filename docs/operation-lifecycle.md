# Settlement and execution

## Implementation status: Neo X and Neo N3 decoder batches

The datastore now has additive `lifecycle:v1:*` records keyed by bridge type,
direction, nonce, and (for tokens) both token contracts. They preserve distinct
positive observations for settlement, distribution, claimability, claim,
execution, and message type, each with its own chain/transaction/block position,
contract, implementation and optional original result payload. A repeated
observation is idempotent; contradictory evidence is rejected. Observations
can arrive before the source operation. No legacy `op:*`, status index,
completion timestamp, or destination transaction is migrated or rewritten.
Missing sidecars and absent individual facts mean **unknown**.

Separate `lifecycle_recovery:v1:*` manifests store each chain's watched
contracts, implementation ranges, evidence paths, inclusive replay bounds in
that chain's own heights, every target and its hash, and the contiguous
watermark/hash. The `recover` command replays ranges through the live decoders
and commits each range with its watermark in one transaction; see
[Recovery command and runbook](#recovery-command-and-runbook). A contiguous
manifest alone does not certify claim coverage or enable any negative
conclusion: unresolved claim records and Neo X claim trace gaps inside the
bounds keep it incomplete.

The Neo X live indexer writes decoded destination events, Neo X message
source types and verified direct and indirect silent token claims with its
normal checkpoint. Blocks, receipts and watched events use standard RPC and
are required: a failed fetch, malformed watched event, conflicting evidence or
failed write prevents checkpoint advancement. `debug_traceBlockByNumber` call
trees are optional enrichment, needed only for indirect claims (see
[Neo X claim trace gaps](#neo-x-claim-trace-gaps)). Each successful indirect
claim requires successful ancestors and a successful outer receipt. Only the
verified historical silent-claim implementation is enabled;
another implementation stops processing a correlated claim until verified.
Claims without an observed earlier claimable retain unknown outcome and require
historical recovery. The sole checked-in message bridge release artifact (v1.0.0)
declares `Execution(uint256,(bool,bytes))`. No verified deployed ABI for the
old indexer signature `Execution(uint256,uint8)` has been identified, so an
observed event with that signature stops the checkpoint instead of interpreting
it as the tuple. These limits mean the live checkpoint does **not** certify
complete historical coverage. The N3 live indexer now records received roots,
distribution, claimability, emitted claims, and typed or chunked message
execution atomically with its checkpoint and legacy updates. It fetches
application logs for every transaction, including indirect calls. Missing logs
and malformed watched notifications stop the checkpoint. A committed token claim
without a verified claimable pair is retained as an unresolved notification
alongside the checkpoint; its lifecycle claim stays unknown until recovery.
A received root replaces synthetic
destination state (at any nonce since #54). No public API fields or alert and webhook rules change.
Historical recovery tooling exists; a verified production recovery and cutover
remain prerequisites to the public projection and relay-stuck precedence.

This document records the lifecycle contract adopted for backend issues [#28](https://github.com/bane-labs/bridge-indexer-backend/issues/28) and [#29](https://github.com/bane-labs/bridge-indexer-backend/issues/29), and frontend issues [#9](https://github.com/bane-labs/bridge-indexer-frontend/issues/9) and [#17](https://github.com/bane-labs/bridge-indexer-frontend/issues/17). It specifies the implementation to follow. The current operation API still exposes the legacy completion model.

## Contents

- [Lifecycle rules](#lifecycle-rules)
- [Event mapping](#event-mapping)
- [API and compatibility](#api-and-compatibility)
- [Frontend presentation](#frontend-presentation)
- [Recovery and verification](#recovery-and-verification)
- [Contract evidence](#contract-evidence)

## Lifecycle rules

Settlement records arrival on the destination chain. Execution records the applicable destination action. Preserve each observation's chain, block height, transaction hash, event position, and block timestamp independently.

| Operation | After arrival | Final destination observation |
| --- | --- | --- |
| Native/token distributed during relay | Settled and executed | Distribution in the relay transaction |
| Native/token made claimable | Settled and not executed | A later successful claim |
| Executable message | Settled and not executed | Committed message execution |
| Store-only or result message | Settled, execution inapplicable | Arrival itself satisfies the operation's delivery requirement |

An execution event records that the message bridge executed the message. It does not promise that every target call succeeded. Preserve the contract's result payload. A Neo X result with `success = false` (a call that was allowed to fail) is still executed, and so is any N3 return value, including `false`. A reverted transaction or N3 FAULT execution establishes no lifecycle transition. Neither does an N3 bridge call whose exception an outer script catches: the transaction may end in HALT, but the faulted call's storage changes and notifications are discarded, so no Execution event remains. This follows the contracts' executable-state behavior, rather than interpreting the result as an arrival signal.

A source event alone establishes a request. This applies equally to executable, store-only, and result messages. The synthetic destination records used by the legacy implementation are bookkeeping and cannot establish arrival in the new lifecycle.

Directional sync compares requested nonce/root with received nonce/root for the same directional instance. Native and message instances are chain-direction-specific. Token instances also include both token contracts. An execution or claim must not replace the received root or the original settlement transaction/time. Compare roots by bytes, accepting their existing hexadecimal prefix and casing representations.

Apply lifecycle facts monotonically. A duplicate or older arrival must not reverse execution, and a later claim must not replace settlement provenance. Source and destination indexers may observe operations in either order. Retain destination observations until their source operation is available. Distinguish operations with equal nonces on different token pairs.

The monitoring threshold applies to missing arrival. Settlement observations govern the relay-stuck detector even while legacy fields retain their old projections. Apply these rules in order.

1. Confirmed settlement suppresses relay-stuck classification and alerts, including reminders, even when legacy `status` is `pending` or `stuck`. Remove any corresponding internal relay-overdue marker. Preserve the compatibility status independently. An operation awaiting a user claim or message execution after arrival cannot become relay-stuck.
2. Without confirmed settlement and with incomplete recovery or live observation coverage, treat relay-overdue assessment as unavailable. Do not mark the operation newly stuck or send/repeat an operation-stuck alert from its legacy status. Report incomplete coverage through recovery progress and logs. Resume assessment only after the applicable destination interval is verified complete.
3. With complete destination coverage and no settlement, apply the existing per-bridge threshold to the source timestamp. Before sending, recheck settlement and coverage atomically with the overdue transition so concurrent arrival cannot generate a stale alert.

Keep the current message-withdrawal alert exemption during this rollout. Clearing an overdue marker does not introduce a new resolved-webhook notification in this step. General liveness alerting remains covered by backend #15 and its follow-up. Test confirmed settlement with each legacy status and incomplete coverage both before and after a previously sent alert.

## Event mapping

The mappings below come from the official contract interfaces and implementations linked under [Contract evidence](#contract-evidence). An event declaration alone does not establish that an implementation emits it. Associate observations with the deployed implementation at their transaction position, chain, direction, and token pair. Events in committed transactions and verified successful claim calls establish observations.

### Neo N3 to Neo X

| Chain and event | Fact |
| --- | --- |
| N3 `NativeDeposit` / `TokenDeposit` | Source request, source nonce/root and token-pair identity |
| Neo X `NativeDepositRootUpdate` / `TokenDepositRootUpdate` | Destination received nonce/root and relay transaction/time |
| Neo X `NativeDeposit` / `TokenDeposit` | Distribution for the operation in the relay transaction, execution recorded |
| Neo X `NativeClaimable` / `TokenClaimable` | Arrival with funds available to claim, execution outstanding |
| Neo X `NativeClaim` | Execution through claiming, original settlement retained |
| Neo X verified successful `claimToken(address,uint256)` call | Token execution through claiming for implementations that omit `TokenClaim`, original settlement retained. See the claim evidence rules below. |
| N3 `MessageSend` | Source message request, type, nonce/root, metadata and raw message bytes |
| Neo X `NeoToEvmRootUpdate` | Destination received message nonce/root and relay transaction/time |
| Neo X `Store` | Per-message arrival and metadata |
| Neo X `Execution` | Execution of the stored executable message and its result |

### Neo X to Neo N3

| Chain and event | Fact |
| --- | --- |
| Neo X `NativeWithdrawal` / `TokenWithdrawal` | Source request, source nonce/root and token-pair identity |
| N3 `NativeWithdrawalRootUpdate` / `TokenWithdrawalRootUpdate` | Destination received nonce/root and relay transaction/time |
| N3 `NativeWithdrawal` / `TokenWithdrawal` | Distribution for the operation in the relay transaction, execution recorded |
| N3 `NativeClaimable` / `TokenClaimable` | Arrival with funds available to claim, execution outstanding |
| N3 `NativeClaim` / `TokenClaim` | Execution through claiming, original settlement retained |
| Neo X `MessageSend` | Source message request, type, nonce/root, metadata and raw message bytes |
| N3 `EvmToNeoRootUpdate` | Destination received message nonce/root and relay transaction/time |
| N3 `Store` | Per-message arrival and metadata |
| N3 `Execution` | Execution of the stored executable message and its result, potentially chunked |

Root updates describe batch receipt. Preserve the exact checkpoint root from that event. Correlate the accompanying per-operation distribution, claimable, and storage events by nonce and token identity. A later claim provides execution provenance, rather than a substitute relay timestamp. All events in one transaction must be combined before publishing its lifecycle state.

The contracts require consecutive incoming nonces when accepting a batch. A received checkpoint can establish coverage for the corresponding source requests, while each operation's outcome comes from its own events. Recovery must find the original covering relay transaction instead of assigning a later checkpoint's transaction to every historical operation.

### Deployed bridge versions

The decoders follow the implementation active at each event's height. Activation heights were established from chain state: the N3 ContractManagement update counter and NEF checksum at historical state roots, and the Neo X EIP-1967 implementation slot cross-checked against the proxies' `Upgraded` logs. All transactions succeeded.

| Chain and contract | Version | Active from | Transaction | Identity |
| --- | --- | --- | --- | --- |
| N3 Bridge `0xbb19cfc8…13d2` | 1.0.0 (probable) | 5,751,638 (2024-07-25) | `0x36f6e022…cb03` | ABI matches tag 1.0.0; no artifact, byte identity unproven |
| | 2.0.0 | 6,304,759 (2024-11-06) | `0xb5956dc2…3b27` | NEF byte-identical to `release-artifacts/token-bridge/2.0.0` |
| | 3.0.0 | 6,877,325 (2025-02-24) | `0xc36c411e…c788` | NEF byte-identical to the 3.0.0 release |
| N3 MessageBridge `0xde9cc59d…bd11` | message-bridge/1.0.0 | 8,328,582 (2025-11-12) | `0xb3b44355…6309` | NEF byte-identical to the release |
| Neo X Bridge `0x1212…0004` | 1.0.0 | genesis | — | byte-identical to the 1.0.0 artifact |
| | 2.0.0 | 655,999 (2024-11-06) | `0xd39df0ed…4d3e` | executable code identical (own-address immutable and metadata hash differ) |
| | 3.0.0 | 1,772,382 (2025-02-24) | `0x6b02b68e…cb08` | identical apart from the own-address immutable |
| Neo X MessageBridge `0x1212…0009` | placeholder | genesis | — | upgrade-only stub without events; no tagged ABI applies |
| | message-bridge/1.0.0 | 4,721,793 (2025-11-13) | `0xca1d72c9…a349` | executable code identical |

Before 3.0.0 both chains named the native (GAS) bridge events `Gas*`: `GasDeposit`, `GasDepositRootUpdate` (Neo X), `GasClaimable`, `GasClaim`, `GasWithdrawal`, `GasWithdrawalRootUpdate` (N3), and `GasBridgePause`/`GasBridgeUnpause`. 3.0.0 renamed them `Native*`. Fields and their order, the 8-decimal event amounts and the root events are unchanged, the nonce sequences continue (Neo X deposits 1–1316 then 1317, withdrawals 1–440 then 441), and both families decode to the native bridge type. On-chain emission was verified for every `Gas*` operation event except `GasClaim`, which was never emitted on Neo X. On mainnet, for the contracts above, a `Gas*` event at or after the 3.0.0 height, a `Native*` event before it, an N3 bridge notification before its deployment, or a Neo X MessageBridge log while the placeholder was active stops the range. The network is identified by Neo X `eth_chainId` (mainnet 47763) and the N3 network magic (mainnet 860833102). Neo X testnet uses the same native contract addresses with a different upgrade history (for example, a `NativeDepositRootUpdate` at testnet block 1,732,185, below mainnet's 3.0.0 height), so on any other network, and for any other contract address, both families are accepted without height rules. Token events are unchanged across versions. `claimToken` emits no bridge event in any version, while native claims emit `GasClaim`/`NativeClaim`.

### Decoder details

- Preserve contract-version event signatures during historical replay. The Neo X interface at the pinned revision declares `Execution(uint256,(bool,bytes))`. The current indexer listens for `Execution(uint256,uint8)`. Resolve the ABI applicable to each deployment/version and support historical versions established by chain evidence. Do not treat these signatures as interchangeable.
- Decode N3 executable metadata using its serialized representation and Neo X metadata using its ABI representation. Map `EXECUTABLE` / `STORE_ONLY` / `RESULT` to public `execute` / `store` / `return`.
- N3 `Execution` has fields `(Nonce, NumberOfChunks, Index, Result)`. When `NumberOfChunks = 1`, require `Index = 0` and preserve `Result` as its original typed VM stack item, including arrays, integers, booleans, nulls, and byte strings. Do not require bytes or deserialize that item again. A one-event byte-string result is also a typed result, rather than a serialized multi-chunk payload.
- When N3 `NumberOfChunks > 1`, each result is a byte-string slice of a serialized VM result. Group by chain, emitting contract, transaction, and nonce. Deduplicate identical replayed event identities first. Require a consistent positive count and exactly one slice for every index `0..count-1`, concatenate in index order, and deserialize once using N3 VM serialization. Keep the original slices as provenance and create one execution observation. Missing, conflicting duplicate, inconsistent, or out-of-range chunks prevent checkpoint advancement for the affected work. Tests must exercise typed single-event results and multi-event serialized results through the real notification decoder, plus malformed chunk groups.
- A recognized event with invalid fields, an unavailable required application log, or a failed persistence operation must prevent checkpoint advancement for that work unit. Unrelated events can be ignored. A transaction-script prefilter must not discard indirect calls that emit watched events.

### Neo X token claim evidence

The pinned `BridgeImpl.claimToken` checks that a claimable record exists, deletes it, and calls `SafeERC20.safeTransfer` to its stored recipient. It emits no `TokenClaim`. A successful claim must therefore be detectable even if the bridge emits no log in that transaction.

For this implementation, require a successful receipt and an ABI-decoded call to the bridge's `claimToken(address,uint256)`, using the implementation active at that call. A direct top-level call is established by the transaction's destination and input. An indirect call requires a successful call trace identifying the bridge call and its token/nonce arguments, with successful ancestors and outer receipt. Match the instance and token/nonce to the prior claimable observation. The caller need not be the recipient. The pinned function's successful completion proves consumption of that claimable and a non-reverting safe transfer. Record the containing transaction as `execution_tx_hash`, with the call position as provenance.

Where the token emits a matching ERC-20 Transfer, retain its bridge sender, stored recipient, amount, and log position as corroborating evidence. A Transfer by itself cannot identify a claim nonce. A missing latest claimable record cannot identify the historical claim transaction. Neither is sufficient alone. For a different deployment version, use its verified claim implementation and emitted events. Accept `TokenClaim` only for a version known to emit it, and deduplicate event and call evidence from the same execution.

Live processing and recovery must inspect successful transactions/calls as well as bridge-emitted logs. Cover indirect claims through traces or equivalent verified historical execution evidence. Unsupported implementation versions, missing required traces, and uncorrelated claims remain unresolved and block execution-coverage completion. They must not be classified `not_executed` merely because no `TokenClaim` was found.

### Neo X claim trace gaps

Normal indexing must work with standard RPC. A direct top-level `claimToken` call is fully established by the block's transaction, its successful receipt and the historical implementation lookup, so it is recorded without a trace. An indirect call is visible only in a call trace. When the active endpoint cannot trace a block, the indexer still commits that block's events, receipts and direct claims, and records the block in a `lifecycle_unresolved:v1:neo_x:claim_trace:<from>` range in the same transaction as the checkpoint. The range's reason is `trace_unsupported` (JSON-RPC -32601), `trace_unavailable` (request failed), or `trace_invalid` (trace inconsistent with the block). Blocks without transactions need no trace.

- A gap means indirect claim outcomes in those blocks are unknown. Transaction success alone never establishes a claim, and a missing claim in a gap is never `not_executed`. `Store.NeoXClaimCoverageGaps(from, to)` must be empty, in addition to verified recovery coverage, before any negative claim conclusion for that interval.
- The Neo X client sends one trace request per attempt, without retry or failover. A -32601 answer is cached for the responding endpoint URL only and re-probed every 10 minutes; another endpoint reached by failover is still traced. After one failed trace request, the rest of that range is recorded as a gap instead of retried.
- While the live indexer is idle, it traces the lowest gap block, re-derives every claim in it with the same decoder, and atomically writes those observations and removes the block from the gap (`ResolveNeoXClaimTraceGap`). Failures keep the gap and back off for a minute. Enrichment never moves or resets the live checkpoint, and reapplying an already stored claim is idempotent. Gaps can be drained later by adding a tracing endpoint to `NEOX_RPC_ENDPOINTS`; no checkpoint reset or database wipe is needed.
- Historical recovery on Neo X is event-only by default and records each range as a `claims_deferred` gap; claim reconciliation (below) resolves them. Live trace enrichment skips `claims_deferred` gaps.

A future enrichment source, such as a node-specific event plugin that reports `claimToken` calls, fits at the same point as the trace. It must report every successful bridge `claimToken` call in a block, with its call position and successful ancestors, so that it proves complete claim coverage for that block. It then feeds the same claim decoder and resolves the same gap records. A source that can only confirm some calls may add positive claim observations but cannot remove a gap. No source may become a prerequisite for advancing the normal checkpoint.

The captured [successful token claim fixture](fixtures/neox-token-claim-without-event.json) contains the raw claim transaction, successful receipt, preceding root-update/claimable receipt, and historical EIP-1967 implementation lookup. It covers Neo X token `0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f`, nonce 108. The claim transaction `0xeba5f8409858a106934f567f9562e5ab9269835d938a6f64d0031a3ccfb04ab4` emits one token Transfer and zero bridge logs. Its sender differs from the claimable recipient. Tests must mark it executed, preserve settlement transaction `0xf81aeb05ae05142e69eb61414cfdfcc8b947ac0019357ce9dddb3d1fb64c29f3`, and link the claim transaction separately. Include negative variants for a reverted receipt, unrelated Transfer, mismatched token/nonce, and a failed ancestor call in an indirect claim trace. The implementation resolved for the fixture has verified source with the same silent `claimToken` behavior. [Historical implementation](https://xexplorer.neo.org/address/0x671bcb1b24e75a37adb283ffa509620c02eb35c6?tab=contract)

## API and compatibility

Add these operation fields to the existing list and single-nonce responses. The mixed casing below intentionally follows backend #29.

| Field | Value |
| --- | --- |
| `settlementStatus` | `settled` or `not_settled` |
| `settledAt` | Block timestamp of original destination arrival, or `null` |
| `settlement_tx_hash` | Original destination arrival transaction, or `null` |
| `executionStatus` | `executed`, `not_executed`, or `null` for store/result messages |
| `execution_tx_hash` | Distribution, execution, or claim transaction, or `null` |
| `message.type` | `execute`, `store`, or `return`, present for messages |

Native operations use the same execution fields as token operations. A new, unrelayed asset operation or executable message has `settlementStatus = not_settled`, `executionStatus = not_executed`, and null destination provenance. Store/result messages have null execution status and hash before and after arrival. Immediate distribution can have identical settlement and execution transaction hashes.

### Implemented projection

`GET /operations` and `GET /operations/{nonce}` return every legacy field unchanged and add, per operation:

| Field | Meaning |
| --- | --- |
| `settlementStatus` | `settled` when arrival evidence exists (root update or per-message Store on the destination chain). `not_settled` only when destination coverage is proven (see below). Absent: unknown. |
| `settledAt`, `settlement_tx_hash` | Block time and transaction of the original arrival. Present with `settlementStatus`; null when `not_settled`. Never replaced by a later claim or execution. |
| `executionStatus` | `executed` with distribution, claim or message execution evidence, whatever the message's result: a Neo X result with `success = false` (an allowed failure) or any N3 return value, including `false`. `not_executed` only when coverage proves the absence. `null` for store and result messages: execution does not apply. Absent: unknown. |
| `execution_tx_hash` | The distribution, claim or execution transaction. Present with `executionStatus`; null unless executed. It can equal `settlement_tx_hash` for immediate distribution. |
| `executionAvailability` | Whether the operation can still execute: `executed`, `open`, `expired`, `unknown` or `not_applicable`. Always present. See [Execution deadline and availability](#execution-deadline-and-availability). |
| `executionDeadline` | The execution deadline the destination contract recorded for this executable message (RFC 3339, UTC; N3 keeps milliseconds). Null when execution does not apply (assets, store and result messages). Absent: unknown, also listed in `lifecycle.unknown`. |
| `message` | Message operations: `type` (`execute`, `store`, `return`; absent when unknown), `metadata_hex`, decoded `metadata` (`timestamp` in Unix seconds, `sender`, `store_result` or `related_message_nonce`) and `metadata_source` (`source` MessageSend or `destination_store`). Metadata uses the emitting chain's encoding: ABI on Neo X, StdLib serialization on N3. The metadata timestamp's unit follows the message's origin chain, whichever chain encoded it: N3 sets `Runtime.getTime()` milliseconds and Neo X sets `block.timestamp` seconds, and the relayer copies the value into the destination Store metadata. The API converts N3-origin (deposit) timestamps to seconds by truncation; the exact milliseconds remain in `metadata_hex`. `metadata.sender` is published only from source MessageSend metadata, written by the origin chain's contract: the Neo X address, or the N3 script hash in its usual (little-endian) hex. Destination Store metadata is re-encoded off-chain by the relayer, so its sender byte order is unverified and the sender is omitted (the bytes remain in `metadata_hex`). `raw_hex` is the message argument of the source MessageSend (not its metadata and not an execution result), hex with `0x` prefix; `"0x"` is an observed empty message, and absent means unknown (also listed in `lifecycle.unknown` as `message.raw_hex`). `raw_evidence` is that MessageSend event (chain, contract, block, transaction, position; no payload), present with `raw_hex`. Also `execution_result`, `result_messages` and `related_message`: see [Execution results and result messages](#execution-results-and-result-messages). |
| `lifecycle` | The evidence behind the fields: `settlement`, `distribution`, `claimable`, `claim` and `execution`, each with kind, chain, contract, implementation, block height and hash, transaction, block time, position and payload (claimable recipient/amount, execution result), or null. Also `execution_deadline`, the provenance of `executionDeadline` (`chain`, `contract`, `method`, raw `value` with its `unit`, `executed_at_read`, `read_at`, and the `settlement_tx_hash` that stored it), or null; `coverage` of the destination chain (`proven`, `proven_through`, its block time `proven_through_time` when the checkpoint recorded one, and a `reason` when unproven; `index_trusted` is retained for compatibility and no longer set, because index-located ranges never count as coverage), and `unknown`, the projection fields that are absent for lack of evidence or coverage. |

Rules:

- Values come only from lifecycle evidence. Legacy `status`, `dest_tx_hash`, `completion_timestamp`, `amb_message_type` and synthetic directional state are never used. A legacy-completed operation without evidence stays unknown.
- Each operation is read by its direction and exact token pair. A legacy token record without both token contracts has no lifecycle identity: its coverage is reported unproven, so its fields stay unknown even after handoff.
- Negative conclusions (`not_settled`, `not_executed`) require proven destination coverage: a complete recovery from the bridge deployment, recorded with `recover handoff` (live checkpoint equal to the target), with the live checkpoint at or beyond it. Coverage then extends to the live checkpoint. Once a chain is handed off, a live indexer starting without a checkpoint refuses a start block beyond the handoff height + 1, so live indexing cannot skip blocks after it. For a claimable, `not_executed` additionally requires no unresolved claim of that operation and, for Neo X token claims (silent `claimToken`), no claim gap since the claimable. Until then, before, during and after an incomplete recovery, those fields are absent and listed in `lifecycle.unknown`. Production recovery has not run, so today every negative is unknown.
- Message type comes from the source MessageSend evidence, or else from the destination Store metadata. That metadata is encoded by the relayer, but the destination contract acts on its type (it stores the message as executable or not), so the type is authoritative there; only its sender byte order is unverified. When neither is available the type is unknown, and so is execution unless `Execution` evidence exists (only executable messages execute).
- Requests read one lifecycle key per returned operation (plus one deadline key per message) and the destination coverage once per chain; the Neo X claim gaps and the unresolved N3 claims (both normally empty after recovery) are each read at most once per request, and only for a token claimable that could be `not_executed`. No RPC is made.
- Raw message bytes are only read from the source MessageSend event; the destination Store event does not carry them, and they are never inferred. They are stored as a separate `message_payload` lifecycle fact (`{"message":"0x…"}`), so the existing `message_type` evidence and its payload are unchanged and a record written before this fact existed accepts it on replay without conflict. Live indexing and recovery write it through the same decoders and transactions as the other facts; the same event replayed is idempotent, different bytes conflict. An N3 `MessageSend` whose message item is `Null` (not bytes) records no payload: unknown, not empty. Messages indexed before this change keep an unknown payload until a replay of their source chain that runs with this version reaches them. Recovery resumes from a manifest's committed height and never revisits committed ranges, so deploy this before beginning the production recovery manifests (#42); ranges committed earlier stay unknown.

### Execution deadline and availability

When the destination contract stores an executable message, it records that message's own deadline in its `ExecutableState`. The values below are from the deployed contracts (N3 MessageBridge 1.0.0 and the Neo X MessageBridge):

| Destination | Recorded deadline | Execution check | Getter |
| --- | --- | --- | --- |
| N3 (Neo X to N3, withdrawal) | `Runtime.getTime() + executionWindowMilliseconds`, in ms | aborts if `Runtime.getTime() > expirationTime` | `getExecutableState(nonce)` returns `[executed, expirationTime]`, or faults with "Executable state not found" |
| Neo X (N3 to Neo X, deposit) | `block.timestamp + executionWindowSeconds()`, in s | reverts `ExecutionWindowExpired` if `block.timestamp > expirationTimestamp` | `getEvmExecutableState(nonce)` returns `(executed, expirationTimestamp)`, with zeros when there is none |

Execution is therefore accepted in a block whose time is at or before the deadline. Store-only and result messages get no executable state.

The `Store` events do not carry the deadline, and it never changes once stored. The server reads it from contract state once per message and stores it in `exec_deadline:v1:{direction}:{nonce}` with its provenance. It never derives the deadline from the configured window or the metadata timestamp.

The reader runs in the server, always on:
- Every minute it reads at most 20 messages that have arrived (settlement evidence), are executable or of unknown type, and have no stored deadline.
- It selects them from the existing lifecycle records, so records indexed before it existed are covered without a replay.
- A failed read, or one that finds no state, is retried after an hour (or at once after a restart), and it does not hold back the others.
- A deadline earlier than the message's own arrival is rejected, and so is any change to a stored deadline.

`executionAvailability`, in order:
1. `not_applicable`: assets, store and result messages.
2. `executed`: `executionStatus` is `executed`, also after the deadline.
3. `unknown`, when any of these holds:
   - `executionStatus` is unknown;
   - the message has not arrived (its deadline starts at arrival);
   - the deadline is not stored yet;
   - the contract read reported an execution that is not indexed.
4. `expired`: not executed, and destination coverage is proven through a block whose time is after the deadline (`coverage.proven_through_time`). No execution happened while it could. Checkpoints record their block time from this version on; until a chain's indexer saves one, nothing expires.
5. `open`: not executed, and the request time is at or before the deadline.
6. `unknown` otherwise: the clock is past the deadline, but coverage does not reach it yet.

`executionStatus` stays the historical fact: `not_executed` is never rewritten. `expired` is never concluded from the clock alone or from missing evidence.

### Execution results and result messages

What the deployed MessageBridge 1.0.0 contracts do:

| | Neo X (executes N3 to Neo X messages) | N3 (executes Neo X to N3 messages) |
| --- | --- | --- |
| Execution event | `Execution(nonce, (bool success, bytes returnData))`, emitted on every execution | `Execution(nonce, numberOfChunks, index, result)`, emitted on every execution. The typed result comes in one event; if its StdLib serialization is larger than `maxMessageSize`, the serialized result is split into chunks across events |
| A target method that returns | Executed, with `success = true` and the return data | Executed, with the returned value as `result`, whatever it is (`false` included). There is no success flag |
| A failing or aborting target call | With `allowFailure`: executed, with `success = false` and the revert data (`ExecutionManager.sol:48-62`). Without it: `ExecutionFailed` reverts `executeMessage`, so there is no execution | The bridge does not catch it (`ExecutionManagerContract.java:97`, `MessageBridgeImpl.java:235`), so `executeMessage` does not complete: no executed flag, stored result or Execution event is committed. The message stays executable until its deadline |
| `storeResult` | Only decides whether the result is stored (`evmExecutionResults`) | Only decides whether the serialized result is stored |
| Sending a result back | `sendResultMessage(nonce)`: anyone, paying the fee, only for a stored message with a stored result. The body is `abi.encode(Result)` and the metadata carries `relatedMessageNonce` | `sendResultMessage(nonce, …)`: anyone, paying the fee, only for a stored result no larger than `maxMessageSize`, so a chunked result cannot be sent back under the same configuration. The body is the serialized result and the metadata carries `initialMessageNonce` |
| Repeated sends | Allowed: there is no guard | Allowed: there is no guard |
| On arrival of a result | `executableNonceToN3ResultNonce[related] = nonce` (the last one wins) | `resultEvmExecMap[initial] = nonce` (the last one wins) |

So `store_result: false` does not hide the emitted result. What it prevents is any result message. Storing a result never sends it: a result message exists only if someone called `sendResultMessage`. A missing result message is therefore never outstanding work.

The recorded mainnet flow is in [docs/fixtures/message-results.json](fixtures/message-results.json):
- Neo X to N3 message 4 is the result of N3 to Neo X message 4. Its body equals that message's emitted and stored result.
- N3 to Neo X message 1 is the result of Neo X to N3 message 2, with the serialized Boolean `false`.
- Each contract's own result mapping names the same messages.

#### API

- **`message.execution_result`:** the emitted result, read from the indexed Execution evidence (`lifecycle.execution` keeps the raw event and the N3 chunks). It is present with execution evidence, whatever `store_result` says.
  - Neo X: `{chain: "neo_x", success, return_data}`. `return_data` is the raw call return or revert data, `0x`-prefixed hex; `"0x"` is empty.
  - N3: `{chain: "neo_n3", result, chunks}`. `result` is the value the target method returned, as a typed stack item in neo-go typed JSON (`ByteString` and `Buffer` values in base64; a void method gives `{"type":"Any"}`). With `chunks > 1`, `result` is reassembled from the chunks and deserialized.
    - N3 has no success flag, and none is derived. A returned `false` is the successful call's value, not a failure. For example, the recorded result of Neo X to N3 message 2 is a returned Boolean `false`.
  - Interpretation: none. The application's meaning is not guessed.
  - Unknown shape: an execution payload without the expected shape leaves the field absent and lists `message.execution_result` in `lifecycle.unknown`.
- **`message.result_messages`:** for executable messages. It is also given when the type is not indexed but execution evidence exists, or a result message names the message.
  - `items`: every indexed result message whose metadata names this message, ordered by nonce. Each gives `direction` (the opposite one) and `nonce`, which together identify the result message; `found`, whether its operation record is stored; `metadata_source`; and its own relay status (`settlementStatus`, `settledAt`, `settlement_tx_hash`), with the same rules as an operation's `settlementStatus`.
  - `lookup: "complete"`: every result message sent from `searched_chain` (the chain that executed the message) up to block `searched_through` is listed, so an empty list means none was sent.
  - `lookup: "incomplete"`: `lookup_reason` explains why. Either the index is still being reconciled with the stored records (this happens after every server start), or the coverage of `searched_chain` is not proven. The items found so far are still listed.
- **`message.related_message`:** for result messages. `{direction, nonce, found}` identifies the executable message it answers: the opposite direction and the nonce from its own metadata. `message.metadata_source` says whether that metadata came from the source MessageSend or the destination Store. `found: false` means the original's operation record is not stored.
- **Exact lookup:** `GET /operations/{nonce}?bridge_type=message&direction=…` reads one identity by key. Without these parameters, the nonce matches every bridge type and direction, and every operation is scanned.

Store-only and result messages keep their lifecycle (final once relayed, `executionStatus` null), and executable messages keep `executionAvailability`.

#### Index and reconciliation

- **What is indexed:** the relation from a result message to its original needs no index, because it is read from the result message's own metadata. The other direction uses `msg_result:v1:{direction}:{nonce}:{resultNonce}`.
- **Maintenance:** the index is updated in the same transaction as every lifecycle write, so live indexing and recovery maintain it alike. A changed relation (for example, Store metadata replaced by source metadata) moves its entry.
- **Reconciliation at every start:** a build without the index (any build before it, or a downgrade) writes lifecycle records without maintaining it, and without touching its state. So every server start reconciles the index with the stored records.
  1. Before serving, it resets the state in `msg_result_index:v1`. Until the reconciliation completes, lookups are `incomplete`, never `complete` from an index that is possibly stale.
  2. The `records` phase sets the entry of every stored result message record.
  3. The `entries` phase deletes every entry whose result record does not name that original. Such entries are left behind by writes that did not maintain the index.
  4. Both phases run in key order, in batches of 500 keys. A cursor saved in the state carries the work from one batch to the next. A restart discards it and begins a new reconciliation.
  5. It reads no chain and replays nothing. Its cost is linear in the number of stored message records plus index entries. Lookups are `incomplete` for that long after every start, including starts where nothing changed.
  6. While it runs, `result_messages` lists only result messages whose own record still names the message. An entry left stale by an older build is never shown, even before it is deleted.
- **Running alongside live indexing:** live writes of this build maintain the index themselves, so a record or entry inserted behind a cursor is already correct. A batch that read a key a live write then changes fails with a conflict and is retried. Badger lets only one process open the database, so an older build never runs at the same time as this one.
- **Supported upgrades and downgrades:** upgrading from a build without the index, downgrading to one, and returning all need no manual step. The first start of this build repairs the index, and lookups report `incomplete` until then. No key has to be deleted.
- **Requests:** a request reads only its own records, the index entries and records of its result messages, the coverage and the reconciliation state. It never reads the chain.

Not yet provided:

- `settlementStatus` and `executionStatus` query filters. Filtering needs the projection of every operation, a full scan per request, until a status index exists.

The OpenAPI schema `internal_api.Operation` includes every legacy `BridgeOperation` property and replaces the former `BridgeOperation` definition in the operation responses. JSON object keys are now emitted in sorted order.

The legacy fields retain their existing projection for older consumers, including the current pending/completed/stuck transitions and completion transaction behavior. New root-update observations alone must not silently change the legacy meaning of completed. A later claim may continue to update the legacy completion transaction while the new settlement transaction remains the original relay transaction. Legacy synthetic completion stays confined to the compatibility projection.

Execution applicability and event provenance belong to the new model. Never derive its values solely from legacy `status`, destination hash presence, or synthetic destination state. Preserve original records during migration and verify the legacy projection with regression tests.

Update backend Swagger and the frontend OpenAPI contract together when these fields are implemented. Frontend wire types must be generated from that contract. A later breaking-change PR removes deprecated fields, filters, and frontend fallbacks after production verification and a consumer audit. The additive release can close backend #29 with that cleanup tracked separately.

## Frontend presentation

Use separate relay progress and outcome columns, resolving the overlap between frontend #9's removal of the combined state and frontend #17's Relayed/Completed wording.

| Observed lifecycle | Relay progress | Destination outcome | Transactions |
| --- | --- | --- | --- |
| Awaiting arrival | Awaiting relay | Unavailable | Source transaction |
| Distributed during arrival | Relayed | Completed | Relay transaction and distribution transaction, possibly identical |
| Arrived and claimable | Relayed | Claimable | Relay transaction |
| Claimed after arrival | Relayed | Completed | Original relay transaction plus claim transaction |
| Executable message arrived | Relayed | Awaiting execution | Relay transaction |
| Executable message executed | Relayed | Executed | Original relay transaction plus execution transaction |
| Store-only message arrived | Relayed | — | Relay transaction, message type Store |
| Result message arrived | Relayed | — | Relay transaction, message type Result |

Show the original relay transaction as **Relayed Tx** and its timestamp as **Settled**. Keep the execution/claim transaction separately accessible with the destination-chain explorer link. Show executable message type as **Execute**. Render unavailable values explicitly rather than literal null values. Executed describes the protocol's recorded execution, with the result retained as separate evidence.

When the complete new projection is absent, retain the current legacy presentation. Do not combine one new lifecycle field with guessed legacy values for the remaining fields. The fallback supports the older backend during rollout and is removed in the later cleanup.

Directional cards use received nonce/root, independently of the history row's outcome. A synced direction can therefore include Claimable and Awaiting execution rows. Freshness needs evidence independent of elapsed time since the last bridge operation. Continue displaying unknown freshness until that evidence is available.

## Recovery and verification

Deploy additively on `develop` and validate with a database copy. Replay destination lifecycle events and root updates for existing indexed operations using the same decoders and transitions as live indexing. Store replay progress independently of normal indexing checkpoints. Include completed, pending, and stuck operations, and preserve existing source history.

### Coverage bounds and cutover

Maintain a recovery manifest separately for Neo N3 and Neo X. Record chain identity, watched contracts and implementation-version ranges, the inclusive start and target heights, target block hash, and last contiguous committed recovery height/hash. A saved completion flag without those bounds is insufficient.

- Set the start height to the first deployed block of each applicable destination contract, using verified deployment history. If configuration starts later, explicitly validate that the excluded interval contains no relevant operation or outcome. Use the earliest required destination deployment across the records being recovered. Never use a Neo N3 source height as a Neo X replay height or the reverse. Source timestamps may aid validation but cannot replace destination bounds.
- For the database-copy rehearsal, capture a target height/hash on each destination chain and replay its full required interval through that inclusive target. Coverage requires all relevant logs, notifications, successful claim calls, and required traces to have been processed and persisted. Skipped fetches, decoder errors, unsupported versions, or unresolved claim provenance keep the interval incomplete. Commit recovery observations and their contiguous watermark together.
- The rehearsal proves the migration procedure, not production completion. For production cutover, pause the indexers and the stuck detector, back up the database, and capture the persisted normal indexing height for each chain. Choose a destination cutover target at least as high as both that chain's persisted height and its current eligible chain tip. Use the chain's existing confirmation policy. Recover the production database through those targets, including every block added after the copy. Verify target hashes, complete manifests, and incident checks before restarting.
- Resume ordinary processing at the first block after each chain's verified cutover target, with observations, coverage marker, and normal checkpoint made consistent before enabling the new projection. Retain rollback backups. If recovery stops early, do not resume a checkpoint ahead of the recovered watermark or enable the new lifecycle projection. Re-run recovery from its committed watermark.
- After restart, live observations and their coverage/checkpoint advancement remain atomic. Events in blocks beyond the captured targets are processed normally. A gap or target-hash mismatch invalidates the affected coverage and requires replay before negative execution conclusions or relay-stuck assessment can resume.

Recovery is complete only when every required destination interval is contiguous through its captured cutover target, every implementation version and required evidence path is supported, no required operation remains unresolved, and normal indexing resumes contiguously. Each subsequent complete live watermark extends that coverage. Recovery progress output must expose chain, start, target, contiguous height, and unresolved count.

Reconcile durable `lifecycle_unresolved:v1:neo_n3:token_claim:*` notifications against historical claimable evidence before claiming N3 execution coverage. A live checkpoint can advance past these notifications, but that checkpoint alone cannot certify a negative execution outcome for the affected interval.

Recovery tests must include a destination outcome added after the rehearsal snapshot but before production cutover, an interrupted replay with a normal checkpoint ahead of its recovery watermark, and a failed trace or block fetch inside an otherwise complete range. Each incomplete case must keep the new negative projection and operation-stuck alerts unavailable. Only a verified contiguous replay and handoff may enable them. Exercise both chains with different numeric height ranges.

Retries must be idempotent. Rebuild directional state from real source and received observations. A copy-and-replay comparison must produce the same lifecycle as live processing, including when destination events precede source indexing. Report unresolved records and incomplete ranges. They block production promotion.

The known incident checks from the November 20, 2026 investigation are acceptance examples, rather than fixed live values.

- Message Neo X to N3 had source nonce 15 and indexed destination nonce 13. N3 `evmToNeoNonce` returned 15 and `evmToNeoRoot` matched the source root `bd8a3be21d32d769c8f80e7f803166aa7c29bdfb72a315aabb3678869eb324f6`. Recover the covering receipt and per-message storage independently of execution.
- NDMEME deposit nonce 27 had N3 source height `13051516` and a Neo X `TokenDeposit` observation in transaction `0xc34ba5e2efcc32a5c6b317c87e8ad7b4e5e2113e9a0eb333e6f79cc8a4f6cdb2`, log index 2, block `0x74acee`. Topic zero was `0xda5273705dbef4bf1b902a131c2eac086b7e1476a8ab0cb4da08af1fe1bd8e3b`, token `0xe816dee05cf6d0f2a57eb4c489241d8326b5d106`, nonce 27. The recovery regression must find this lower-numbered destination block using Neo X bounds. Starting a Neo X scan at N3 height `13051516` must fail the test. Recover arrival and distribution and verify the history and direction. [Frontend #22](https://github.com/bane-labs/bridge-indexer-frontend/issues/22)
- NEO withdrawal nonce 11 was reported distributed in N3 transaction `0x1c4c374824b8059230e3bd1dc8c780294531bed4c591de72032119372a79c1f8`. Its actual application log (N3 block `6818342`, HALT) holds `TokenWithdrawalRootUpdate` (nonce 11, Neo X token `c28736dc83f4fd43d6fb832fd93c3ee7bb26828f`, NEO `ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5`) at `0:0` and `TokenWithdrawal` (amount 1) at `0:4`. [Frontend #16](https://github.com/bane-labs/bridge-indexer-frontend/issues/16)

These are captured from mainnet in [recovery-incidents.json](fixtures/recovery-incidents.json) by `go test -tags capture -run TestCaptureRecoveryFixtures ./internal/indexer`, which runs the recovery code against public nodes through a recording proxy; the tests replay the recorded responses through the same code. The message relays are N3 blocks `14720004` (`EvmToNeoRootUpdate` 14 and `Store` 14) and `14720342` (`EvmToNeoRootUpdate` 15 with root `bd8a3be2…24f6`, and `Store` 15), with no `Execution` in either transaction. The NDMEME source is N3 block `13051516`, transaction `0x7f3a35997b347304c5f3de909e20c4c8ddc4fb17b488646ab36dbf820f2cc4a0`, whose deposit root equals the Neo X received root `5c744169…d6bc83`. These fixtures verify the recovery code against real evidence. They do not show that the production database has been recovered.

The persistence and decoder PRs must cover immediate distribution, claimable then claimed, stored and executable messages, committed execution results, reverted attempts, chunked events, multiple token pairs at equal nonces, retries, and out-of-order processing. Preserve the legacy response and test the new frontend through its API request path with reusable fixtures, MSW, and providers.

Before production, back up the database and rehearse migration and rollback on a copy. Recover and verify the backend first, verify both API projections, then deploy the frontend. Retain the original database until verification completes. Production deployment requires separate authorization. Replaying a source chain from its bridge deployment also inserts source operations missing from the database (frontend #19).

### Recovery command and runbook

Historical recovery supports Neo X and N3 **mainnet only**: `begin`, `run` and `claims` refuse any other network, because the version table, the claimable storage slot and the verified claim implementations are mainnet facts. Live indexing on other networks is unaffected.

The network is a property of the whole endpoint list, not of one connection. The Neo X client asks every configured endpoint for `eth_chainId` at startup and refuses a list whose reachable endpoints disagree. It pins that chain ID, and a failover never switches to an endpoint that reports a different one or cannot report one. An endpoint unreachable at startup is checked when failover first reaches it. The N3 client checks the network magic of every pooled connection at startup; the pool never adds connections later. This applies to the server too: a mixed-network endpoint list stops it at startup instead of mixing two chains' data.

`bridge-indexer recover` uses the server's configuration (`DB_PATH`, `NEO_N3_RPC_ENDPOINTS`, `NEOX_RPC_ENDPOINTS`, `N3_NEOX_BRIDGE`, `N3_MESSAGE_BRIDGE`, `NEOX_TOKEN_BRIDGE`, `NEOX_MESSAGE_BRIDGE`, `N3_SYNC_CONCURRENCY`, the RPC call intervals). Each chain has its own manifest and is replayed separately; one replay covers both roles of that chain, so the N3 replay recovers N3 source deposits and N3 destination evidence for withdrawals, and the Neo X replay the reverse.

| Command | Effect |
| --- | --- |
| `recover begin --chain C --start S --target T` | Creates the manifest for `[S, T]` in chain C's heights. `T` is a height, `head` or `checkpoint` (the live checkpoint). The target must exist on C now and its hash is captured from C. Rerunning with the same bounds resumes; different bounds are refused. |
| `recover run --chain C [--batch N] [--max-blocks M] [--concurrency K] [--claim-scan]` | Replays from the watermark. Each range of at most N blocks is committed atomically; `--max-blocks` bounds one invocation. On Neo X the default is event-only: one bounded `eth_getLogs` per range over the Bridge and MessageBridge addresses (N defaults to 100,000; an `eth_getLogs` failure halves the range down to 1,000 without committing, and successes grow it back), plus a receipt for every transaction with a bridge log and a header for every block with one. No other block is fetched, and the whole range is recorded as `claims_deferred`. `--claim-scan` restores the per-block silent-claim scan of live indexing (N defaults to 250; every block is fetched, and traced when the endpoint can). K bounds parallel header and block fetches (default 1); the public endpoint answers HTTP 429 even at 3, so raise K only on a dedicated node. N3 defaults to 100. Ctrl-C or an error keeps the last committed range. Rerun to resume. Before starting it re-checks the target hash against C and the configured contracts against the manifest. |
| `recover extend --chain C --target T` | Raises the target, keeping progress. A target can never be lowered or re-hashed. |
| `recover handoff --chain C` | At cutover, after `status` reports `handoff ready` and immediately before restarting the server, records that live indexing takes over at the target (mainnet only; the replay must have started at the bridge deployment). The API publishes negative conclusions for C only after this. A handed-off recovery cannot be extended. |
| `recover claims --chain neo_x` | Reconciles silent token claims through the committed height H from contract state (see below). Safe to rerun; the result replaces the previous reconciliation. |
| `recover status [--chain C] [--json]` | Opens the database read-only (only while neither the server nor `recover run` has it open) and prints start, target, committed height, live checkpoint, counts, gap blocks, unresolved claims, unverified (index-located) blocks and ranges, `contiguous`, `complete`, `handoff ready`, and the blocking reasons. |

Each committed range writes, in one transaction: lifecycle observations (a conflict with stored evidence aborts the range); source operations whose record is absent (an existing record is never replaced); the legacy projection, which only moves a pending or stuck operation to completed using the same completing events as live indexing (Neo X deposit, claimable and claim events, and a message root update for its own nonce; N3 distribution, claim and execution, and the arrival of a Neo X to N3 store-only or result message), and lets a recovered operation take up a legacy deferred completion as live reconciliation does. A recovered operation with no destination evidence yet that is older than the configured stuck threshold (`STUCK_THRESHOLD_*`) is stored as legacy `stuck`: the stuck detector would otherwise move it there on its next pass and send one stale alert per historical operation. Younger ones stay `pending`. Neo X to N3 messages stay `pending`; live indexing marks one stuck and alerts only once its missing arrival is established on proven N3 coverage, so a recovered message that never arrived can still raise one late alert then. Its lifecycle stays unknown, and destination evidence found later completes it; directional states, which only rise, with a verified received root replacing synthetic destination bookkeeping at any nonce; the range's Neo X claim trace gaps (a traced block also resolves an earlier live gap for it) and the N3 claims still lacking a verified pair, which replace earlier unresolved records inside the range; and the watermark. Settlement is never written as execution, distribution or claim. The live checkpoint is never written. Every fact in a range must be on the replayed chain and inside the range.

**Manifests created before event-only recovery.** A Neo X manifest begun with the earlier version requires the `transactions` and `claims` paths, and its paths and implementation descriptions cannot change in place (`begin` refuses changed bounds). `recover run` on such a manifest fails early unless `--claim-scan` is given, and continues it block by block. To switch to event-only recovery, start a new manifest on a fresh database copy. Production recovery has not been started, so no production manifest is affected.

**Neo X claim reconciliation.** `claimToken` emits no bridge log in any deployed version, so bridge logs alone never prove claim coverage. In every version, however, a token claimable is created only together with a `TokenClaimable` log, and `claimToken` succeeds only by deleting that record from `tokenClaimables[token][nonce]` (storage slot 104, verified on mainnet). `recover claims` therefore checks each token claimable that has no claim evidence through H:

- If the record is still held at H, the claimable is outstanding: no claim of it happened through H. This is coverage only; no `not_claimed` fact is written.
- If the record is gone, a binary search over historical `eth_getStorageAt` finds the block that consumed it. That one block is decoded for the direct `claimToken` transaction (implementation 1.0.0, 2.0.0 or 3.0.0), and traced if the claim was indirect. The claim is recorded with its transaction, block and call position, and the legacy record completes as for a live claim.
- If the claim still cannot be identified (an indirect call without a trace, an unverified implementation, or no record at the verified slot), it is stored as an unresolved claim with the consuming height, and never as unclaimed.

Native claims and message executions emit logs, so event-only ranges cover them. Reconciliation commits atomically. It clears every claim gap (`claims_deferred` and trace gaps) in `[start, H]` only when the recovery started at the Bridge's deployment (Neo X genesis, `--start 0`) and no claimable is unresolved, because only then is every claimable known. A later replay or extension needs a new `recover claims`. On mainnet the replay found exactly one token claimable (nonce 108). Its record is cleared at 6,757,004 by the direct claim `0xeba5f840…4ab4`, which reconciliation identifies with 17 storage reads and one block.

**Completion.** `complete` requires the manifest to be contiguous from start through the current target with the target hash matched, no Neo X claim gap (deferred or trace), no unresolved Neo X token claim, no unresolved N3 claim inside the bounds, and no unverified (index-located) range. Event-only recovery is therefore never complete or `handoff ready` until `recover claims` has cleared the deferred claims. `handoff ready` additionally requires the live checkpoint to equal the target, so the live indexer resumes at the first block after the verified interval: no block is uncovered and none is processed twice. Recovery never moves the checkpoint; instead the target is extended to it (`extend --target checkpoint`). A target beyond the checkpoint (for example `head` in a rehearsal) is not ready until live indexing has passed it and the target is extended again. A public Neo X endpoint without `debug_traceBlockByNumber` can recover every event, but leaves a gap for each block with transactions; completion then needs a tracing endpoint for those blocks (`recover` with a tracing endpoint over the same interval, or the live enrichment).

**Live interaction.** The server and `recover` both open the database read-write, so Badger's directory lock lets only one run at a time. They can alternate: stop the server, run a bounded `recover run`, restart the server. Because every recovery write is insert-only or monotonic and conflicts abort, alternating never regresses live state, and live indexing after recovery accepts the same facts again.

**N3 event filter plugin (locator only).** `recover begin --chain neo_n3 --event-filter` records the [AxLabs neo-event-filter-plugin](https://github.com/AxLabs/neo-event-filter-plugin) (v1.0.0, reviewed at `651904a`; the earlier commit `2d63fba` indexes identically) as the manifest's locator. `recover run` probes `NEO_N3_RPC_ENDPOINTS` with `geteventfilterstatus` and sends plugin queries only to the first endpoint that answers; backups without the plugin keep serving every standard call. A range of up to `--located-batch` blocks (default 10000), up to the plugin's `lastIndexedBlock`, is located with `geteventfilterlogs` for the two bridge contracts. Only the listed blocks and the range boundaries are fetched, and they are decoded from `getblock` and `getapplicationlog` with the live decoders, so located ranges recover the same verified evidence as a scan: positive lifecycle facts, missing source operations and raw message bytes. The plugin is never evidence. Each run applies a positive control (a listed bridge transaction's real application log and height on the same node must hold a HALT bridge notification), and each located range requires the plugin node's `getblockhash` at its end to equal the hash recovery verified; an unavailable plugin, a failed control or query, a hash mismatch, or an index that shrinks during a query falls back to scanning the range, and never blocks recovery.

*Located ranges are not coverage.* Each committed located range is recorded in the manifest's `unverified_ranges` (`status`: unverified blocks). Replay progress (`contiguous`) advances through them, but `complete`, `handoff ready` and `recover handoff` require none, and the API's destination coverage stays unproven with the reason "historical recovery has index-located ranges whose completeness is not proven". Verified positive fields (`settled`, `executed`, the evidence, `raw_hex`) are served as usual; every negative (`not_settled`, `not_executed`) and relay-overdue assessment for that destination chain stays unknown. **Locator recovery does not guarantee that every historical operation was found**: a block the plugin does not list is never fetched, so its source operations, outcomes and payloads stay missing or unknown. Recorded ranges can later be verified by a scan or an independently verified index (follow-up issue); nothing else clears them. Coverage is per destination chain: unverified N3 ranges do not affect Neo X recovery or handoff, so deposits can still be proven.

*Why the plugin's status proves nothing.* In the plugin source, `liveIndexedFrom` is set once, to the first block the live hook (`Blockchain.Committing`) indexed, and never reset; `0` means the plugin's store existed when the node persisted the genesis block. Gaps are not recorded: a live indexing failure is logged ("Failed to index block") and skipped, and running the node without the plugin, or restoring the chain database under an existing plugin store, leaves the status unchanged; `lastIndexedBlock` is only the highest block seen. With the default settings (`EnableHistoricalSync: true`, `ReplayStartBlock: 0`) the historical replay is not limited to blocks below `liveIndexedFrom`: it re-executes every block from its start up to the node height, overlapping the advertised live window, and stops only after catching up with the node at or beyond `liveIndexedFrom`. It re-executes old transactions against current state (the plugin calls it best-effort reconstruction); bridge relays and claims depend on stored nonces, roots and claimables and typically fail and emit nothing, which is logged as a warning while the block still counts as replayed. Neither `replayedUpTo` nor `replayedUpTo + 1` establishes continuity. Precisely, the plugin stores each notification as a primary record keyed by (block, notification index in the block) and an empty secondary key (contract, block, index); live indexing and replay both write both keys, numbering from 0 in each block, and never delete. A block is replayed only after the live hook could have indexed it, so replay **overwrites** the primary records at the same positions with its reconstructed notifications and adds secondary keys of its own. A contract query walks that contract's secondary keys and returns the primary record at each position without checking its contract, so a block live-indexed with a bridge notification is still listed as a candidate (the block comes from the key), but the returned record may be another, reconstructed notification; an event-name filter, which the backend does not use, could then drop it. Reconstruction can add spurious candidates, which are fetched and decoded harmlessly. Blocks the live hook missed hold only reconstructed entries and can lack bridge candidates entirely. The live N3 indexer does not use the plugin.

*Restarting live indexing after a locator recovery.* Recovery never writes the live checkpoint. Stop the server, back up, `begin --chain neo_n3 --event-filter` and `run` (in as many windows as needed), then restart the server without a handoff: the live indexer resumes from its own checkpoint, as after any recovery window. `recover handoff --chain neo_n3` is refused while unverified ranges remain, which is expected; no checkpoint is reset. Manifests begun by the earlier version that trusted the plugin's live window (`trusted_index` `axlabs/neo-event-filter-plugin live index`) are downgraded, never kept: they no longer locate, `begin` refuses to resume them, and if they located any block (recorded only as a count) they stay incomplete and their coverage unproven even after a recorded handoff. Their evidence is untouched; begin a new manifest on a fresh database copy to use the locator.

**Throughput.** Measured against public mainnet nodes on November 25, 2026, from a disposable database:
- Neo X event-only replay from genesis through 8,412,377 took 22 min 41 s (about 6,200 blocks/s, 132 MB peak memory), with no RPC errors at concurrency 1. It committed 85 ranges, 6,104 observations and 2,429 recovered source operations, including the pre-3.0.0 `Gas*` history.
- `recover claims` then took 9 s. It identified the only token claim (nonce 108), left 0 outstanding and 0 unresolved, and cleared all claim gaps, so `status` reports `complete`.
- The per-block `--claim-scan` path runs at about 8 blocks/s serially (about 12 days for the same history).
- N3 runs at about 21 blocks/s with `N3_SYNC_CONCURRENCY=8`; it has no `eth_getLogs` and is scanned block by block unless the event-filter locator is used (positive evidence only; see above).

**Source history (frontend #19).** The native history that stopped at nonce 1317 was emitted under the pre-3.0.0 `Gas*` names, which earlier decoders ignored (an earlier version of this document wrongly said those deposits had no Neo X destination event). Neo X holds `GasDeposit`/`GasDepositRootUpdate` for nonces 1–1316 and `GasWithdrawal` for 1–440. N3 holds `GasDeposit` (first at 5,752,006) and `GasWithdrawalRootUpdate`/`GasWithdrawal` (first at 5,752,312). Replaying both chains recovers these operations with their destination outcomes.

**Runbook.**

1. Rehearse on a copy: copy the stopped database, then on the copy run `begin` for each chain with `--start` at that chain's bridge deployment height (Neo X `0`, N3 `5751638`) and `--target head`, `run` to completion, `recover claims --chain neo_x`, and `status`. Record durations, gap blocks and unresolved claims. Check the incident examples below in the copy's API. Discard the copy; its progress does not carry over.
2. Production, possibly in several maintenance windows: stop the server, back up the database, `begin` with the same start heights and `--target checkpoint`, then `run --max-blocks N` sized to the window, and restart the server. Repeat `run` in later windows; the manifest persists.
3. Cutover: stop the server, back up, `extend --target checkpoint` on each chain (the live indexer advanced meanwhile), `run` to the target, `recover claims --chain neo_x`, then `status`. When each chain is `handoff ready`, run `recover handoff` for it and restart the server. If Neo X claims stay unresolved (for example an indirect claim without a tracing endpoint) and that limitation is accepted, those claim outcomes stay unknown, not `not_executed`.
4. Rollback: stop the server and restore the backup. Recovery writes are additive and keyed, so a partial recovery can also be resumed instead.


### Verifying located N3 ranges (#46)

An N3 recovery that located blocks through the event-filter plugin leaves `unverified_ranges`: their positive evidence is verified, but the plugin cannot prove that no block was missed. Rescanning every located block would take days (see *Cost* below). Instead, verification reconciles the stored evidence against the N3 bridge contracts' own state, then resolves only the gaps it finds, from original block data.

**What it checks.** Each round reads contract state from one node between chain heights L and L⁺, and records L's hash and the watched contracts as the *anchor*. Bridge nonces only grow, claimables are only deleted, and executions are only set. So what the reads see holds at L, and its evidence lies at or below L⁺, however long the reads take. The worker waits until live indexing has reached L⁺, then compares the database with that state. Each directional instance is checked separately, and a token by its exact N3 token and pair.

| Check | Contract state | Proves through L |
| --- | --- | --- |
| N3 source requests | `nativeDepositNonce`, `tokenDepositNonce(token)`, `neoToEvmNonce` | One stored request for every nonce 1..n, and the payload of every N3 message request. |
| Neo X to N3 relays | `nativeWithdrawalNonce`, `tokenWithdrawalNonce(token)`, `evmToNeoNonce` | Settlement for every nonce 1..n. Each settled asset withdrawal also has its distribution or claimable (emitted in the same relay transaction), and each message its Store metadata. Nonces above n were not settled by L. A stored nonce above n at a block at or below L contradicts the contract and blocks the conclusion. |
| Claims | Bridge storage of open claimables (`findstorage`, prefix `0x0b` native, `0x1b`‖token) | A claimable still in storage is unclaimed. One gone from storage must have claim evidence. Claims are sparse and arrive in any order, so nonce continuity alone says nothing about them. |
| Executions | MessageBridge `getExecutableState(nonce)` | An executable message not marked executed has no execution. One marked executed must have execution evidence. |
| Unresolved N3 claims | none | Each claim recorded without a verified claimable pair is refetched from its block. It gets up to 3 attempts, and another 3 each time scans or candidates add evidence elsewhere (its pair may be among it). Any left blocks the conclusion. |

Claim and execution state is read the same way, between L' ≥ L and L'⁺, and is compared once live indexing has reached L'⁺. A claim stored for a block after L' does not contradict a claimable still in storage.

**Gaps.** A missing nonce lies between the blocks of its nearest stored neighbours in the same sequence. At the ends of the sequence, the brackets are the contract's deployment block and L⁺. A stored operation whose block lacks facts is a one-block gap. A missing claim lies between its claimable and L'⁺; a missing execution between its settlement and L'⁺. A gap is identified by what it misses and where its bracket starts. Its first end stays valid, so later rounds keep its bracket, candidate attempt and scan cursor while the chain head moves.

Gaps are worked smallest bracket first:
1. One-block gaps are refetched. They are counted as `refetched_blocks`, outside the budget.
2. For other gaps, the event filter nominates candidate blocks once. These are fetched and decoded from `getblock`/`getapplicationlog`. Their evidence is added, but this proves nothing about the blocks the filter did not list.
3. If the gap is still open, its bracket is scanned block by block with the live decoders, for as much of the remaining `N3_VERIFY_SCAN_BUDGET_BLOCKS` as it needs. Batches are committed one by one. Every committed batch is removed from `unverified_ranges` in the same transaction. The scan stops once the missing facts are stored. A token nonce is scanned to the end of its bracket, because its pair is unknown.

A gap still missing after its bracket was scanned in full is `not_found`. A gap whose scan ran out of budget is `over_budget` and keeps its cursor.

**Conclusion.** Unverified ranges are cleared only when, in one round:
- every sequence is complete and consistent (one token pair per N3 token, no stored nonce the contract contradicts);
- every claim and execution is confirmed;
- no N3 claim lacks its pair;
- the replay is contiguous;
- L is at or after the recovery target, and at or below the live checkpoint.

The ranges then move to `reconciled_ranges`, and `reconciliation` records the anchors, the sequences and the facts proven. A passing nonce check never turns Unknown into a negative conclusion by itself. Until `recover handoff`, nothing negative is published. The handoff of a reconciled manifest is at the anchor L, which live indexing has passed. Live indexing continues from its checkpoint, so `DestinationCoverage` is proven from there on.

**What it does not prove.** It does not prove events outside the families above: pause events, or unwatched contracts. It does not prove anything after L' that live indexing has not covered. It does not prove the legacy status projection. Facts are proven complete; blocks in `reconciled_ranges` were not all fetched.

**Database access and downtime.** Badger allows one process, and the comparison needs the live checkpoint to reach L. So verification runs inside the server as an opt-in worker. It does not run as a separate command against `DB_PATH`.
- The API keeps serving, and live indexing keeps running.
- The worker writes only evidence (insert-only and monotonic, as recovery does) and the manifest's ranges. It never writes the live checkpoint or the recovery watermark, and never touches blocks above the live checkpoint.
- Starting or stopping it is one restart with changed environment.
- Progress is committed per batch and resumes on the next start.
- It runs inside the service, so it survives a terminal disconnect.
- The final `recover handoff` needs exclusive database access, so it is a short stop/handoff/start.

**Settings** (in the server's environment or `.env`; never commit the endpoint):

| Variable | Default | Meaning |
| --- | --- | --- |
| `N3_VERIFY_ENABLED` | `false` | Run the worker |
| `N3_VERIFY_RPC_ENDPOINT` | | One N3 node (state reads must be consistent); also used for the event filter, if served |
| `N3_VERIFY_SCAN_BUDGET_BLOCKS` | `0` | Blocks the run may fully scan in total; `0` allows only one-block refetches and plugin candidates |
| `N3_VERIFY_BATCH_BLOCKS` | `100` | Blocks per committed scan batch |
| `N3_VERIFY_CONCURRENCY` | `4` | Parallel block fetches on that endpoint |

**Runbook.** The binary is `bridge-indexer`; with the sources, use `go run ./cmd/server` instead.

1. **Preflight.** This runs while the server serves; it never opens `DB_PATH`, uses a throwaway in-memory store, and writes nothing.
   ```sh
   export N3_VERIFY_RPC_ENDPOINT=...   # your private N3 node, set locally
   bridge-indexer recover verify-preflight --sample-blocks 200
   ```
   It prints the network, the anchor height and hash, every contract nonce, whether the event filter passes its positive control, and the measured scan rate with an estimate for 10,000 blocks and for a full scan. Stop here if it fails.
2. **Bounded trial.** Set `N3_VERIFY_ENABLED=true`, `N3_VERIFY_SCAN_BUDGET_BLOCKS=2000` and the endpoint in the server's environment, then restart the server. The run reconciles, resolves what the plugin and one-block refetches can, scans at most 2,000 blocks, and stops as `blocked` or `complete`.
3. **Progress.**
   ```sh
   curl -s localhost:8080/recovery/verification | jq '{phase: .verification.phase, message: .verification.message, anchor: .verification.anchor.height, rate: .blocks_per_second, scanned: .verification.scanned_blocks, budget: .verification.budget_blocks, gaps: [.verification.gaps[]? | {kind, sequence, missing, from, to, status, scan_next}], unverified: .recovery.unverified_blocks}'
   ```
   Logs show the same steps (`N3 verification`). The remaining cost is the sum of `to - from + 1` over the `over_budget` gaps, divided by `blocks_per_second`.
4. **Start a longer run** (a separate decision after reading the estimate). Raise `N3_VERIFY_SCAN_BUDGET_BLOCKS` to cover the gaps you accept, and restart. The budget counts all blocks scanned so far.
5. **Stop or resume.** Set `N3_VERIFY_ENABLED=false` and restart, or simply stop the server. Committed batches, gap cursors and the candidate attempts are kept. Re-enabling resumes each gap at its next unscanned block.
6. **Completion.** `phase` is `complete`, `recovery.manifest.unverified_ranges` is empty, `recovery.manifest.reconciliation` is set, and `recovery.handoff_ready` is true. Set `N3_VERIFY_ENABLED=false` and restart.
7. **Handoff** (publishes N3 negative conclusions). Stop the server, back up the database, then:
   ```sh
   bridge-indexer recover status --chain neo_n3   # complete, handoff ready
   bridge-indexer recover handoff --chain neo_n3
   ```
   Then start the server. Downtime is the stop, backup and restart.

**Cost.**
- **Rounds:** about 4 + 2×tokens contract calls, plus one storage listing per claimable kind and one call per unexecuted executable message, then one database pass over operations and lifecycle records.
- **Gaps:** a one-block gap costs one block. A bracketed gap costs its bracket size divided by the measured rate, unless the plugin lists the block.
- **Full rescan:** rescanning the whole located range (5,751,638–15,333,353, 9.58M blocks) would take about 2.2 days at 50 blocks/s and 11 days at 10 blocks/s. It is never started automatically.

**Limitations.**
- A gap the plugin misses and the budget cannot cover stays open, and the ranges stay unverified.
- A trailing gap of a rarely used token, or a missing claim on an old claimable, can have a bracket of millions of blocks. If the node serves historical state (`invokefunctionhistoric`, or `findstates` with full state), a bisection over the contract nonce could narrow such brackets to single blocks. That is not implemented.
- The worker stops when it is `blocked` (`message` lists the open gaps and incomplete sequences). Raise the budget or enable the plugin, then restart it.
- It stops as `failed`, without retrying, when retrying cannot help: another chain, contracts that differ from the manifest, or decoded evidence that conflicts with stored evidence. Other errors, such as RPC failures, are retried with backoff from 1 to 30 minutes.
- The contract source available covers the current (3.0.0) storage layout. If open claimables from the 2.0.0 era were kept under another prefix, they look claimed. They then block the run as missing claims, never as a wrong conclusion. Compare the preflight nonces with the stored maximums before a long run.

### Repairing mirrored message source provenance

Before this fix, a Neo X `NeoToEvmRootUpdate` processed before the N3 `MessageSend` it relays wrote the `message|neo_n3->neo_x` **source** state from the Neo X observation: the right nonce and root, but block `0`, no transaction, and the Neo X block time. Because a same-nonce state with a root was never replaced, the real N3 request (live, recovered or rebuilt at startup) never superseded it, and `GET /sync/instances` reported source block `0` at an old time. The mirror now writes synthetic source bookkeeping (no block, transaction or time), verified source evidence replaces bookkeeping at the same nonce, and the API reports such a source as `src_synthetic` with `src_block_number` and `src_observed_at` absent. A stored state written before the fix is detected by its signature (message deposit source, block `0`, no transaction) and reported the same way without any write; block `0` with a transaction remains a valid observation.

To restore the actual provenance of an affected stored state:

1. Stop the server and back up the database (Badger allows one process).
2. `bridge-indexer repair message-source-provenance` (dry run, read-only) prints a diagnosis: the stored state (`before`), the planned one (`after`), `action`, `reason`, and `latest_stored_source_nonce`, the highest nonce among the stored N3 → Neo X message source operations.
   - `restored`: from the stored N3 source operation at the same nonce (its N3 block, transaction and block time).
   - `marked_unavailable`: synthetic, root kept, when no such operation is stored, or when it has no root (as in live indexing, a rootless request does not replace a rooted state).
   - `none`: nothing to write. Either the state has source provenance, or it is already marked unavailable (for example by the live mirror since this fix) and still has no usable operation at its nonce.

   When `latest_stored_source_nonce` is below the state's nonce, the latest N3 request (the one at the state's nonce) is not stored in the database, although earlier requests are. Its block and time stay unavailable, and another request's provenance is never used. Two causes are possible:
   - **The N3 indexer has not reached the request yet** (the Neo X indexer saw its relay first). This is the common case and needs no action: start the server and let N3 indexing catch up (`GET /indexer/state`); live indexing stores the request and raises the source state with its evidence.
   - **The request is missing from a range the N3 indexer has already passed.** Only then is the evidence genuinely absent. It can be restored once that request is stored, for example by recovery of its N3 range (not run by this command).

   Run the preview with the server stopped: the read-only open does not take the database lock, so with the server running it may read a slightly stale view. It writes nothing either way. The command refuses a `DB_PATH` that does not exist.
3. `bridge-indexer repair message-source-provenance --apply` writes only that one source state. The destination state, operations and lifecycle evidence are untouched. Restart the server.

No chain RPC, scan or recovery is needed. Skipping the repair is safe: the API already reports the provenance as unavailable, and the next N3 message raises the source state with its own evidence. Rollback: restore the backup.

### Neo X to N3 store-only and result messages (#54)

These messages never execute. They are final once they arrive on N3, but their relay is owed like any other.

**Legacy `status` transition:**
- Before #54, they were stored `completed` when sent: `completion_timestamp` was the send time, there was no `dest_tx_hash`, and a synthetic `message|neo_x->neo_n3` destination state was raised from the send transaction. So an unrelayed one was in no relay count and raised no alert, and the direction looked synced.
- They are now `pending` when sent. They become `stuck` when overdue on complete N3 evidence, as with other relays. They become `completed` when their N3 arrival (the `Store` of their nonce) is indexed, with that transaction, block and time as `dest_tx_hash`, `dest_block_height` and `completion_timestamp`.
- Live indexing and recovery apply the same rule. It also covers the case where N3 is indexed first: a deferred completion, decided by the N3 Store metadata type, completes the record once it is stored.
- The message type comes from the stored Neo X record when there is one.
- Executable messages still complete on execution only. Lifecycle fields are unchanged: arrival is `settlementStatus`, `executionStatus` is null and `executionAvailability` is `not_applicable`. A result message's relation to its original (`message.related_message`) is independent of its relay status.

**Directional state:**
- The `message|neo_x->neo_n3` destination state now rises only from an observed N3 arrival.
- A verified arrival replaces a synthetic destination state stored by an older version, at any nonce.
- `GET /sync/instances` never reports a synthetic destination as `synced`. It reports `unknown` (`MISSING_STATE`) with `dst_synthetic`.
- Health follows the same rule. While the destination is synthetic (before the repair, or after `marked_synthetic`), `GET /health` reports a `sync_state_missing` issue (severity unknown), so the overall status is `unknown`, not `healthy`. `relay_delayed` cannot be assessed for that direction until the first verified arrival replaces the synthetic state.

**Health:** `directions[].relay` and stuck alerts count these messages from their arrival evidence, exactly as for other operations (awaiting, overdue or unverified). The existing pause policy applies: on a direction confirmed paused, an overdue message raises no health issue and no alert. No query was added: the pending and stuck status indexes bound the candidates.

**Existing records:** records written before #54 stay `completed`, and so uncounted, until they are repaired.

1. Stop the server and back up the database (Badger allows one process).
2. Run `bridge-indexer repair store-result-arrival`. This is a dry run and read-only. It prints each message to change and the destination state to change:
   - `arrived`: the record is completed from its stored N3 arrival evidence.
   - `not_arrived`: the record was completed at send, has no arrival evidence, and returns to `pending`.
   - Destination state:
     - `verified_arrival`: a synthetic state is replaced by the highest stored arrival.
     - `behind_arrival`: a verified state below the highest stored arrival is raised to it. An older arrival can leave it there after replacing synthetic bookkeeping.
     - `marked_synthetic`: no arrival is stored, so it is marked synthetic.
   - Alert preview: how many `not_arrived` messages are older than the message stuck threshold, and whether N3 coverage is proven.

   Eligibility comes from the stored settlement evidence, never from the legacy status alone. The command reads only the message withdrawal records and their lifecycle evidence.
3. Run `bridge-indexer repair store-result-arrival --apply`. It writes those records, their status indexes and the destination state in one transaction. Lifecycle evidence, roots, identities and the result-message index are not written. A second run reports nothing to repair.
4. Restart the server.

**After the repair:**
- A `not_arrived` message is counted from the next health check. It is `unverified` until N3 coverage is proven. On proven, current N3 coverage it is `overdue`, then marked stuck and alerted once, unless messaging is paused.
- These alerts arrive in a burst: every such message older than `STUCK_THRESHOLD_MESSAGE` is alerted at the first stuck check. Health stays degraded (`operations_stuck`) until each one is relayed, which may never happen for an old message. The dry run's alert preview gives the upper bound.
- If its arrival is in N3 history that has not been indexed yet, indexing that history completes it.

No chain RPC, scan or replay is needed. To roll back, restore the backup.

### Token pairs from their registration (#69)

A token pair is listed in `GET /sync/instances`, and covered by health, from its on-chain registration instead of its first transfer.

- **Evidence:** `registerToken` initialises the pair's two states on the registering chain at nonce 0 with a zero root, and emits `TokenRegister` naming the pair:
  - N3 Bridge 3.0.0: `TokenRegister(Hash160 NeoN3Token, TokenConfig)`, where `TokenConfig[0]` is the Neo X token.
  - Neo X Bridge 3.0.0: `TokenRegister(address indexed neoXToken, (address neoN3Token, …))`. The deployed implementation contains this topic, and [`fixtures/neox-token-register.json`](fixtures/neox-token-register.json) holds the real NEO and NDMEME registrations.
- **Stored state:** live indexing and recovery store each registration as those two states, with the registration's block, transaction and time:
  - N3: the N3 → Neo X source (deposit state) and the Neo X → N3 destination (withdrawal state).
  - Neo X: the Neo X → N3 source (withdrawal state) and the N3 → Neo X destination (deposit state).

  They are raised like any state, so a state already at a higher nonce is kept. They are written in the checkpoint transaction, never as lifecycle facts.
- **API:** the states carry `initial`, exposed as `src_initial` / `dst_initial`: no request (source) or relay (destination) has happened on the side yet. `src_initial_evidence` / `dst_initial_evidence` say how this is known:
  - `registration_event`: the side's `TokenRegister` was indexed. Its block and time are the registration's.
  - `contract_state`: confirmed from contract state (#72, below). The registration's block and time are unknown, so they are absent, never substituted. Clients should show this as "registration confirmed by contract state, block not indexed", not as a registration at an unavailable block.
  - Both chains registered: both directions are `synced` at nonce 0 with equal zero roots, and the operation list is empty.
  - One chain registered: the other side is missing (`MISSING_STATE`). A token bridge registers paused on both chains, so health raises no issue while it is paused.
  - The first transfer raises the nonce and clears the flag.
- **Nonce 0 means no operation:** a token bridge's first operation gets nonce 1 on both chains (N3 increments before hashing; Neo X uses `state.nonce + 1`; a relay sets the last relayed nonce). The flag states it explicitly, so clients need not infer it.
- **Registrations no indexed event covers (#72):** for example, one indexed before this version, which is not re-read. Read time fills them in from contract state, without replay or database writes. For `/sync/instances` and health, a token side with **no stored state** is the registration's initial state when:
  - **Fresh, consistent read:** the pair's latest read in `GET /bridges/config` is `consistent`, meaning both sides were read fresh in their chain's latest refresh and name each other.
  - **Untouched side:** that side's own token bridge state reads nonce 0 and the 32-byte zero root, as `registerToken` set it.

  The rules:
  - **Stored sides are never replaced.**
  - **Only untouched sides are filled.** A side reading anything else is not filled; its operations are indexed.
  - **Stale or incomplete reads confirm nothing.** For example, while a chain's reads fail, those sides stay missing (`MISSING_STATE`). After a restart, before the first configuration refresh, a pair known only from contract reads is not listed until its first read.
  - **A known pair stays listed.** A pair whose identity is known (both sides' last-read configurations name each other, fixed at registration) is listed even while its read is stale. Its unconfirmed directions are `unknown` (`MISSING_STATE`), and health reports them (`sync_state_missing` while unpaused) instead of the pair disappearing. A pair whose sides were never read, or name other tokens, is not listed from contract state.
  - **Result:** a registered pair with no operations is synced at nonce 0, whichever chain registered before or after this version. A pair with no stored state at all is listed from the read.
- **Recovery:** recovery of a registration's range still stores the event, with its block and time.
- **Recovery counts:** registrations are stored from a recovery batch's `Registrations`, not counted among its lifecycle `observations` (manifest and verifier statistics).

### Destination completions and the source checkpoint (#61)

A destination event completes a source operation in the legacy projection. On Neo X these events complete N3 deposits: native deposit, claimable and claim; token deposit, claimable and claim; message `Execution`; and a message root update of its own nonce. If the operation is not stored yet, the completion is recorded as a deferred completion, which the source checkpoint applies when it stores the operation.

**The race (before #61).** The live Neo X event processor applied these completions while decoding a range, outside any transaction, and before the range's checkpoint. Two interleavings went wrong:
- **Lost completion:**
  1. The completion found no N3 deposit.
  2. The N3 checkpoint stored the deposit.
  3. The completion then wrote its deferred completion.

  The deposit stayed `pending`, or later `stuck`, with an orphaned deferred record, although its destination evidence was stored.
- **Inconsistent index:** `MarkStuck` committed between the completion's read and its write. The `stuck` status index then survived next to the completed record.

Relay counts and alerts use lifecycle evidence, so only the legacy status was wrong.

**Now:**
- A completion reads and writes in one retried transaction: the record lookup (including the exact token pair), the deferred completion, the status index of the current status, and the destination state. The standalone `UpdateOperationCompletion` used by the backfiller works this way.
- The live Neo X processor records its completions. The Neo X checkpoint applies them in its own transaction, as recovery applies its recorded completions, so they commit with the checkpoint they belong to.
- A concurrent commit to the record, its deferred completion or its status makes the transaction conflict, and the retry decides again.
- **Token completions** look the pair up by a range scan, and Badger cannot detect a record inserted into a scanned range. So a source checkpoint storing a token operation still pending deletes the (absent) deferred keys a completion could write, which forces such a completion to conflict.
- **Errors:** a completion that cannot be read or written now fails the Neo X checkpoint, and the range is retried, instead of being logged and skipped. Only the best-effort token-source hint used for a destination-state fallback skips an undecodable bridge-metadata entry, as before.
- **Advanced records:** a checkpoint re-storing an operation that is already stored `completed` or `stuck` leaves it as it is, and leaves any deferred completion naming it for the repair.
- **Unchanged:** the same events complete the same operations. Arrival stays separate from execution.

**Existing records:**
1. Stop the server and back up the database (Badger allows one process).
2. Run `bridge-indexer repair orphaned-deferred-completions`. This is a dry run and read-only. It lists every stored deferred completion:
   - `completed`: the operation it names is stored `pending` or `stuck`. The race left it.
   - `superseded`: another deferred completion of the same operation is applied instead, the one the source checkpoint prefers (exact pair, then by destination token, then unscoped); kept.
   - `awaiting_source`: no operation is stored yet; it is kept.
   - `already_completed`: kept.
   - `ambiguous`: kept, never guessed.

   Token matching is strict. A record names its exact pair, or else matches the single stored pair of the nonce with its destination token. A record never completes a pair with another destination token, and several matching pairs give `ambiguous`. Each record shows the matched operation's status and pair.
3. Run `bridge-indexer repair orphaned-deferred-completions --apply`. It completes each `completed` operation from its deferred completion (transaction, block, time and destination state), as the source checkpoint would have, and removes the deferred record, in one transaction. Lifecycle evidence and result-message indexes are not written, and a second run completes nothing.
4. Restart the server.

No chain RPC, scan or replay is needed. To roll back, restore the backup.

## Contract evidence

The mappings were checked on November 23, 2026 against these pinned official source revisions. Historical event decoding must also match the ABI of the contract implementation at the event's block.

- Neo X native and token events and relay implementations. [INativeBridge](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/interfaces/INativeBridge.sol), [ITokenBridge](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/interfaces/ITokenBridge.sol), [BridgeImpl](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/bridge/BridgeImpl.sol)
- Neo X message events, execution behavior, and metadata/result definitions. [IMessageBridge](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/messageBridge/interfaces/IMessageBridge.sol), [MessageBridge](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/messageBridge/MessageBridge.sol), [AMBTypes](https://github.com/bane-labs/bridge-evm-contracts/blob/a70b698be02bda605b2ba1df02248b99574f85b8/contracts/library/AMBTypes.sol)
- N3 received-root updates, immediate distribution, claimable outcomes, and claiming. [NativeBridgeImpl](https://github.com/bane-labs/bridge-neo-contracts/blob/9a697e3d908a89d0076d2b82c2d5587bcf7b306c/src/main/java/network/bane/bridge/NativeBridgeImpl.java), [TokenBridgeImpl](https://github.com/bane-labs/bridge-neo-contracts/blob/9a697e3d908a89d0076d2b82c2d5587bcf7b306c/src/main/java/network/bane/bridge/TokenBridgeImpl.java)
- N3 message root updates, per-message Store events, and chunked execution results. [MessageBridgeImpl](https://github.com/bane-labs/bridge-neo-contracts/blob/9a697e3d908a89d0076d2b82c2d5587bcf7b306c/src/main/java/network/bane/message/MessageBridgeImpl.java)
