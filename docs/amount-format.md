# Amount format

Operations (`GET /operations`, `GET /operations/{nonce}`) and directional instances (`GET /sync/instances`) carry an optional `amount_format` object that tells a client how to render the raw `amount` ([#32](https://github.com/bane-labs/bridge-indexer-backend/issues/32), [frontend #21](https://github.com/bane-labs/bridge-indexer-frontend/issues/21)).

| Field | Meaning |
| --- | --- |
| `amount_decimals` | Required in the object. Decimals of the raw `amount` as emitted by the source event. Decimal value = `amount / 10^amount_decimals`. |
| `display_precision` | Optional. Configured fractional digits: exactly this many (padded, trailing zeros kept, no decimal point when 0), rounded half up. Absent means not configured: show the exact value without rounding, with trailing fractional zeros and a bare decimal point trimmed. |

`amount` itself is unchanged: a base-10 integer string with no sign, point or exponent. `amount_format` is absent for messages, for legacy token records without both token contracts, and for a token pair not listed below whose decimals cannot be derived from contract-read state (see [pairs not in the table](#pairs-not-in-the-table)). Thousands grouping and compact notation are client concerns and not part of the contract.

```json
{"bridge_type": "native", "direction": "withdrawal", "amount": "12340000000", "amount_format": {"amount_decimals": 8}}
{"bridge_type": "token", "direction": "deposit", "token_contract": "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5", "dest_token_contract": "c28736dc83f4fd43d6fb832fd93c3ee7bb26828f", "amount": "5", "amount_format": {"amount_decimals": 0, "display_precision": 0}}
```

## Event units

Both bridge contracts divide an amount by `10^decimalScalingFactor` before they hash and emit it, so every source event (`NativeDeposit`/`GasDeposit` and `TokenDeposit` on N3, `NativeWithdrawal`/`GasWithdrawal` and `TokenWithdrawal` on Neo X) carries the shared, smaller decimals of the pair. The API's `amount` is always that source-event amount. Neo X destination `TokenDeposit`/`TokenClaimable` events carry the scaled-up Neo X amount, which the indexer does not publish as `amount`. The scaling factors are set when a bridge or token is registered and have no setter.

Mainnet state read on 2026-11-30 (token `decimals()`, N3 `getNativeBridge`/`getTokenBridge`, Neo X `nativeBridge()`/`tokenBridges(address)`):

| Bridge | N3 token (decimals, factor) | Neo X token (decimals, factor) | `amount_decimals` | `display_precision` |
| --- | --- | --- | --- | --- |
| GAS (native) | GAS `d2a4cff31913016155e38e474a2c06d08be276cf` (8, 0) | native GAS (18, 10) | 8 | not configured |
| NEO | `ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5` (0, 0) | `0xc28736dc83f4fd43d6fb832Fd93c3eE7bB26828f` (18, 18) | 0 | 0 |
| NDMEME | `57d1761945697a2257be76b756dcc9c19b512ff1` (8, 0) | `0xE816deE05cf6D0F2a57EB4C489241D8326B5d106` (18, 10) | 8 | not configured |

The values apply in both directions and live in `internal/types/amount_format.go`, keyed by bridge type, source chain and exact token pair. The native entry assumes GAS on both chains, which holds for every network the bridge runs on.

## Pairs not in the table

A token pair without an entry, for example one registered after this table was written, gets its `amount_decimals` from contract-read state (#68).
- **Source:** the bridge configuration collector (`GET /bridges/config`) reads each side's token `decimals()` and `decimalScalingFactor`. The event decimals are `decimals − factor`.
- **When it applies:** only when both sides name each other and both chains give the same value. Otherwise `amount_format` stays absent.
- **No display precision:** a derived format never has `display_precision`, which remains a configured decision, so clients show the exact value.
- **No chain call on requests:** both values are fixed at registration (the factor has no setter), so the last values read serve.
- **Table entries win:** a pair in the table keeps its entry. For GAS, NEO and NDMEME the derived values equal the table.

## Display precision

Display precision is a presentation decision, not a chain fact. The table only sets one where history shows it loses nothing. A scan of every Neo X bridge amount event up to block 8,460,595 counted the fractional digits each historical amount needs, in shared units:

| Bridge | Direction | Operations | Fractional digits needed (count) |
| --- | --- | --- | --- |
| GAS | deposit | 2,953 | 0: 743, 1: 1,574, 2: 80, 3: 10, 4: 8, 5: 1, 6: 3, 7: 19, 8: 515 |
| GAS | withdrawal | 2,264 | 0: 325, 1: 460, 2: 244, 3: 53, 4: 26, 5: 5, 6: 14, 7: 96, 8: 1,041 |
| NEO | both | 419 | 0: all |
| NDMEME | deposit | 27 | 0: 16, 5: 2, 6: 2, 8: 7 |
| NDMEME | withdrawal | 26 | 0: 16, 2: 1, 3: 4, 8: 5 |

NEO is indivisible, so it uses 0. For GAS (current minimum 0.1 in both directions) and NDMEME (current minimum 10,000), a fixed precision below 8 rounds historical amounts, so it remains unset until the owners decide. Setting it is a one-line change per entry.
