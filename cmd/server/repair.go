package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
)

func newRepairCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "repair",
		Short: "Narrow repairs of stored derived state (dry run unless --apply)",
	}
	var apply bool
	source := &cobra.Command{
		Use:   "message-source-provenance",
		Short: "Repair the N3 -> Neo X message source state mirrored from Neo X (block 0, Neo X time)",
		Long: `Reads only the message|neo_n3->neo_x source state and the stored N3 source
operations, and prints a diagnosis: the action, its reason, and the highest
stored source nonce (latest_stored_source_nonce; below the state's nonce, the
latest N3 request is not stored). When the state has no source transaction, it
is restored from the stored source operation at its nonce (its N3 block,
transaction and block time) or, without one, marked synthetic with block,
transaction and time unavailable. Another nonce's operation is never used.
Without --apply nothing is written. Stop the server first: Badger allows one
process. No chain RPC, scan or recovery is run.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
			cfg, err := loadConfig(viper.New(), logger)
			if err != nil {
				return err
			}
			if _, err := os.Stat(cfg.DBPath); err != nil {
				return fmt.Errorf("DB_PATH %s: %w", cfg.DBPath, err) // never create an empty database
			}
			open := openStoreReadOnly
			if apply {
				open = openStore
			}
			store, err := open(cfg.DBPath, logger)
			if err != nil {
				return fmt.Errorf("%w (stop the server first)", err)
			}
			defer func() { _ = store.Close() }()
			r, err := datastore.NewBridgeStateStore(store).RepairMessageDepositSourceProvenance(apply)
			if err != nil {
				return err
			}
			if r == nil {
				fmt.Println("nothing to repair: no message deposit source state is stored")
				return nil
			}
			out, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				return err
			}
			fmt.Println(string(out))
			switch {
			case r.Action == "none":
				fmt.Println("nothing to repair: " + r.Reason)
			case !apply:
				fmt.Println("dry run: re-run with --apply to write the 'after' state")
			}
			return nil
		},
	}
	source.Flags().BoolVar(&apply, "apply", false, "write the repaired state")
	cmd.AddCommand(source)

	var applyArrival bool
	arrival := &cobra.Command{
		Use:   "store-result-arrival",
		Short: "Reconcile Neo X -> N3 store-only and result messages completed at send with their N3 arrival (#54)",
		Long: `Versions before #54 stored Neo X -> N3 store-only and result messages completed
when sent and raised a synthetic message|neo_x->neo_n3 destination state. This
reads only the message withdrawal records and their lifecycle evidence and:
- completes a message with stored N3 arrival evidence from that evidence
  (transaction, block, time);
- returns a message completed at send without arrival evidence to pending,
  so its relay is counted (and alerted when overdue on proven N3 coverage);
- replaces a synthetic destination state with the highest stored N3 arrival,
  or marks it synthetic when none is stored.
Lifecycle evidence, roots, identities and the result-message index are not
written. Without --apply nothing is written; a second run reports nothing.
Stop the server first: Badger allows one process. No chain RPC, scan or
recovery is run.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
			cfg, err := loadConfig(viper.New(), logger)
			if err != nil {
				return err
			}
			if _, err := os.Stat(cfg.DBPath); err != nil {
				return fmt.Errorf("DB_PATH %s: %w", cfg.DBPath, err) // never create an empty database
			}
			open := openStoreReadOnly
			if applyArrival {
				open = openStore
			}
			store, err := open(cfg.DBPath, logger)
			if err != nil {
				return fmt.Errorf("%w (stop the server first)", err)
			}
			defer func() { _ = store.Close() }()
			opStore := datastore.NewOperationStore(store, nil)
			r, err := opStore.RepairStoreResultArrival(applyArrival)
			if err != nil {
				return err
			}
			if r == nil {
				fmt.Println("nothing to repair: every Neo X -> N3 store-only and result message matches its arrival evidence, and the destination state is not synthetic")
				return nil
			}
			out, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				return err
			}
			fmt.Println(string(out))
			// Alert preview: every not_arrived message older than the
			// message stuck threshold is marked stuck and alerted at the
			// first stuck check on proven, current N3 coverage (unless paused).
			threshold := cfg.StuckThresholdMessage
			if threshold == 0 {
				threshold = cfg.StuckThreshold
			}
			cov, err := opStore.DestinationCoverage("neo_n3")
			if err != nil {
				return err
			}
			notArrived, late := 0, 0
			for _, m := range r.Messages {
				if m.Reason == "not_arrived" {
					notArrived++
					if time.Since(m.SentAt) > threshold {
						late++
					}
				}
			}
			if notArrived > 0 {
				if cov.Proven {
					fmt.Printf("%d not_arrived, %d older than the message stuck threshold (%s). N3 coverage is proven: after --apply and a restart, expect up to %d stuck alerts at once at the first stuck check (none while messaging is paused); health stays degraded (operations_stuck) until they are relayed.\n", notArrived, late, threshold, late)
				} else {
					fmt.Printf("%d not_arrived. N3 coverage is not proven (%s): they are reported unverified, with no alert, until it is.\n", notArrived, cov.Reason)
				}
			}
			if !applyArrival {
				fmt.Println("dry run: re-run with --apply to write these changes")
			}
			return nil
		},
	}
	arrival.Flags().BoolVar(&applyArrival, "apply", false, "write the repaired records and state")
	cmd.AddCommand(arrival)

	var applyDeferred bool
	deferred := &cobra.Command{
		Use:   "orphaned-deferred-completions",
		Short: "Complete operations left pending by a deferred completion that raced their source checkpoint (#61)",
		Long: `A destination completion (for example a Neo X distribution, claim, message
execution or root update of an N3 deposit) that raced the source checkpoint
storing the operation could record a deferred completion after the operation
was stored, leaving it legacy pending or stuck. This reads only the deferred
completions and the operations they name and lists each one:
- completed: the operation is stored pending or stuck; --apply completes it
  from the deferred completion (transaction, block, time, destination state),
  as the source checkpoint would have, and removes the deferred record;
- awaiting_source: no operation is stored yet; kept;
- already_completed: kept.
Lifecycle evidence and result-message indexes are not written. Without --apply
nothing is written; a second run completes nothing. Stop the server first:
Badger allows one process. No chain RPC, scan or recovery is run.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
			cfg, err := loadConfig(viper.New(), logger)
			if err != nil {
				return err
			}
			if _, err := os.Stat(cfg.DBPath); err != nil {
				return fmt.Errorf("DB_PATH %s: %w", cfg.DBPath, err) // never create an empty database
			}
			open := openStoreReadOnly
			if applyDeferred {
				open = openStore
			}
			store, err := open(cfg.DBPath, logger)
			if err != nil {
				return fmt.Errorf("%w (stop the server first)", err)
			}
			defer func() { _ = store.Close() }()
			records, err := datastore.NewOperationStore(store, nil).RepairOrphanedDeferredCompletions(applyDeferred)
			if err != nil {
				return err
			}
			orphans := 0
			for _, r := range records {
				if r.Action == "completed" {
					orphans++
				}
			}
			out, err := json.MarshalIndent(records, "", "  ")
			if err != nil {
				return err
			}
			fmt.Println(string(out))
			switch {
			case orphans == 0:
				fmt.Println("nothing to repair: no deferred completion names a pending or stuck operation")
			case !applyDeferred:
				fmt.Printf("dry run: %d operations to complete; re-run with --apply to write them\n", orphans)
			default:
				fmt.Printf("completed %d operations\n", orphans)
			}
			return nil
		},
	}
	deferred.Flags().BoolVar(&applyDeferred, "apply", false, "complete the operations and remove their deferred records")
	cmd.AddCommand(deferred)
	return cmd
}
