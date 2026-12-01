package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"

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
		Long: `Reads only the message|neo_n3->neo_x source state and the N3 source operation
at its nonce. When that state has no source transaction, it is restored from
the stored source operation (its N3 block, transaction and block time) or,
without one, marked synthetic with block, transaction and time unavailable.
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
				fmt.Println("nothing to repair: the message deposit source state has source provenance, is already marked unavailable, or is absent")
				return nil
			}
			out, err := json.MarshalIndent(r, "", "  ")
			if err != nil {
				return err
			}
			fmt.Println(string(out))
			if !apply {
				fmt.Println("dry run: re-run with --apply to write the 'after' state")
			}
			return nil
		},
	}
	source.Flags().BoolVar(&apply, "apply", false, "write the repaired state")
	cmd.AddCommand(source)
	return cmd
}
