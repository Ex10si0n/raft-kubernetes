package main

import (
	"fmt"
	"github.com/spf13/cobra"
	"os"
)

var (
	apiAddr string
	dryRun  bool
)

// rootCmd is the `rkctl` command
var rootCmd = &cobra.Command{
	Use:   "rkctl",
	Short: "rkctl – CLI for RaftK8s",
	Long:  `Interact with a RaftK8s cluster (apply, delete, get, logs).`,
	Run: func(cmd *cobra.Command, args []string) {
		_ = cmd.Help()
	},
}

// applyCmd is to apply YAML manifests
var applyCmd = &cobra.Command{
	Use:   "apply -f FILE",
	Short: "Create or update resources from YAML/JSON",
	RunE: func(cmd *cobra.Command, args []string) error {
		file, _ := cmd.Flags().GetString("file")
		if file == "" {
			return fmt.Errorf("‑f/‑‑file is required")
		}
		if dryRun {
			fmt.Printf("will POST: %s/svc/apply (dry-run)\n", apiAddr)
			return nil
		}
		err := ApplyConfig(file)
		if err != nil {
			return err
		}
		return nil
	},
}

// deleteCmd is to delete a service or deployment
var deleteCmd = &cobra.Command{
	Use:   "delete [svc|deploy] NAME",
	Short: "Delete a service or deployment",
	Args:  cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		kind, name := args[0], args[1]
		err := DeleteResource(kind, name)
		if err != nil {
			return
		}
	},
}

// getCmd is to list services or deployments
var getCmd = &cobra.Command{
	Use:   "get [svc|deploy]",
	Short: "List services or deployments",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		kind := args[0]
		err := GetResources(kind)
		if err != nil {
			return
		}
	},
}

// logsCmd is to stream logs from a service
var logsCmd = &cobra.Command{
	Use:   "logs SVC_NAME",
	Short: "Stream logs from all replicas of a service",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		svcname := args[0]
		// TODO: WebSocket / SSE or polling to leader
		err := LogService(svcname)
		if err != nil {
			return
		}
	},
}

// init the root command and its sub‑commands
func init() {
	// TODO: init CLI configurations + rk8s cluster
	rootCmd.PersistentFlags().StringVar(&apiAddr, "api", "http://localhost:7001", "RaftK8s API address")
	rootCmd.PersistentFlags().BoolVarP(&dryRun, "dry-run", "n", false, "parse manifest only, skip HTTP request")
	applyCmd.Flags().StringP("file", "f", "", "YAML manifest")
	rootCmd.AddCommand(applyCmd)
	rootCmd.AddCommand(deleteCmd)
	rootCmd.AddCommand(getCmd)
	rootCmd.AddCommand(logsCmd)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		_, err := fmt.Fprintln(os.Stderr, err)
		if err != nil {
			return
		}
		os.Exit(1)
	}
}
