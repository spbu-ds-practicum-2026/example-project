// wallet-shardctl performs controlled live topology changes using the same
// shared catalog and account mover used by every Bank instance.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/spbu-ds-practicum-2026/example-project/services/bank-service/internal/sharding"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx := context.Background()
	cancel := func() {}
	// The console's explicit hold flag means the lecturer may pause at STARTED
	// for an arbitrary length of time. Keep the historical safety deadline for
	// every other shardctl invocation.
	holding := false
	for _, arg := range os.Args[2:] {
		if strings.HasPrefix(arg, "--hold-after-started-file=") || arg == "--hold-after-started-file" {
			holding = true
			break
		}
	}
	if !holding {
		ctx, cancel = context.WithTimeout(ctx, 10*time.Minute)
	}
	defer cancel()
	router, err := sharding.FromEnv(ctx)
	if err != nil {
		log.Fatalf("initialize router: %v", err)
	}
	defer router.Close()
	switch os.Args[1] {
	case "rebalance":
		err = rebalance(ctx, router, os.Args[2:])
	case "owner":
		err = account(ctx, router, os.Args[2:], false)
	case "locate":
		err = account(ctx, router, os.Args[2:], true)
	case "members":
		err = members(ctx, router)
	case "failover":
		err = failover(ctx, router, os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `wallet-shardctl <command>

  rebalance --add shard-c [--active shard-a,shard-b,shard-c] [--pause-after-started=3s] [--hold-after-started-file=/tmp/release --hold-after-started-account=<uuid>]
  owner <account-uuid>      print the shared account route
  locate <account-uuid>     print the physical account location
  members                   print active shard IDs and account counts
  failover --shard shard-a  detect and request failover through Patroni`)
}

func rebalance(ctx context.Context, router *sharding.PoolRouter, args []string) error {
	fs := flag.NewFlagSet("rebalance", flag.ContinueOnError)
	add := fs.String("add", "", "shard IDs or ID=DSN entries to add")
	active := fs.String("active", "", "complete target ring membership")
	pause := fs.Duration("pause-after-started", 0, "test hook: pause after a durable move marker (max 30s)")
	holdFile := fs.String("hold-after-started-file", "", "demo hook: wait after durable STARTED until this file exists")
	holdAccount := fs.String("hold-after-started-account", "", "demo hook: only hold this account after STARTED")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *pause < 0 || (*pause > 0 && *holdFile != "") || *pause > 30*time.Second {
		return errors.New("pause-after-started must be between 0 and 30s")
	}
	if *holdFile != "" && (!strings.HasPrefix(*holdFile, "/tmp/") || strings.Contains(*holdFile, "..")) {
		return errors.New("hold-after-started-file must be an isolated /tmp path")
	}
	if err := validateHoldTarget(*holdFile, *holdAccount); err != nil {
		return err
	}
	addMap := make(map[string]string)
	candidates := sharding.ParseNodes(os.Getenv("SHARD_CANDIDATES"))
	for _, entry := range splitCSV(*add) {
		id, dsn, hasDSN := strings.Cut(entry, "=")
		if !hasDSN {
			dsn = candidates[id]
		}
		if strings.TrimSpace(id) == "" || strings.TrimSpace(dsn) == "" {
			return fmt.Errorf("no DSN candidate configured for shard %q", id)
		}
		addMap[id] = dsn
	}
	target := splitCSV(*active)
	if len(target) == 0 {
		for _, s := range router.Shards() {
			target = append(target, s.ID)
		}
		for id := range addMap {
			if !contains(target, id) {
				target = append(target, id)
			}
		}
	}
	sort.Strings(target)
	opts := sharding.RebalanceOptions{}
	if *pause > 0 {
		opts.AfterStarted = func(ctx context.Context, _ string) error {
			timer := time.NewTimer(*pause)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		}
	}
	if *holdFile != "" {
		opts.AfterStarted = func(ctx context.Context, account string) error {
			if !holdAfterStartedFor(account, *holdAccount) {
				return nil
			}
			log.Printf("durable STARTED for account %s; waiting for release file %s", account, *holdFile)
			return waitForReleaseFile(ctx, *holdFile)
		}
	}
	if err := router.RebalanceTo(ctx, target, addMap, opts); err != nil {
		return err
	}
	return writeJSON(map[string]any{"status": "active", "generation": router.Generation(), "active": target})
}

func validateHoldTarget(file, account string) error {
	if file != "" && strings.TrimSpace(account) == "" {
		return errors.New("hold-after-started-account is required with hold-after-started-file")
	}
	if file == "" && account != "" {
		return errors.New("hold-after-started-account requires hold-after-started-file")
	}
	return nil
}

func holdAfterStartedFor(account, target string) bool { return target != "" && account == target }

func waitForReleaseFile(ctx context.Context, path string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func account(ctx context.Context, router *sharding.PoolRouter, args []string, locate bool) error {
	if len(args) != 1 {
		return errors.New("expected one account UUID")
	}
	var shard *sharding.Shard
	var err error
	if locate {
		shard, err = router.LocateAccount(ctx, args[0])
	} else {
		shard, err = router.Route(ctx, args[0])
	}
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{"accountId": args[0], "shardId": shard.ID, "epoch": shard.Epoch, "generation": router.Generation(), "physical": locate})
}

func members(ctx context.Context, router *sharding.PoolRouter) error {
	shards := router.Shards()
	type member struct {
		ID       string `json:"id"`
		Accounts int64  `json:"accounts"`
		Epoch    int64  `json:"epoch"`
	}
	result := make([]member, 0, len(shards))
	for _, s := range shards {
		var n int64
		if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&n); err != nil {
			return err
		}
		result = append(result, member{ID: s.ID, Accounts: n, Epoch: s.Epoch})
	}
	return writeJSON(map[string]any{"generation": router.Generation(), "shards": result})
}

func failover(ctx context.Context, router *sharding.PoolRouter, args []string) error {
	fs := flag.NewFlagSet("failover", flag.ContinueOnError)
	shardID := fs.String("shard", "", "stable shard ID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *shardID == "" {
		return errors.New("--shard is required")
	}
	clusters, err := sharding.ParsePatroniShards(os.Getenv("PATRONI_SHARDS"))
	if err != nil {
		return err
	}
	nodes := clusters[*shardID]
	if len(nodes) == 0 {
		return fmt.Errorf("no Patroni nodes configured for %s", *shardID)
	}
	controller := sharding.FailoverController{Client: &http.Client{Timeout: 2 * time.Second}, PollInterval: time.Second, OnPromoted: func(ctx context.Context, _, _ string) error {
		for _, s := range router.Shards() {
			if s.ID == *shardID {
				_, err := s.Pool.Exec(ctx, `UPDATE shard_control SET epoch=epoch+1,writable=TRUE,updated_at=now() WHERE shard_id=$1`, *shardID)
				return err
			}
		}
		return fmt.Errorf("shard %s is not active", *shardID)
	}}
	result, err := controller.RunOnce(ctx, nodes)
	if err != nil {
		return err
	}
	return writeJSON(result)
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
func contains(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}
func writeJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}
