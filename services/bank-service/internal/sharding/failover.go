package sharding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ParsePatroniShards parses PATRONI_SHARDS, a JSON object whose values are
// node arrays. The stable shard IDs in the object must match SHARD_NODES.
func ParsePatroniShards(raw string) (map[string][]PatroniNode, error) {
	if strings.TrimSpace(raw) == "" {
		return map[string][]PatroniNode{}, nil
	}
	var shards map[string][]PatroniNode
	if err := json.Unmarshal([]byte(raw), &shards); err != nil {
		return nil, fmt.Errorf("sharding: parse PATRONI_SHARDS: %w", err)
	}
	for shardID, nodes := range shards {
		if shardID == "" || len(nodes) == 0 {
			return nil, fmt.Errorf("sharding: Patroni shard ID and nodes are required")
		}
		seen := make(map[string]bool)
		for i := range nodes {
			nodes[i].URL = strings.TrimRight(nodes[i].URL, "/")
			if nodes[i].Name == "" || nodes[i].URL == "" || seen[nodes[i].Name] {
				return nil, fmt.Errorf("sharding: invalid or duplicate Patroni node in %s", shardID)
			}
			seen[nodes[i].Name] = true
		}
		shards[shardID] = nodes
	}
	return shards, nil
}

// PatroniNode is one PostgreSQL member and its Patroni REST endpoint.
type PatroniNode struct {
	Name string
	URL  string
}

// FailoverResult records the old and new primary selected by the controller.
type FailoverResult struct {
	OldPrimary string
	NewPrimary string
	Requested  bool
}

// FailoverController detects an unavailable primary, asks Patroni to promote
// the healthiest synchronous replica, and waits for Patroni's fenced primary
// endpoint to move. Patroni's DCS lease remains the election authority.
type FailoverController struct {
	Client       *http.Client
	PollInterval time.Duration
	OnPromoted   func(context.Context, string, string) error
	OnError      func(error)
	KnownLeader  string
	lastLeader   string
}

type clusterState struct {
	Members []struct {
		Name  string          `json:"name"`
		Role  string          `json:"role"`
		State string          `json:"state"`
		Lag   json.RawMessage `json:"lag"`
	} `json:"members"`
}

func (c *FailoverController) RunOnce(ctx context.Context, nodes []PatroniNode) (FailoverResult, error) {
	client := c.Client
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Second}
	}
	interval := c.PollInterval
	if interval <= 0 {
		interval = time.Second
	}
	var state clusterState
	var fetched bool
	for _, node := range nodes {
		if err := getJSON(ctx, client, node.URL+"/cluster", &state); err == nil {
			fetched = true
			break
		}
	}
	if !fetched {
		return FailoverResult{}, fmt.Errorf("sharding: no Patroni cluster API available")
	}
	var leader string
	for _, m := range state.Members {
		if m.Role == "leader" || m.Role == "master" || m.Role == "primary" {
			leader = m.Name
			break
		}
	}
	if leader == "" {
		return FailoverResult{}, fmt.Errorf("sharding: Patroni cluster reports no leader")
	}
	previous := c.lastLeader
	if previous == "" {
		previous = c.KnownLeader
	}
	if previous == "" {
		c.lastLeader = leader
	} else if previous != leader {
		c.lastLeader = leader
		result := FailoverResult{OldPrimary: previous, NewPrimary: leader}
		if c.OnPromoted != nil {
			if err := c.OnPromoted(ctx, previous, leader); err != nil {
				return result, fmt.Errorf("sharding: promotion callback: %w", err)
			}
		}
		return result, nil
	}
	byName := make(map[string]PatroniNode, len(nodes))
	for _, n := range nodes {
		byName[n.Name] = n
	}
	primary, ok := byName[leader]
	if !ok {
		return FailoverResult{}, fmt.Errorf("sharding: primary %q has no configured REST endpoint", leader)
	}
	if status(ctx, client, primary.URL+"/primary") == http.StatusOK {
		return FailoverResult{OldPrimary: leader, NewPrimary: leader}, nil
	}
	var candidates []struct {
		name string
		lag  int64
	}
	for _, m := range state.Members {
		healthyState := m.State == "running" || m.State == "streaming"
		replicaRole := m.Role == "replica" || m.Role == "sync_standby" || m.Role == "standby_leader" || m.Role == "async"
		lag, lagKnown := parseLag(m.Lag)
		if m.Name != leader && replicaRole && healthyState && lagKnown {
			if _, ok := byName[m.Name]; ok {
				candidates = append(candidates, struct {
					name string
					lag  int64
				}{m.Name, lag})
			}
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].lag == candidates[j].lag {
			return candidates[i].name < candidates[j].name
		}
		return candidates[i].lag < candidates[j].lag
	})
	if len(candidates) == 0 {
		return FailoverResult{}, fmt.Errorf("sharding: no healthy replica is eligible for promotion")
	}
	result := FailoverResult{OldPrimary: leader}
	for _, candidate := range candidates {
		node := byName[candidate.name]
		if status(ctx, client, node.URL+"/replica?replication_state=streaming") != http.StatusOK || status(ctx, client, node.URL+"/sync") != http.StatusOK {
			continue
		}
		body, _ := json.Marshal(map[string]string{"candidate": candidate.name})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, node.URL+"/failover", bytes.NewReader(body))
		if err != nil {
			return result, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			continue
		}
		result.Requested = true
		deadline := time.NewTicker(interval)
		for {
			if status(ctx, client, node.URL+"/primary") == http.StatusOK {
				result.NewPrimary = candidate.name
				c.lastLeader = candidate.name
				deadline.Stop()
				if c.OnPromoted != nil {
					if err := c.OnPromoted(ctx, leader, candidate.name); err != nil {
						return result, fmt.Errorf("sharding: promotion callback: %w", err)
					}
				}
				return result, nil
			}
			select {
			case <-ctx.Done():
				deadline.Stop()
				return result, ctx.Err()
			case <-deadline.C:
			}
		}
	}
	return result, fmt.Errorf("sharding: Patroni rejected failover request; leader lease may still be active")
}

func parseLag(raw json.RawMessage) (int64, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err == nil {
		value, err := n.Int64()
		return value, err == nil && value >= 0
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return 0, false
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return 0, false
	}
	return value, true
}

// Run continuously checks one Patroni cluster. Patroni remains responsible
// for DCS lease arbitration and demotion; this loop supplies the application's
// failure detector and explicit promotion request.
func (c *FailoverController) Run(ctx context.Context, nodes []PatroniNode) error {
	interval := c.PollInterval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := c.RunOnce(ctx, nodes); err != nil && ctx.Err() == nil && c.OnError != nil {
			c.OnError(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func status(ctx context.Context, client *http.Client, url string) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(url, "/"), nil)
	if err != nil {
		return 0
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func getJSON(ctx context.Context, client *http.Client, url string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(url, "/"), nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}
