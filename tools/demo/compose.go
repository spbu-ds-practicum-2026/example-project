package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type PatroniMember struct {
	Name  string `json:"name"`
	Role  string `json:"role"`
	State string `json:"state"`
}

type patroniCluster struct {
	Members []PatroniMember `json:"members"`
}

type Compose struct {
	Root, Project string
	Env           []string
}

func repoRoot() string {
	if _, file, _, ok := runtime.Caller(0); ok {
		return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	}
	return "."
}
func (c Compose) args(args ...string) []string {
	return append([]string{"compose", "-p", c.Project, "-f", filepath.Join(c.Root, "docker-compose.yml"), "-f", filepath.Join(c.Root, "compose.shards.yml"), "-f", filepath.Join(c.Root, "tools/demo/compose.demo.yml")}, args...)
}
func (c Compose) run(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "docker", c.args(args...)...)
	cmd.Dir = c.Root
	cmd.Env = append(os.Environ(), c.Env...)
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return out.Bytes(), fmt.Errorf("docker %s: %w\nstdout: %s\nstderr: %s", strings.Join(c.args(args...), " "), err, out.String(), stderr.String())
	}
	return out.Bytes(), nil
}
func (c Compose) stream(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", c.args(args...)...)
	cmd.Dir = c.Root
	cmd.Env = append(os.Environ(), c.Env...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
func (c Compose) AssertUnused(ctx context.Context) error {
	filter := "label=com.docker.compose.project=" + c.Project
	for _, kind := range [][]string{{"ps", "-a", "-q"}, {"volume", "ls", "-q"}, {"network", "ls", "-q"}} {
		args := append([]string{}, kind...)
		args = append(args, "--filter", filter)
		cmd := exec.CommandContext(ctx, "docker", args...)
		cmd.Dir = c.Root
		var out, stderr bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("check isolated Docker project %s: %w: %s", c.Project, err, stderr.String())
		}
		if strings.TrimSpace(out.String()) != "" {
			return fmt.Errorf("refusing to reuse Docker project %s; existing %s resources found: %s", c.Project, kind[0], strings.TrimSpace(out.String()))
		}
	}
	return nil
}
func (c Compose) SQL(ctx context.Context, router, query string) (string, error) {
	args := []string{"exec", "-T", "-e", "PGPASSWORD=bank_service", "shard-b-1", "psql", "-h", router, "-p", "5432", "-U", "bank_service", "-d", "bank_db", "-X", "-v", "ON_ERROR_STOP=1", "-Atc", query}
	b, err := c.run(ctx, args...)
	return strings.TrimSpace(string(b)), err
}
func (c Compose) ServiceContainer(ctx context.Context, service string) (string, error) {
	b, err := c.run(ctx, "ps", "-a", "-q", service)
	return strings.TrimSpace(string(b)), err
}
func (c Compose) ContainerInspect(ctx context.Context, id, format string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", "inspect", "-f", format, id)
	cmd.Dir = c.Root
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker inspect: %w: %s", err, out.String())
	}
	return strings.TrimSpace(out.String()), nil
}
func (c Compose) Logs(ctx context.Context, service string) (string, error) {
	b, err := c.run(ctx, "logs", "--no-color", service)
	return string(b), err
}
func (c Compose) PatroniCluster(ctx context.Context, shard string) ([]PatroniMember, error) {
	observer := "shard-b-1"
	if shard == "shard-b" {
		observer = "shard-a-2"
	}
	var lastErr error
	for i := 1; i <= 3; i++ {
		b, err := c.run(ctx, "exec", "-T", observer, "wget", "-qO-", fmt.Sprintf("http://%s-%d:8008/cluster", shard, i))
		if err != nil {
			lastErr = err
			continue
		}
		var cluster patroniCluster
		if err := json.Unmarshal(b, &cluster); err != nil {
			lastErr = fmt.Errorf("decode Patroni cluster %s: %w (body %q)", shard, err, b)
			continue
		}
		return cluster.Members, nil
	}
	return nil, fmt.Errorf("read Patroni cluster %s through any member: %w", shard, lastErr)
}
func (c Compose) waitContainerStatus(ctx context.Context, service, want string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		id, err := c.ServiceContainer(ctx, service)
		if err == nil && id != "" {
			status, e := c.ContainerInspect(ctx, id, "{{.State.Status}}")
			if e == nil && status == want {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("service %s did not reach container state %s within %s", service, want, timeout)
}
