// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const brokerConfigEnv = "FLUXMQ_TEST_BROKER_CONFIG"

// TestListenerFailureExitCode runs the broker in a second process, which is
// this same test with brokerConfigEnv set.
func TestListenerFailureExitCode(t *testing.T) {
	if path := os.Getenv(brokerConfigEnv); path != "" {
		os.Args = []string{"fluxmq", "-config", path}
		main()
		os.Exit(0)
	}

	taken, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = taken.Close() })
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, fmt.Appendf(nil, `
server:
  mqtt:
    tcp: {v3: {addr: %q}, v5: {addr: ""}}
    websocket: {v3: {addr: ""}, v5: {addr: ""}}
  amqp: {plain: {addr: ""}}
  amqp091: {plain: {addr: ""}}
  health_enabled: false
  admin_api_addr: ""
  shutdown_timeout: 1s
storage: {type: memory, badger_dir: %q}
cluster: {enabled: false}
`, taken.Addr().String(), dir), 0o600))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	broker := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestListenerFailureExitCode$")
	broker.Env = append(os.Environ(), brokerConfigEnv+"="+path)
	broker.Dir = dir

	output, err := broker.CombinedOutput()

	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "output: %s", output)
	assert.Equal(t, 1, exit.ExitCode())
	assert.Contains(t, string(output), "address already in use")
	assert.Contains(t, string(output), "MQTT broker stopped", "the broker still shuts down in order")
}
