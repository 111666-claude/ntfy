//go:build !noserver

package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/server"
)

// TestServe_WebPushConcurrency_ConfigKey verifies the new web-push-fanout-concurrency option is
// wired into the serve flags and can be loaded from server.yml, including the underscore alias.
func TestServe_WebPushConcurrency_ConfigKey(t *testing.T) {
	var found bool
	for _, flag := range flagsServe {
		for _, name := range flag.Names() {
			if name == "web-push-fanout-concurrency" {
				found = true
			}
		}
	}
	require.True(t, found, "web-push-fanout-concurrency flag missing from flagsServe")

	for _, contents := range []string{
		"web-push-fanout-concurrency: 7\n", // Dashed YAML key
		"web_push_fanout_concurrency: 7\n", // Underscore alias, like every other flag
	} {
		filename := filepath.Join(t.TempDir(), "server.yml")
		require.Nil(t, os.WriteFile(filename, []byte(contents), 0600))

		ctx, err := newYamlSourceFromFile(filename, flagsServe)
		require.Nil(t, err)

		value, err := ctx.Int("web-push-fanout-concurrency")
		require.Nil(t, err)
		require.Equal(t, 7, value)
	}

	// The flag's built-in default matches the server-side default, and out-of-range user input
	// is clamped at the boundary where execServe assigns it to the config
	require.Equal(t, server.DefaultWebPushFanoutConcurrency, server.NormalizeWebPushFanoutConcurrency(0))
	require.Equal(t, server.MaxWebPushFanoutConcurrency, server.NormalizeWebPushFanoutConcurrency(1_000_000))
}
