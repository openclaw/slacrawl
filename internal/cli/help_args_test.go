package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHelpArgsDoNotSwallowOrdinaryTokens(t *testing.T) {
	t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
	missing := filepath.Join(t.TempDir(), "missing.toml")
	run := func(args []string) (string, error) {
		var output bytes.Buffer
		app := &App{Stdout: &output, Stderr: &output}
		err := app.Run(t.Context(), append([]string{"--config", missing}, args...))
		return output.String(), err
	}
	for _, args := range [][]string{
		{"search", "--help"},
		{"search", "-h"},
		{"search", "help"},
		{"messages", "--help"},
		{"sql", "-h"},
		{"files", "help"},
		{"purge", "help"},
	} {
		t.Run("usage/"+strings.Join(args, " "), func(t *testing.T) {
			out, err := run(args)
			require.NoError(t, err)
			require.Contains(t, out, "Usage:")
		})
	}
	for _, args := range [][]string{
		{"search", "outage", "help"},
		{"search", "--", "help"},
		{"files", "--filename", "help"},
		{"sql", "select", "help"},
		{"purge", "--older-than", "help"},
		{"messages", "--channel", "help"},
	} {
		t.Run("run/"+strings.Join(args, " "), func(t *testing.T) {
			out, err := run(args)
			require.Error(t, err)
			require.NotContains(t, out, "Usage:")
		})
	}
}
