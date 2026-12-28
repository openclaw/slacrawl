package cli

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/openclaw/slacrawl/internal/store"
	"github.com/stretchr/testify/require"
)

func TestTextOutputShowsControlCharactersAsCodes(t *testing.T) {
	previous := ansiEnabled
	ansiEnabled = false
	t.Cleanup(func() { ansiEnabled = previous })

	label := "ge\an\x1b[1m\nx\u009b\u2028 👋🏽"
	body := "one\ttwo\nthree\r\x7f שלום"
	rows := []store.MessageRow{{ChannelName: label, UserName: label, Text: body}}

	var out bytes.Buffer
	app := &App{Stdout: &out}
	require.NoError(t, app.writeOutput("Messages", rows, FormatText, false))
	require.Contains(t, out.String(), `ge\u0007n\u001b[1m\u000ax\u009b\u2028 👋🏽 by ge\u0007n`)
	require.Contains(t, out.String(), "one\ttwo\nthree\\u000d\\u007f שלום")

	out.Reset()
	require.NoError(t, app.writeOutput("Channels", []map[string]any{{"name": label, "a\nb": 1, `a\u000ab`: 2}}, FormatText, false))
	require.Contains(t, out.String(), `ge\u0007n\u001b[1m\u000ax\u009b\u2028 👋🏽`)
	require.Contains(t, out.String(), `a\u000ab  a\u000ab  name`)

	out.Reset()
	require.NoError(t, app.writeOutput("Messages", rows, FormatJSON, false))
	var decoded []store.MessageRow
	require.NoError(t, json.Unmarshal(out.Bytes(), &decoded))
	require.Equal(t, rows, decoded)
}
