package cli

import (
	"fmt"
	"strings"
	"unicode"
)

// escapeLine shows control characters, tabs, and line breaks in a label as
// codes such as \u001b so the label stays on one line.
func escapeLine(value string) string {
	return escapeControls(value, false)
}

// escapeText shows control characters as codes and keeps tabs and line breaks.
func escapeText(value string) string {
	return escapeControls(strings.ReplaceAll(value, "\r\n", "\n"), true)
}

// escapeValue applies escapeText to message bodies and escapeLine to every other
// string in a normalized value.
func escapeValue(value any) any {
	switch typed := value.(type) {
	case string:
		return escapeLine(typed)
	case []any:
		for i, item := range typed {
			typed[i] = escapeValue(item)
		}
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			body, ok := item.(string)
			if ok && (key == "text" || key == "normalized_text") {
				out[key] = escapeText(body)
				continue
			}
			out[escapeLine(key)] = escapeValue(item)
		}
		return out
	}
	return value
}

func escapeControls(value string, multiline bool) string {
	var out strings.Builder
	out.Grow(len(value))
	for _, r := range value {
		layout := multiline && (r == '\n' || r == '\t')
		if !layout && (unicode.IsControl(r) || r == '\u2028' || r == '\u2029') {
			fmt.Fprintf(&out, `\u%04x`, r)
		} else {
			out.WriteRune(r)
		}
	}
	return out.String()
}
