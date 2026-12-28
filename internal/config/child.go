package config

import "os"

// ChildEnvironment is shared by providers and stdio MCP. Each adapter
// explicitly adds the variables its child process is allowed to inherit.
func ChildEnvironment(allowlist []string) []string {
	keys := append([]string{
		"COMSPEC", "HOME", "LOGNAME", "PATH", "PATHEXT", "SHELL", "SYSTEMROOT",
		"TEMP", "TMP", "TMPDIR", "USER", "USERNAME", "WINDIR",
	}, allowlist...)
	env := make([]string, 0, len(keys))
	for _, key := range normalizeStringList(keys) {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}
