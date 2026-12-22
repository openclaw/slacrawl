package cli

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/config"
)

// Cloud health describes the archive reader. Local Slack credentials, desktop
// discovery and SQLite checks cannot establish the remote archive's health.
func (a *App) runRemoteHealth(ctx context.Context, cfg config.Config, command string, format OutputFormat) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	client, err := newRemoteClient(cfg)
	if err != nil {
		return err
	}
	status, err := client.Status(ctx, "slacrawl", cfg.Remote.Archive)
	if err != nil {
		return err
	}
	if status.App != "slacrawl" || status.Archive != cfg.Remote.Archive || status.Mode != "cloud" {
		return errors.New("remote archive status identity differs")
	}
	return a.writeOutput("Remote "+strings.ToUpper(command[:1])+command[1:], status, format, false)
}
