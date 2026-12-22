package slackapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/slack-go/slack"
)

const syncWaitLimit = 15 * time.Minute

// UTC without filename separators. UnixNano cannot represent all valid delays.
const pauseTimeLayout = "20060102T150405.000000000Z"

// A workspace pays once for overlapping pauses, even across different methods.
// Normal requests and local archive work don't consume the wait budget.
type syncWaitBudget struct {
	mu      sync.Mutex
	waiters int
	started time.Time
	spent   time.Duration
	methods map[*methodPause]*methodWait
}

type methodWait struct {
	done  chan struct{}
	cause error // published by closing done under the budget lock
}

func (b *syncWaitBudget) method(p *methodPause) *methodWait {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.methods == nil {
		b.methods = make(map[*methodPause]*methodWait)
	}
	if b.methods[p] == nil {
		b.methods[p] = &methodWait{done: make(chan struct{})}
	}
	return b.methods[p]
}

func (m *methodWait) err() error {
	select {
	case <-m.done:
		return m.cause
	default:
		return nil
	}
}

func (b *syncWaitBudget) wait(ctx context.Context, method *methodWait, delay time.Duration) error {
	b.mu.Lock()
	if method.cause != nil {
		b.mu.Unlock()
		return method.cause
	}
	now := time.Now()
	if b.waiters == 0 {
		b.started = now
	}
	if delay > syncWaitLimit-b.spent-now.Sub(b.started) {
		method.cause = fmt.Errorf("sync rate-limit wait would exceed %s: %w", syncWaitLimit, &slack.RateLimitedError{RetryAfter: delay})
		close(method.done)
		b.mu.Unlock()
		return method.cause
	}
	b.waiters++
	b.mu.Unlock()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-method.done:
	case <-timer.C:
	}
	b.mu.Lock()
	b.waiters--
	if b.waiters == 0 {
		b.spent += time.Since(b.started)
	}
	b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return method.err()
}

type methodPause struct {
	mu    sync.Mutex
	until time.Time
	probe chan struct{}
	dir   string
}

func (c *Client) pauseFor(token, method string) *methodPause {
	key := sha256.Sum256([]byte(token + "\x00" + method))
	p := &methodPause{}
	if c.pauseDir != "" {
		p.dir = filepath.Join(c.pauseDir, fmt.Sprintf("%x", key))
	}
	actual, _ := c.pauses.LoadOrStore(key, p)
	return actual.(*methodPause)
}

const catalogTurn = "catalog_turn_v1"

func catalogScope(workspace string, opts SyncOptions) string {
	scope := fmt.Sprintf("%q %q %q %q %t %t %t", workspace, opts.Since, opts.Channels, opts.ExcludeChannels, opts.Full, opts.LatestOnly, opts.Incremental)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(scope)))
}

// Separate expiry markers let processes extend a pause without a lock or a
// shorter concurrent writer replacing a longer pause. The cache is optional.
func (p *methodPause) refresh(now time.Time) {
	if p.dir == "" {
		return
	}
	entries, _ := os.ReadDir(p.dir)
	for _, entry := range entries {
		until, err := time.Parse(pauseTimeLayout, entry.Name())
		if err != nil || !entry.IsDir() {
			continue
		}
		if !until.After(now) {
			_ = os.Remove(filepath.Join(p.dir, entry.Name()))
		} else if until.After(p.until) {
			p.until = until
		}
	}
}

func (p *methodPause) enter(ctx context.Context, c *Client, now time.Time, request bool) (bool, error) {
	method := &methodWait{}
	if c.run != nil {
		method = c.run.budget.method(p)
	}
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := method.err(); err != nil {
			return false, err
		}
		p.mu.Lock()
		p.refresh(now)
		until, probe := p.until, p.probe
		if until.IsZero() || (!request && !until.After(now) && probe == nil) {
			p.mu.Unlock()
			return false, nil
		}
		if probe == nil && !until.After(now) {
			// Let one waiting worker test the method before releasing the rest.
			p.probe = make(chan struct{})
			p.mu.Unlock()
			return true, nil
		}
		p.mu.Unlock()
		if probe != nil {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-method.done:
				return false, method.cause
			case <-probe:
			}
		} else {
			delay := until.Sub(now)
			if c.run != nil {
				if err := c.run.budget.wait(ctx, method, delay); err != nil {
					return false, err
				}
			} else if delay > syncWaitLimit {
				return false, &slack.RateLimitedError{RetryAfter: delay}
			} else if err := c.sleep(ctx, delay); err != nil {
				return false, err
			}
		}
		now = time.Now()
		if probe == nil && now.Before(until) {
			now = until
		}
	}
}

func (p *methodPause) finish(probe bool, now time.Time, delay time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if probe {
		close(p.probe)
		p.probe = nil
		if !p.until.After(now) {
			p.until = time.Time{}
		}
	}
	if until := now.Add(delay); delay > 0 && until.After(p.until) {
		p.until = until
		if p.dir != "" {
			_ = os.MkdirAll(filepath.Join(p.dir, p.until.UTC().Format(pauseTimeLayout)), 0o700)
		}
	}
}

func rateLimitExceeded(err error) bool {
	var rate *slack.RateLimitedError
	return errors.As(err, &rate)
}

func retry[T any](ctx context.Context, c *Client, token, method string, fn func() (T, error)) (T, error) {
	var zero T
	pause := c.pauseFor(token, method)
	now := time.Now()
	for attempt := 1; ; attempt++ {
		probe, err := pause.enter(ctx, c, now, true)
		if err != nil {
			return zero, err
		}
		value, err := fn()
		now = time.Now()
		var rate *slack.RateLimitedError
		var delay time.Duration
		if errors.As(err, &rate) {
			delay = rate.RetryAfter
			// Allow an immediate retry, but don't spin on repeated zero delays.
			if c.run != nil && attempt > 1 && delay <= 0 {
				delay = time.Second
			}
		}
		pause.finish(probe, now, delay)
		// Doctor, Tail and remote acquisition keep their short retry policy.
		if err == nil {
			return value, nil
		}
		if rate == nil || (c.run == nil && attempt == 3) {
			return zero, err
		}
	}
}
