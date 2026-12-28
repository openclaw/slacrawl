package mcpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openclaw/slacrawl/internal/config"
)

type StdioOptions struct {
	Command         string
	Args            []string
	EnvAllowlist    []string
	ProtocolVersion string
}

type stdioResult struct {
	response rpcEnvelope
	err      error
}

type StdioClient struct {
	cmd             *exec.Cmd
	stdin           io.WriteCloser
	protocolVersion string
	nextID          atomic.Int64
	writeMu         sync.Mutex
	pendingMu       sync.Mutex
	pending         map[int64]chan stdioResult
	waitCh          chan error
	closeOnce       sync.Once
	waitErr         error
}

func NewStdio(ctx context.Context, opts StdioOptions) (*StdioClient, error) {
	if strings.TrimSpace(opts.Command) == "" {
		return nil, errors.New("MCP stdio command is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, opts.Command, opts.Args...)
	cmd.Env = config.ChildEnvironment(opts.EnvAllowlist)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("open MCP stdio input: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open MCP stdio output: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("open MCP stdio error output: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("start MCP stdio command %q: %w", opts.Command, err)
	}
	client := &StdioClient{
		cmd: cmd, stdin: stdin,
		protocolVersion: opts.ProtocolVersion,
		pending:         make(map[int64]chan stdioResult), waitCh: make(chan error, 1),
	}
	go func() { _, _ = io.Copy(io.Discard, stderr) }()
	go func() {
		// Wait closes stdout. Drain the child's final response first.
		client.readLoop(stdout)
		err := cmd.Wait()
		processErr := errors.New("MCP stdio process exited")
		if err != nil {
			processErr = fmt.Errorf("MCP stdio process exited: %w", err)
		}
		client.failPending(processErr)
		client.waitCh <- err
	}()
	return client, nil
}

func (c *StdioClient) Initialize(ctx context.Context) error {
	return initialize(ctx, c.protocolVersion, c.call, c.notify)
}

func (c *StdioClient) ListTools(ctx context.Context) ([]Tool, error) {
	return listTools(ctx, c.call)
}

func (c *StdioClient) CallToolText(ctx context.Context, name string, arguments map[string]any) (string, error) {
	return callToolText(ctx, c.call, name, arguments)
}

func (c *StdioClient) call(ctx context.Context, method string, params any, out any) error {
	id := c.nextID.Add(1)
	resultCh := make(chan stdioResult, 1)
	c.pendingMu.Lock()
	c.pending[id] = resultCh
	c.pendingMu.Unlock()
	if err := c.write(ctx, map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}); err != nil {
		c.takePending(id)
		return err
	}
	select {
	case <-ctx.Done():
		c.takePending(id)
		return ctx.Err()
	case result := <-resultCh:
		if result.err != nil {
			return result.err
		}
		return result.response.decode(method, out)
	}
}

func (c *StdioClient) notify(ctx context.Context, method string, params any) error {
	return c.write(ctx, map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (c *StdioClient) write(ctx context.Context, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return errors.New("encode MCP stdio request: invalid parameters")
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Write from a goroutine so a child that stops reading stdin cannot
	// park the caller after context cancel. Closing stdin and killing the
	// process unblocks a full pipe, matching provider.Sync.
	errCh := make(chan error, 1)
	go func() {
		_, writeErr := c.stdin.Write(append(raw, '\n'))
		errCh <- writeErr
	}()
	select {
	case <-ctx.Done():
		_ = c.stdin.Close()
		if c.cmd != nil && c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}
		<-errCh
		return ctx.Err()
	case err := <-errCh:
		if err != nil {
			return ioDiagnostic("write MCP stdio request failed", err)
		}
		return nil
	}
}

func (c *StdioClient) readLoop(stdout io.Reader) {
	decoder := json.NewDecoder(bufio.NewReader(stdout))
	for {
		var response rpcEnvelope
		if err := decoder.Decode(&response); err != nil {
			c.failPending(errors.New("decode MCP stdio JSON-RPC response: invalid or closed response stream"))
			return
		}
		var id int64
		if len(response.ID) == 0 || json.Unmarshal(response.ID, &id) != nil {
			continue
		}
		if resultCh := c.takePending(id); resultCh != nil {
			resultCh <- stdioResult{response: response}
		}
	}
}

func (c *StdioClient) takePending(id int64) chan stdioResult {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	ch := c.pending[id]
	delete(c.pending, id)
	return ch
}

func (c *StdioClient) failPending(err error) {
	c.pendingMu.Lock()
	pending := c.pending
	c.pending = make(map[int64]chan stdioResult)
	c.pendingMu.Unlock()
	for _, resultCh := range pending {
		resultCh <- stdioResult{err: err}
	}
}

func (c *StdioClient) Close() error {
	c.closeOnce.Do(func() {
		_ = c.stdin.Close()
		select {
		case c.waitErr = <-c.waitCh:
		case <-time.After(2 * time.Second):
			if c.cmd.Process != nil {
				_ = c.cmd.Process.Kill()
			}
			// A killed server normally reaches waitCh via stdout EOF, but a
			// grandchild that inherited the pipe can hold it open forever;
			// give up after a bound instead of hanging Close.
			select {
			case c.waitErr = <-c.waitCh:
			case <-time.After(5 * time.Second):
				c.waitErr = errors.New("MCP stdio process did not exit after kill")
			}
		}
	})
	return c.waitErr
}
