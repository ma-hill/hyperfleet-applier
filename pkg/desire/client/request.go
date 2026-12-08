package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

const (
	retryWindow    = 2 * time.Minute
	attemptTimeout = 10 * time.Second
	backoffCap     = 30 * time.Second
)

var (
	ErrCertificate    = errors.New("desire store gateway certificate verification failed")
	ErrUnreachable    = errors.New("desire store gateway connection failed")
	ErrRetryExhausted = retryExhausted{}
)

// A supervisor may start a new poll after this operation has spent its allowance.
type retryExhausted struct{}

func (retryExhausted) Error() string   { return "desire store retry allowance exhausted" }
func (retryExhausted) Temporary() bool { return true }

// HTTPError identifies a gateway or service response without including credentials or response content.
type HTTPError struct {
	Code   string
	Status int
	record bool
}

func (e *HTTPError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("desire store HTTP %d", e.Status)
	}
	return fmt.Sprintf("desire store HTTP %d %s", e.Status, e.Code)
}

func (e *HTTPError) Unwrap() error {
	switch {
	case e.record && e.Status == http.StatusNotFound && e.Code == "HYPERFLEET-NTF-001":
		return desire.ErrNotFound
	case e.Status == http.StatusConflict && e.Code == "HYPERFLEET-CNF-002":
		return desire.ErrVersionConflict
	case e.Status == http.StatusConflict && e.Code == "HYPERFLEET-CNF-004":
		return desire.ErrOwnerConflict
	default:
		return nil
	}
}

func temporary(err error) bool {
	var response *HTTPError
	if !errors.As(err, &response) {
		return errors.Is(err, ErrUnreachable)
	}
	switch response.Status {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// One retry allowance covers pagination and any status recovery reads. Healthy
// first attempts on unrelated pages do not spend it.
type operation struct {
	client     *Client
	remaining  time.Duration
	delay      time.Duration
	chargeNext bool
}

func (c *Client) operation() *operation {
	return &operation{client: c, remaining: retryWindow, delay: time.Second}
}

func (o *operation) wait(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if delay >= o.remaining {
		return ErrRetryExhausted
	}
	if delay <= 0 {
		return nil
	}
	before := o.client.now()
	err := o.client.sleep(ctx, delay)
	o.remaining -= o.client.now().Sub(before)
	return err
}

func (o *operation) backoff(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, ErrRetryExhausted) || !temporary(err) {
		return err
	}
	o.chargeNext = true
	if o.client.cooldown() > 0 {
		// The next attempt observes the partition-wide server deadline.
		return nil
	}
	delay := o.client.jitter(o.delay)
	o.delay = min(2*o.delay, backoffCap)
	if e := o.wait(ctx, delay); e != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.Join(e, err)
	}
	return nil
}

func (c *Client) cooldown() time.Duration {
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	return c.retryAfter.Sub(c.now())
}

func (c *Client) limit(value string) {
	now := c.now()
	when, err := http.ParseTime(value)
	if err != nil {
		seconds, parseErr := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if parseErr != nil {
			return
		}
		seconds = min(seconds, uint64(math.MaxInt64/int64(time.Second)))
		when = now.Add(time.Duration(seconds) * time.Second) //nolint:gosec // Bounded above.
	}
	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	if when.After(c.retryAfter) {
		c.retryAfter = when
	}
}

func (o *operation) attempt(ctx context.Context, method, path string, payload []byte) ([]byte, error) {
	for delay := o.client.cooldown(); delay > 0; delay = o.client.cooldown() {
		if err := o.wait(ctx, delay); err != nil {
			return nil, errors.Join(err, &HTTPError{Status: http.StatusTooManyRequests})
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.remaining <= 0 {
		return nil, ErrRetryExhausted
	}
	before := o.client.now()
	callCtx, cancel := context.WithTimeout(ctx, min(attemptTimeout, o.remaining))
	defer cancel()
	data, err := o.client.roundTrip(callCtx, method, path, payload)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || o.chargeNext {
		o.remaining -= o.client.now().Sub(before)
	}
	o.chargeNext = false
	return data, err
}

func connectionError(err error) error {
	var certificate *tls.CertificateVerificationError
	if errors.As(err, &certificate) {
		return fmt.Errorf("%w: %w", ErrCertificate, certificate)
	}
	// attempt returns the parent context error when the caller cancels. Keep
	// transport-local cancellation out of the chain so the Read worker requeues it.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	return fmt.Errorf("%w: %w", ErrUnreachable, err)
}

func (c *Client) roundTrip(ctx context.Context, method, path string, payload []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	token, err := os.ReadFile(filepath.Clean(c.tokenFile))
	if err != nil {
		return nil, fmt.Errorf("read projected desire store token: %w", err)
	}
	bearer := strings.TrimSpace(string(token))
	if bearer == "" || strings.ContainsAny(bearer, " \t\r\n") {
		return nil, errors.New("invalid projected desire store token")
	}
	req.Header.Set("Authorization", "ServiceAccount "+bearer)
	req.Header.Set("Accept", "application/json, application/problem+json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, connectionError(err)
	}
	defer resp.Body.Close() //nolint:errcheck // Closing the response body cannot change the HTTP outcome.
	if resp.StatusCode == http.StatusTooManyRequests {
		c.limit(resp.Header.Get("Retry-After"))
	}
	want := http.StatusOK
	if method == http.MethodPut {
		want = http.StatusNoContent
	}
	if resp.StatusCode != want {
		var problem struct {
			Code string `json:"code"`
		}
		// The gateway may omit the body entirely. Never log an arbitrary error body.
		if decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&problem); decodeErr != nil {
			return nil, &HTTPError{Status: resp.StatusCode}
		}
		return nil, &HTTPError{Status: resp.StatusCode, Code: problem.Code, record: req.URL.RawQuery == ""}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResponseBytes+1))
	if int64(len(body)) > c.maxResponseBytes {
		return nil, fmt.Errorf("desire store response exceeds %d bytes", c.maxResponseBytes)
	}
	if err != nil {
		return nil, connectionError(err)
	}
	return body, nil
}

func (o *operation) get(ctx context.Context, path string) ([]byte, error) {
	for {
		data, err := o.attempt(ctx, http.MethodGet, path, nil)
		if err == nil {
			return data, nil
		}
		if retryErr := o.backoff(ctx, err); retryErr != nil {
			return nil, retryErr
		}
	}
}
