// Package client implements the remote Applier's partition-scoped Desire Store REST client.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

// A full record can include a manifest and an independently written status.
// Give each 2 MiB service write envelope room plus space for the GET metadata.
const defaultMaxResponseBytes = 8 << 20

type Config struct {
	GatewayURL       string `yaml:"gateway_url" mapstructure:"gateway_url"`
	TokenFile        string `yaml:"token_file" mapstructure:"token_file"`
	CABundleFile     string `yaml:"ca_bundle_file" mapstructure:"ca_bundle_file"`
	Partition        string `yaml:"partition" mapstructure:"partition"`
	Enabled          bool   `yaml:"enabled" mapstructure:"enabled"`
	PageSize         int    `yaml:"page_size" mapstructure:"page_size"`
	MaxResponseBytes int64  `yaml:"max_response_bytes" mapstructure:"max_response_bytes"`
}

// Client is safe for concurrent use. Its cache and rate limit belong to one partition.
type Client struct {
	http             *http.Client
	now              func() time.Time
	sleep            func(context.Context, time.Duration) error
	jitter           func(time.Duration) time.Duration
	views            map[desire.DesireType]*view
	retryAfter       time.Time
	collection       string
	partition        string
	tokenFile        string
	rateMu           sync.Mutex
	pageSize         int
	maxResponseBytes int64
}

func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.GatewayURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		strings.Trim(u.EscapedPath(), "/") != "" || u.RawQuery != "" || u.ForceQuery ||
		strings.Contains(cfg.GatewayURL, "#") {
		return nil, errors.New("desire store requires an HTTPS gateway origin")
	}
	if port := u.Port(); port != "" {
		if n, parseErr := strconv.ParseUint(port, 10, 16); parseErr != nil || n == 0 {
			return nil, errors.New("desire store gateway port must be between 1 and 65535")
		}
	}
	if problems := validation.IsDNS1123Label(cfg.Partition); len(problems) != 0 {
		return nil, fmt.Errorf("invalid desire store partition: %s", strings.Join(problems, ", "))
	}
	if cfg.TokenFile == "" || cfg.CABundleFile == "" {
		return nil, errors.New("desire store requires a projected token file and a CA bundle file")
	}
	if cfg.PageSize == 0 {
		cfg.PageSize = 100
	}
	if cfg.PageSize < 1 || cfg.PageSize > 1000 {
		return nil, errors.New("desire store page size must be between 1 and 1000")
	}
	if cfg.MaxResponseBytes == 0 {
		cfg.MaxResponseBytes = defaultMaxResponseBytes
	}
	if cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes == math.MaxInt64 {
		return nil, errors.New("invalid desire store response byte limit")
	}
	pem, err := os.ReadFile(filepath.Clean(cfg.CABundleFile))
	if err != nil {
		return nil, fmt.Errorf("read desire store CA bundle: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("desire store CA bundle contains no certificates")
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("desire store requires the standard HTTP transport")
	}
	transport := base.Clone()
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	c := &Client{
		http: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		collection: u.Scheme + "://" + u.Host + "/api/hyperfleet/desire-store/v1/partitions/" + cfg.Partition + "/desires",
		partition:  cfg.Partition, tokenFile: cfg.TokenFile, pageSize: cfg.PageSize,
		maxResponseBytes: cfg.MaxResponseBytes,
		now:              time.Now, sleep: sleepContext,
		jitter: func(maximum time.Duration) time.Duration {
			return rand.N(maximum + 1) //nolint:gosec // Scheduling jitter is not a security decision.
		},
		views: make(map[desire.DesireType]*view),
	}
	for _, kind := range desire.AllTypes() {
		c.views[kind] = &view{refresh: make(chan struct{}, 1)}
	}
	return c, nil
}

// Close releases idle connections. Cancel outstanding operations through their contexts.
func (c *Client) Close() { c.http.CloseIdleConnections() }

func identifier(id desire.Identity) string {
	return strings.Join([]string{string(id.Type), id.Group, id.Resource, id.Namespace, id.Name}, ":")
}

// errNotAddressable reports an identity this partition-bound client cannot
// turn into a record path: a foreign partition, a missing name, or a
// malformed identity of another desire type.
var errNotAddressable = errors.New("desire identity must name an object of the requested type in the bound partition")

func (c *Client) path(id desire.Identity, kind desire.DesireType) (string, error) {
	if id.ManagementCluster != c.partition || id.Name == "" {
		return "", errNotAddressable
	}
	if err := id.Validate(); err != nil {
		if id.Type == kind {
			return "", err
		}
		return "", errNotAddressable
	}
	if id.Type != kind {
		// The identity is valid but names a record of another desire type.
		// The service routes by the identity, so this operation treats that
		// record as absent rather than reading or writing it.
		return "", desire.ErrNotFound
	}
	return c.collection + "/" + url.PathEscape(identifier(id)), nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
