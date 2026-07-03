package patroni

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Client queries the Patroni REST API exposed on port 8008 of the postgres pod.
type Client struct {
	podIP string
	port  int
	http  *http.Client
}

type patroniInfo struct {
	Role  string `json:"role"`
	State string `json:"state"`
}

func NewClient(podIP string, port int) *Client {
	return &Client{
		podIP: podIP,
		port:  port,
		http:  &http.Client{Timeout: 5 * time.Second},
	}
}

// IsLeader returns true if this Patroni node is currently the master/leader.
func (c *Client) IsLeader(ctx context.Context) (bool, error) {
	info, err := c.fetch(ctx)
	if err != nil {
		return false, err
	}
	return info.Role == "master", nil
}

// Reload sends a POST /reload to Patroni (applies config changes without restart).
func (c *Client) Reload(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("http://%s:%d/reload", c.podIP, c.port), nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("patroni reload: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("patroni reload: HTTP %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) fetch(ctx context.Context) (*patroniInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("http://%s:%d/patroni", c.podIP, c.port), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("patroni info: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var info patroniInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("patroni response parse: %w", err)
	}
	return &info, nil
}
