//go:build !linux

package genl

// Client is a stub on non-Linux platforms; all operations return
// ErrUnsupported.
type Client struct{}

// NewClient always returns ErrUnsupported on non-Linux platforms.
func NewClient() (*Client, error) { return nil, ErrUnsupported }

// Close is a no-op stub.
func (c *Client) Close() error { return nil }

// Connect always returns ErrUnsupported on non-Linux platforms.
func (c *Client) Connect(cfg ConnectConfig) (int, error) { return -1, ErrUnsupported }

// Disconnect always returns ErrUnsupported on non-Linux platforms.
func (c *Client) Disconnect(index int) error { return ErrUnsupported }
