package kolorpc

import (
	"context"
	"net"
	"net/http"

	"connectrpc.com/connect"
	koloipc "github.com/ciranda-dev/kolo-ipc"

	"github.com/ciranda-dev/kolo-rpc/gen/kolo/v1/kolov1connect"
)

// Client calls a Server through the kolo-ipc socket at a path.
type Client struct {
	kolov1connect.NodeServiceClient
	transport *http.Transport
}

// NewClient returns a client of the node listening on the kolo-ipc socket at path; it connects on the first call.
func NewClient(path string, opts ...connect.ClientOption) *Client {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols: &protocols,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return koloipc.Dial(ctx, path)
		},
	}
	return &Client{
		NodeServiceClient: kolov1connect.NewNodeServiceClient(&http.Client{Transport: tr}, "http://kolo", opts...),
		transport:         tr,
	}
}

// Close closes the client's idle connection; calls in progress keep theirs.
func (c *Client) Close() error {
	c.transport.CloseIdleConnections()
	return nil
}
