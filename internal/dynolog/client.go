// Copyright 2026 The HuaTuo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package dynolog implements the node-local Dynolog RPC client.
package dynolog

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	defaultAddress  = "127.0.0.1:1778"
	rpcTimeout      = 5 * time.Second
	maxResponseSize = 64 << 10
)

// Client opens a new TCP connection for each Dynolog RPC.
type Client struct {
	address string
}

type rpcRequest struct {
	Function string `json:"fn"`
}

// NewClient creates a client for address. An empty address uses the local daemon.
func NewClient(address string) *Client {
	if address == "" {
		address = defaultAddress
	}
	return &Client{address: address}
}

// Version returns the Dynolog daemon version.
func (c *Client) Version(ctx context.Context) (string, error) {
	var response struct {
		Version string `json:"version"`
	}
	request := rpcRequest{Function: "getVersion"}
	if err := c.call(ctx, request.Function, request, &response); err != nil {
		return "", err
	}
	if response.Version == "" {
		return "", errors.New("dynolog getVersion: response missing version")
	}
	return response.Version, nil
}

// Status returns the daemon's status code.
func (c *Client) Status(ctx context.Context) (int, error) {
	var response struct {
		Status *int `json:"status"`
	}
	request := rpcRequest{Function: "getStatus"}
	if err := c.call(ctx, request.Function, request, &response); err != nil {
		return 0, err
	}
	if response.Status == nil {
		return 0, errors.New("dynolog getStatus: response missing status")
	}
	return *response.Status, nil
}

func (c *Client) call(ctx context.Context, function string, request, response any) error {
	requestPayload, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("dynolog %s: encode request: %w", function, err)
	}
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()

	payload, err := c.exchange(ctx, requestPayload)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("dynolog %s: %w", function, ctxErr)
		}
		return fmt.Errorf("dynolog %s: %w", function, err)
	}
	if err := json.Unmarshal(payload, response); err != nil {
		return fmt.Errorf("dynolog %s: decode response: %w", function, err)
	}
	return nil
}

func (c *Client) exchange(ctx context.Context, request []byte) ([]byte, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close() }()
	stopCancellation := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopCancellation()

	// Dyno sends a native-endian int32 length before each JSON payload.
	var header [4]byte
	frame := make([]byte, len(header)+len(request))
	binary.NativeEndian.PutUint32(frame, uint32(len(request)))
	copy(frame[len(header):], request)
	if _, err := conn.Write(frame); err != nil {
		return nil, fmt.Errorf("write request: %w", err)
	}
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, fmt.Errorf("read response length: %w", err)
	}
	size := binary.NativeEndian.Uint32(header[:])
	if size == 0 || size > maxResponseSize {
		return nil, fmt.Errorf("invalid response length %d", int32(size))
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, fmt.Errorf("read response payload: %w", err)
	}
	return payload, nil
}
