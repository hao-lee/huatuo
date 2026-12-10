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

package dynolog_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ccfos/huatuo/internal/dynolog"
)

const (
	versionRequest = `{"fn":"getVersion"}`
	statusRequest  = `{"fn":"getStatus"}`
)

func TestRPCVersion(t *testing.T) {
	response := frame(`{"version":"0.5.0"}`)
	client := serveResponse(t, versionRequest, response)
	version, err := client.Version(t.Context())
	require.NoError(t, err)
	require.Equal(t, "0.5.0", version)
}

func TestRPCStatus(t *testing.T) {
	client := serveResponse(t, statusRequest, frame(`{"status":0}`))
	status, err := client.Status(t.Context())
	require.NoError(t, err)
	require.Zero(t, status)
}

func TestRPCRejectsInvalidResponses(t *testing.T) {
	tests := []struct {
		name     string
		response []byte
		wantErr  string
	}{
		{name: "short header", response: []byte{1, 0}, wantErr: "read response length"},
		{name: "empty", response: lengthHeader(0), wantErr: "invalid response length 0"},
		{name: "negative length", response: lengthHeader(-1), wantErr: "invalid response length -1"},
		{name: "oversize", response: lengthHeader(1 << 20), wantErr: "invalid response length"},
		{name: "short payload", response: append(lengthHeader(5), '{'), wantErr: "read response payload"},
		{name: "invalid JSON", response: frame(`{"status":`), wantErr: "decode response"},
		{name: "wrong type", response: frame(`{"status":"1"}`), wantErr: "decode response"},
		{name: "missing status", response: frame(`{}`), wantErr: "response missing status"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := serveResponse(t, statusRequest, tc.response)
			_, err := client.Status(t.Context())
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRPCCanceledWhileWaitingForResponse(t *testing.T) {
	listener := listen(t)
	client := dynolog.NewClient(listener.Addr().String())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := client.Version(ctx)
		result <- err
	}()

	conn, err := listener.Accept()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, receiveRequest(conn, versionRequest))
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
}

func listen(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
	return listener
}

func serveResponse(t *testing.T, expectedRequest string, response []byte) *dynolog.Client {
	t.Helper()
	listener := listen(t)
	result := make(chan error, 1)
	go func() {
		result <- exchange(listener, expectedRequest, response)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		require.NoError(t, <-result)
	})
	return dynolog.NewClient(listener.Addr().String())
}

func exchange(listener *net.TCPListener, expectedRequest string, response []byte) error {
	conn, err := listener.Accept()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := receiveRequest(conn, expectedRequest); err != nil {
		return err
	}
	// Split the length prefix and payload across writes.
	for offset := 0; offset < len(response); offset += 2 {
		if _, err := conn.Write(response[offset:min(offset+2, len(response))]); err != nil {
			return err
		}
	}
	return nil
}

func receiveRequest(conn net.Conn, expectedRequest string) error {
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	expectedFrame := frame(expectedRequest)
	actualFrame := make([]byte, len(expectedFrame))
	if _, err := io.ReadFull(conn, actualFrame); err != nil {
		return err
	}
	if !bytes.Equal(actualFrame, expectedFrame) {
		return fmt.Errorf("request frame = %q, want %q", actualFrame, expectedFrame)
	}
	return nil
}

func frame(payload string) []byte {
	return append(lengthHeader(int32(len(payload))), payload...)
}

func lengthHeader(size int32) []byte {
	return binary.NativeEndian.AppendUint32(nil, uint32(size))
}
