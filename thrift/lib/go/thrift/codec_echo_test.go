// Copyright (c) Meta Platforms, Inc. and affiliates.

package thrift

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/dummy"
	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	dummyif "github.com/facebook/fbthrift/thrift/test/go/if/dummy"
	"github.com/stretchr/testify/require"
)

func newCodecEchoClient(t testing.TB, transport TransportID, protocol types.ProtocolID) dummyif.DummyClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := NewServer(dummyif.NewDummyProcessor(&dummy.DummyHandler{}), listener, transport)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.ServeContext(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	channel, err := NewClient(getClientTransportOption(transport), WithProtocolID(protocol),
		WithIoTimeout(10*time.Second), WithDialer(func() (net.Conn, error) {
			return net.DialTimeout("tcp", listener.Addr().String(), 10*time.Second)
		}))
	require.NoError(t, err)
	client := dummyif.NewDummyChannelClient(channel)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func TestCodecEchoRoundTrip(t *testing.T) {
	for _, transport := range []TransportID{TransportIDHeader, TransportIDRocket, TransportIDUpgradeToRocket} {
		for _, protocol := range []types.ProtocolID{types.ProtocolIDBinary, types.ProtocolIDCompact} {
			t.Run(fmt.Sprintf("%s/%d", transport, protocol), func(t *testing.T) {
				client := newCodecEchoClient(t, transport, protocol)
				for _, size := range []int{0, 1, 16, 63, 64, 65, 127, 128, 1024, 65536} {
					value := strings.Repeat("\x00\xffx", (size+2)/3)[:size]
					got, err := client.Echo(t.Context(), value)
					require.NoError(t, err)
					require.Equal(t, value, got)
				}
			})
		}
	}
}

func BenchmarkCodecEcho(b *testing.B) {
	for _, transport := range []TransportID{TransportIDHeader, TransportIDRocket, TransportIDUpgradeToRocket} {
		for _, protocol := range []types.ProtocolID{types.ProtocolIDBinary, types.ProtocolIDCompact} {
			for _, size := range []int{16, 65, 1024, 65536} {
				b.Run(fmt.Sprintf("%s/%d/%d", transport, protocol, size), func(b *testing.B) {
					client := newCodecEchoClient(b, transport, protocol)
					value := strings.Repeat("x", size)
					got, err := client.Echo(b.Context(), value)
					require.NoError(b, err)
					require.Equal(b, value, got)
					samples := make([]int64, 8192)
					count := 0
					b.ReportAllocs()
					b.SetBytes(int64(2 * size))
					for b.Loop() {
						start := time.Now()
						got, err = client.Echo(b.Context(), value)
						samples[count%len(samples)] = time.Since(start).Nanoseconds()
						count++
						if err != nil || got != value {
							b.Fatalf("echo mismatch or error: %v", err)
						}
					}
					samples = samples[:min(count, len(samples))]
					slices.Sort(samples)
					b.ReportMetric(float64(samples[len(samples)/2]), "p50-ns")
					b.ReportMetric(float64(samples[(len(samples)-1)*99/100]), "p99-ns")
					b.ReportMetric(float64(samples[(len(samples)-1)*999/1000]), "p999-ns")
				})
			}
		}
	}
}
