// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/message"
	clusterv1 "github.com/absmach/fluxmq/pkg/proto/cluster/v1"
	"github.com/absmach/fluxmq/pkg/proto/cluster/v1/clusterv1connect"
)

// mockBrokerClient implements clusterv1connect.BrokerServiceClient for testing
// the sender-side batch logic. Only the batch RPC methods are wired; the rest panic.
type mockBrokerClient struct {
	clusterv1connect.BrokerServiceClient

	forwardPublishBatchFn func(context.Context, *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error)
	routePublishBatchFn   func(context.Context, *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error)
	routeQueueBatchFn     func(context.Context, *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error)
	routePublishFn        func(context.Context, *connect.Request[clusterv1.PublishRequest]) (*connect.Response[clusterv1.PublishResponse], error)
	routeQueueMessageFn   func(context.Context, *connect.Request[clusterv1.RouteQueueMessageRequest]) (*connect.Response[clusterv1.RouteQueueMessageResponse], error)
	settleQueueMessageFn  func(context.Context, *connect.Request[clusterv1.SettleQueueMessageRequest]) (*connect.Response[clusterv1.SettleQueueMessageResponse], error)
}

func (m *mockBrokerClient) SettleQueueMessage(ctx context.Context, req *connect.Request[clusterv1.SettleQueueMessageRequest]) (*connect.Response[clusterv1.SettleQueueMessageResponse], error) {
	return m.settleQueueMessageFn(ctx, req)
}

func (m *mockBrokerClient) RouteQueueMessage(ctx context.Context, req *connect.Request[clusterv1.RouteQueueMessageRequest]) (*connect.Response[clusterv1.RouteQueueMessageResponse], error) {
	return m.routeQueueMessageFn(ctx, req)
}

func (m *mockBrokerClient) RoutePublish(ctx context.Context, req *connect.Request[clusterv1.PublishRequest]) (*connect.Response[clusterv1.PublishResponse], error) {
	return m.routePublishFn(ctx, req)
}

func (m *mockBrokerClient) ForwardPublishBatch(ctx context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
	return m.forwardPublishBatchFn(ctx, req)
}

func (m *mockBrokerClient) RoutePublishBatch(ctx context.Context, req *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
	return m.routePublishBatchFn(ctx, req)
}

func (m *mockBrokerClient) RouteQueueBatch(ctx context.Context, req *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
	return m.routeQueueBatchFn(ctx, req)
}

func newTestTransport(nodeID string, mock *mockBrokerClient) *Transport {
	t := &Transport{
		nodeID:      "self",
		peerClients: map[string]clusterv1connect.BrokerServiceClient{nodeID: mock},
		breakers:    newPeerBreakers(),
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		stopCh:      make(chan struct{}),
	}
	return t
}

func newQueueDelivery(clientID, queueName, messageID, body string) QueueDelivery {
	envelope := message.New("", []byte(body))
	envelope.BrokerMeta.Queue.Name = queueName
	envelope.PublisherMeta.MessageID = messageID
	return QueueDelivery{ClientID: clientID, Message: envelope}
}

// --- SendForwardPublishBatch tests ---

func TestSendForwardPublishBatch_AllSucceed(t *testing.T) {
	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success:   true,
				Delivered: uint32(len(req.Msg.Messages)),
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{
		wireForward(t, testTopicAB, 0, []byte("1")),
		wireForward(t, testTopicCD, 0, []byte("2")),
	}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendForwardPublishBatch_EmptyBatch(t *testing.T) {
	tr := newTestTransport("peer1", &mockBrokerClient{})
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", nil); err != nil {
		t.Fatalf("unexpected error for empty batch: %v", err)
	}
}

func TestSendForwardPublishBatch_PartialFailureRetriesSubset(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			call := callCount.Add(1)
			msgs := req.Msg.Messages

			if call == 1 {
				// First call: 3 messages, index 1 fails
				if len(msgs) != 3 {
					t.Errorf("call 1: expected 3 messages, got %d", len(msgs))
				}
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
					Success:   false,
					Delivered: 2,
					Error:     "partial failure",
					Failures: []*clusterv1.ForwardPublishBatchError{
						{Index: 1, Topic: testTopicBC, Error: "transient"},
					},
				}), nil
			}

			// Second call: only the failed message
			if len(msgs) != 1 {
				t.Errorf("call 2: expected 1 message (retry subset), got %d", len(msgs))
			}
			if got := wireTopic(t, msgs[0].Envelope); got != testTopicBC {
				t.Errorf("call 2: expected topic b/c, got %s", got)
			}
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success:   true,
				Delivered: 1,
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{
		wireForward(t, testTopicAB, 0, []byte("1")),
		wireForward(t, testTopicBC, 0, []byte("2")),
		wireForward(t, testTopicCD, 0, []byte("3")),
	}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", c)
	}
}

func TestSendForwardPublishBatch_TransportError(t *testing.T) {
	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(context.Context, *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			return nil, fmt.Errorf("connection refused")
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{wireForward(t, testTopicAB, 0, nil)}
	err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs)
	if err == nil {
		t.Fatal("expected transport error to propagate")
	}
}

func TestSendForwardPublishBatch_ExhaustsPartialRetries(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			callCount.Add(1)
			// Always fail index 0
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.ForwardPublishBatchError{
					{Index: 0, Error: "persistent error"},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{wireForward(t, "fail/always", 0, nil)}
	err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs)
	if err != nil {
		t.Fatalf("expected nil error for QoS 0 best-effort retries, got: %v", err)
	}
	if c := callCount.Load(); int(c) != maxPartialRetries {
		t.Fatalf("expected %d partial retry calls, got %d", maxPartialRetries, c)
	}
}

func TestSendForwardPublishBatch_ExhaustsPartialRetries_QoS1ReturnsError(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			callCount.Add(1)
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.ForwardPublishBatchError{
					{Index: 0, Error: "persistent error"},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{wireForward(t, "fail/always", 1, nil)}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err == nil {
		t.Fatal("expected error for QoS > 0 after exhausted partial retries")
	}
	if c := callCount.Load(); int(c) != maxPartialRetries {
		t.Fatalf("expected %d partial retry calls, got %d", maxPartialRetries, c)
	}
}

func TestSendForwardPublishBatch_FailedWithoutIndexedFailures(t *testing.T) {
	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success: false,
				Error:   "no forward publish handler configured",
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{wireForward(t, testTopicAB, 1, nil)}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err == nil {
		t.Fatal("expected error when response is unsuccessful without indexed failures")
	}
}

// --- SendPublishBatch tests ---

func TestSendPublishBatch_AllSucceed(t *testing.T) {
	mock := &mockBrokerClient{
		routePublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			return connect.NewResponse(&clusterv1.PublishBatchResponse{
				Success:   true,
				Delivered: uint32(len(req.Msg.Messages)),
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{
		wirePublish(t, "c1", testTopicAB, 0, []byte("1")),
		wirePublish(t, "c2", testTopicCD, 0, []byte("2")),
	}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendPublishBatch_EmptyBatch(t *testing.T) {
	tr := newTestTransport("peer1", &mockBrokerClient{})
	if err := tr.SendPublishBatch(context.Background(), "peer1", nil); err != nil {
		t.Fatalf("unexpected error for empty batch: %v", err)
	}
}

func TestSendPublishBatch_PartialFailureRetriesSubset(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		routePublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			call := callCount.Add(1)
			msgs := req.Msg.Messages

			if call == 1 {
				if len(msgs) != 3 {
					t.Errorf("call 1: expected 3 messages, got %d", len(msgs))
				}
				return connect.NewResponse(&clusterv1.PublishBatchResponse{
					Success:   false,
					Delivered: 2,
					Error:     "partial failure",
					Failures: []*clusterv1.PublishBatchError{
						{Index: 2, ClientId: "c3", Error: "client disconnected"},
					},
				}), nil
			}

			if len(msgs) != 1 {
				t.Errorf("call 2: expected 1 message, got %d", len(msgs))
			}
			if msgs[0].ClientId != "c3" {
				t.Errorf("call 2: expected client c3, got %s", msgs[0].ClientId)
			}
			return connect.NewResponse(&clusterv1.PublishBatchResponse{
				Success:   true,
				Delivered: 1,
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{
		wirePublish(t, "c1", "a", 0, nil),
		wirePublish(t, "c2", "b", 0, nil),
		wirePublish(t, "c3", "c", 0, nil),
	}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", c)
	}
}

func TestSendPublishBatch_TransportError(t *testing.T) {
	mock := &mockBrokerClient{
		routePublishBatchFn: func(context.Context, *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			return nil, fmt.Errorf("connection refused")
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{wirePublish(t, "c1", "a", 0, nil)}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err == nil {
		t.Fatal("expected transport error to propagate")
	}
}

func TestSendPublishBatch_ExhaustsPartialRetries_QoS0BestEffort(t *testing.T) {
	var callCount atomic.Int32
	mock := &mockBrokerClient{
		routePublishBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			callCount.Add(1)
			return connect.NewResponse(&clusterv1.PublishBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.PublishBatchError{
					{Index: 0, ClientId: "c1", Error: testPersistent},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{wirePublish(t, "c1", "a", 0, nil)}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("expected nil error for QoS 0 best-effort retries, got: %v", err)
	}
	if c := callCount.Load(); int(c) != maxPartialRetries {
		t.Fatalf("expected %d partial retry calls, got %d", maxPartialRetries, c)
	}
}

func TestSendPublishBatch_ExhaustsPartialRetries_QoS1ReturnsError(t *testing.T) {
	var callCount atomic.Int32
	mock := &mockBrokerClient{
		routePublishBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			callCount.Add(1)
			return connect.NewResponse(&clusterv1.PublishBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.PublishBatchError{
					{Index: 0, ClientId: "c1", Error: testPersistent},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{wirePublish(t, "c1", "a", 1, nil)}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err == nil {
		t.Fatal("expected error for QoS > 0 after exhausted partial retries")
	}
	if c := callCount.Load(); int(c) != maxPartialRetries {
		t.Fatalf("expected %d partial retry calls, got %d", maxPartialRetries, c)
	}
}

func TestSendPublishBatch_FailedWithoutIndexedFailures(t *testing.T) {
	mock := &mockBrokerClient{
		routePublishBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.PublishBatchRequest]) (*connect.Response[clusterv1.PublishBatchResponse], error) {
			return connect.NewResponse(&clusterv1.PublishBatchResponse{
				Success: false,
				Error:   "no handler configured",
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.PublishRequest{wirePublish(t, "c1", "a", 1, nil)}
	if err := tr.SendPublishBatch(context.Background(), "peer1", msgs); err == nil {
		t.Fatal("expected error when response is unsuccessful without indexed failures")
	}
}

// --- SendRouteQueueBatch tests ---

func TestSendRouteQueueBatch_AllSucceed(t *testing.T) {
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, req *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success:   true,
				Delivered: uint32(len(req.Msg.Messages)),
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
		newQueueDelivery("c2", "q2", "m2", "2"),
	}
	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendRouteQueueBatch_EmptyBatch(t *testing.T) {
	tr := newTestTransport("peer1", &mockBrokerClient{})
	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", nil); err != nil {
		t.Fatalf("unexpected error for empty batch: %v", err)
	}
}

func TestSendRouteQueueBatch_PartialFailureRetriesSubset(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, req *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			call := callCount.Add(1)
			msgs := req.Msg.Messages

			if call == 1 {
				if len(msgs) != 2 {
					t.Errorf("call 1: expected 2 messages, got %d", len(msgs))
				}
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success:   false,
					Delivered: 1,
					Error:     testPartial,
					Failures: []*clusterv1.RouteQueueBatchError{
						{Index: 0, ClientId: "c1", QueueName: "q1", Error: "busy"},
					},
				}), nil
			}

			if len(msgs) != 1 {
				t.Errorf("call 2: expected 1 message, got %d", len(msgs))
			}
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success:   true,
				Delivered: 1,
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
		newQueueDelivery("c2", "q2", "m2", "2"),
	}
	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", c)
	}
}

func TestSendRouteQueueBatch_ClearsFailuresBetweenTransportRetries(t *testing.T) {
	var callCount atomic.Int32

	const (
		peerID       = "peer-route-retry"
		failedClient = "retry-route-client"
		queueName    = "retry-route-queue"
	)

	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, req *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			call := callCount.Add(1)
			switch call {
			case 1:
				if len(req.Msg.Messages) != 2 {
					t.Errorf("call 1: expected 2 messages, got %d", len(req.Msg.Messages))
				}
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success: false,
					Error:   "partial malformed response",
					Failures: []*clusterv1.RouteQueueBatchError{
						{Index: 0, ClientId: failedClient, QueueName: queueName, Error: "busy"},
						{Index: 99, ClientId: "invalid-route-client", QueueName: queueName, Error: "bad index"},
					},
				}), nil
			case 2:
				if len(req.Msg.Messages) != 2 {
					t.Errorf("call 2: expected full batch retry, got %d messages", len(req.Msg.Messages))
				}
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success:   true,
					Delivered: uint32(len(req.Msg.Messages)),
				}), nil
			default:
				t.Errorf("unexpected route queue batch call %d", call)
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success: true,
				}), nil
			}
		},
	}
	tr := newTestTransport(peerID, mock)

	deliveries := []QueueDelivery{
		newQueueDelivery(failedClient, queueName, "retry-route-message", "retry-route-payload"),
		newQueueDelivery("delivered-route-client", queueName, "delivered-route-message", "delivered-route-payload"),
	}
	if err := tr.SendRouteQueueBatch(context.Background(), peerID, deliveries); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected malformed response retry to stop after success, got %d calls", c)
	}
}

func TestSendRouteQueueBatch_TransportError(t *testing.T) {
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(context.Context, *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			return nil, fmt.Errorf("connection refused")
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
	}
	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries); err == nil {
		t.Fatal("expected transport error to propagate")
	}
}

func TestSendRouteQueueBatch_ExhaustsPartialRetriesReturnsError(t *testing.T) {
	var callCount atomic.Int32
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			callCount.Add(1)
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.RouteQueueBatchError{
					{Index: 0, ClientId: "c1", QueueName: "q1", Error: testPersistent},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
	}
	err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries)
	if err == nil {
		t.Fatal("expected error after exhausted partial retries")
	}
	if !strings.Contains(err.Error(), "persistent") {
		t.Fatalf("expected final error to preserve failure reason, got %v", err)
	}
	if c := callCount.Load(); int(c) != maxPartialRetries {
		t.Fatalf("expected %d partial retry calls, got %d", maxPartialRetries, c)
	}
}

func TestSendRouteQueueBatch_WrapsSentinelWhenAllFailuresNotConnected(t *testing.T) {
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.RouteQueueBatchError{
					{Index: 0, ClientId: "c1", QueueName: "q1", Error: testNoSession, ClientNotConnected: true},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
	}
	err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries)
	if err == nil {
		t.Fatal("expected error after exhausted partial retries")
	}
	if !errors.Is(err, corebroker.ErrClientNotConnected) {
		t.Fatalf("expected wrapped ErrClientNotConnected, got %v", err)
	}
}

func TestSendRouteQueueBatch_DoesNotWrapSentinelOnMixedFailures(t *testing.T) {
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success: false,
				Error:   testAlwaysFails,
				Failures: []*clusterv1.RouteQueueBatchError{
					{Index: 0, ClientId: "c1", QueueName: "q1", Error: "client not connected", ClientNotConnected: true},
					{Index: 1, ClientId: "c2", QueueName: "q2", Error: "queue busy", ClientNotConnected: false},
				},
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
		newQueueDelivery("c2", "q2", "m2", "2"),
	}
	err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries)
	if err == nil {
		t.Fatal("expected error after exhausted partial retries")
	}
	if errors.Is(err, corebroker.ErrClientNotConnected) {
		t.Fatalf("mixed failures must not wrap the not-connected sentinel, got %v", err)
	}
}

func TestSendRouteQueueBatch_FailedWithoutIndexedFailures(t *testing.T) {
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, _ *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
				Success: false,
				Error:   "no queue handler configured",
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		newQueueDelivery("c1", "q1", "m1", "1"),
	}
	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries); err == nil {
		t.Fatal("expected error when response is unsuccessful without indexed failures")
	}
}

func TestSendRouteQueueBatch_PartialFailureWithNilDeliveryRetriesCorrectSubset(t *testing.T) {
	var callCount atomic.Int32
	mock := &mockBrokerClient{
		routeQueueBatchFn: func(_ context.Context, req *connect.Request[clusterv1.RouteQueueBatchRequest]) (*connect.Response[clusterv1.RouteQueueBatchResponse], error) {
			call := callCount.Add(1)

			switch call {
			case 1:
				if len(req.Msg.Messages) != 2 {
					t.Errorf("call 1: expected 2 wire messages, got %d", len(req.Msg.Messages))
				}
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success: false,
					Error:   testPartial,
					Failures: []*clusterv1.RouteQueueBatchError{
						{Index: 0, ClientId: "c1", QueueName: "q1", Error: "transient"},
					},
				}), nil
			case 2:
				if len(req.Msg.Messages) != 1 {
					t.Errorf("call 2: expected 1 wire message, got %d", len(req.Msg.Messages))
				}
				if len(req.Msg.Messages) == 1 && req.Msg.Messages[0].ClientId != "c1" {
					t.Errorf("call 2: expected retry for client c1, got %s", req.Msg.Messages[0].ClientId)
				}
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success: true,
				}), nil
			default:
				t.Errorf("unexpected call %d", call)
				return connect.NewResponse(&clusterv1.RouteQueueBatchResponse{
					Success: true,
				}), nil
			}
		},
	}
	tr := newTestTransport("peer1", mock)

	deliveries := []QueueDelivery{
		{ClientID: "nil", Message: nil},
		newQueueDelivery("c1", "q1", "m1", "1"),
		newQueueDelivery("c2", "q2", "m2", "2"),
	}

	if err := tr.SendRouteQueueBatch(context.Background(), "peer1", deliveries); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", c)
	}
}

// --- Multi-index partial failure ---

func TestSendForwardPublishBatch_MultipleFailuresRetried(t *testing.T) {
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			call := callCount.Add(1)
			msgs := req.Msg.Messages

			if call == 1 {
				// 5 messages, indices 0, 2, 4 fail
				if len(msgs) != 5 {
					t.Errorf("call 1: expected 5 messages, got %d", len(msgs))
				}
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
					Success:   false,
					Delivered: 2,
					Error:     testPartial,
					Failures: []*clusterv1.ForwardPublishBatchError{
						{Index: 0, Error: testFail},
						{Index: 2, Error: testFail},
						{Index: 4, Error: testFail},
					},
				}), nil
			}

			// Second call: exactly the 3 failed messages
			if len(msgs) != 3 {
				t.Errorf("call 2: expected 3 messages, got %d", len(msgs))
			}
			wantTopics := []string{"t0", "t2", "t4"}
			for i, want := range wantTopics {
				if got := wireTopic(t, msgs[i].Envelope); got != want {
					t.Errorf("call 2: msg[%d] topic = %s, want %s", i, got, want)
				}
			}
			return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
				Success:   true,
				Delivered: 3,
			}), nil
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := make([]*clusterv1.ForwardPublishRequest, 5)
	for i := range msgs {
		msgs[i] = wireForward(t, fmt.Sprintf("t%d", i), 0, nil)
	}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", c)
	}
}

func TestSendForwardPublishBatch_ShrinkingRetries(t *testing.T) {
	// Each retry fixes one message, batch shrinks: 3 → 2 → 1 → success
	var callCount atomic.Int32

	mock := &mockBrokerClient{
		forwardPublishBatchFn: func(_ context.Context, req *connect.Request[clusterv1.ForwardPublishBatchRequest]) (*connect.Response[clusterv1.ForwardPublishBatchResponse], error) {
			call := callCount.Add(1)
			msgs := req.Msg.Messages

			switch call {
			case 1:
				if len(msgs) != 3 {
					t.Errorf("call 1: expected 3, got %d", len(msgs))
				}
				// All 3 fail
				failures := make([]*clusterv1.ForwardPublishBatchError, len(msgs))
				for i := range msgs {
					failures[i] = &clusterv1.ForwardPublishBatchError{Index: uint32(i), Error: testFail}
				}
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
					Success: false, Failures: failures, Error: "all failed",
				}), nil
			case 2:
				if len(msgs) != 3 {
					t.Errorf("call 2: expected 3, got %d", len(msgs))
				}
				// Index 0 succeeds, 1 and 2 still fail
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
					Success: false, Delivered: 1, Error: testPartial,
					Failures: []*clusterv1.ForwardPublishBatchError{
						{Index: 1, Error: testFail},
						{Index: 2, Error: testFail},
					},
				}), nil
			case 3:
				if len(msgs) != 2 {
					t.Errorf("call 3: expected 2, got %d", len(msgs))
				}
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{
					Success: true, Delivered: 2,
				}), nil
			default:
				t.Errorf("unexpected call %d", call)
				return connect.NewResponse(&clusterv1.ForwardPublishBatchResponse{Success: true}), nil
			}
		},
	}
	tr := newTestTransport("peer1", mock)

	msgs := []*clusterv1.ForwardPublishRequest{
		wireForward(t, "a", 0, nil), wireForward(t, "b", 0, nil), wireForward(t, "c", 0, nil),
	}
	if err := tr.SendForwardPublishBatch(context.Background(), "peer1", msgs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c := callCount.Load(); c != 3 {
		t.Fatalf("expected 3 calls, got %d", c)
	}
}

// wireForward, wirePublish and wireTopic keep these tests expressed in the terms
// they assert on — a topic and a QoS — now that the wire carries one opaque
// envelope instead of flattened fields.
func wireForward(t *testing.T, topic string, qos byte, payload []byte) *clusterv1.ForwardPublishRequest {
	t.Helper()
	return &clusterv1.ForwardPublishRequest{Envelope: wireEnvelope(t, topic, qos, payload)}
}

func wirePublish(t *testing.T, clientID, topic string, qos byte, payload []byte) *clusterv1.PublishRequest {
	t.Helper()
	return &clusterv1.PublishRequest{ClientId: clientID, Envelope: wireEnvelope(t, topic, qos, payload)}
}

func wireEnvelope(t *testing.T, topic string, qos byte, payload []byte) []byte {
	t.Helper()
	msg := message.New(topic, payload)
	defer message.Release(msg)
	msg.BrokerMeta.Delivery.QoS = qos
	encoded, err := message.MarshalBinary(msg)
	if err != nil {
		t.Fatalf("encode wire envelope: %v", err)
	}
	return encoded
}

func wireTopic(t *testing.T, encoded []byte) string {
	t.Helper()
	msg, err := message.UnmarshalBinary(encoded)
	if err != nil {
		t.Fatalf("decode wire envelope: %v", err)
	}
	defer message.Release(msg)
	return msg.Topic
}
