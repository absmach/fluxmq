// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package authcallout

import (
	"context"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"
	"github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/internal/httpclient"
	authv1 "github.com/absmach/fluxmq/pkg/proto/auth/v1"
	"github.com/absmach/fluxmq/pkg/proto/auth/v1/authv1connect"
)

var (
	_ broker.Authenticator             = (*GRPCClient)(nil)
	_ broker.Authorizer                = (*GRPCClient)(nil)
	_ broker.ProtocolPublishAuthorizer = (*GRPCClient)(nil)
)

// GRPCClient implements broker.Authenticator and broker.Authorizer by calling
// a remote AuthService over ConnectRPC (gRPC-compatible).
type GRPCClient struct {
	svc authv1connect.AuthServiceClient
	Options
}

// NewGRPCClient creates a callout client that dials the given base URL.
// The URL should be the ConnectRPC/gRPC server address
// (e.g. "http://localhost:9090"). A nil httpClient selects a default
// transport: unencrypted HTTP/2 for plaintext base URLs, HTTP/2 over TLS
// otherwise.
func NewGRPCClient(httpClient *http.Client, baseURL string, opts ...Option) *GRPCClient {
	if httpClient == nil {
		httpClient = httpclient.DefaultGRPC(baseURL)
	}

	o := DefaultOptions(opts...)
	return &GRPCClient{
		svc:     authv1connect.NewAuthServiceClient(httpClient, baseURL, connect.WithGRPC()),
		Options: o,
	}
}

// Authenticate calls the remote AuthService.Authenticate RPC.
func (c *GRPCClient) Authenticate(ctx context.Context, clientID, username, secret string) (*broker.AuthnResult, error) {
	req := connect.NewRequest(&authv1.AuthnReq{
		ClientId: clientID,
		Username: username,
		Password: secret,
		Protocol: c.Protocol,
	})

	result, err := c.retryWithBackoff(ctx, func() (any, error) {
		attempt, cancel := context.WithTimeout(ctx, c.Timeout)
		defer cancel()
		return c.executeWithBreaker(ctx, func() (any, error) {
			return c.svc.Authenticate(attempt, req)
		})
	}, retriableError)
	if err != nil {
		c.Logger.Info("auth_callout_authenticate",
			slog.String("client_id", clientID),
			slog.String("status", "error"),
			slog.String("error", err.Error()))
		return &broker.AuthnResult{}, err
	}

	res := result.(*connect.Response[authv1.AuthnRes])
	msg := res.Msg
	c.Logger.Info("auth_callout_authenticate",
		slog.String("client_id", clientID),
		slog.String("status", "ok"),
		slog.Bool("authenticated", msg.GetAuthenticated()))

	return &broker.AuthnResult{
		Authenticated: msg.GetAuthenticated(),
		ID:            msg.GetId(),
	}, nil
}

// CanPublish calls the remote AuthService.Authorize RPC for publish.
func (c *GRPCClient) CanPublish(ctx context.Context, clientID string, topic string) bool {
	return c.authorize(ctx, clientID, topic, authv1.Action_ACTION_PUBLISH, c.Protocol)
}

// CanPublishForProtocol calls the remote AuthService.Authorize RPC for a
// publish that arrived over protocol rather than the client's own protocol.
func (c *GRPCClient) CanPublishForProtocol(ctx context.Context, clientID, topic, protocol string) bool {
	return c.authorize(ctx, clientID, topic, authv1.Action_ACTION_PUBLISH, protocolFromName(protocol))
}

// CanSubscribe calls the remote AuthService.Authorize RPC for subscribe.
func (c *GRPCClient) CanSubscribe(ctx context.Context, clientID string, filter string) bool {
	return c.authorize(ctx, clientID, filter, authv1.Action_ACTION_SUBSCRIBE, c.Protocol)
}

func (c *GRPCClient) authorize(ctx context.Context, externalID, topic string, action authv1.Action, protocol Protocol) bool {
	req := connect.NewRequest(&authv1.AuthzReq{
		ExternalId: externalID,
		Topic:      topic,
		Action:     action,
		Protocol:   protocol,
	})

	result, err := c.retryWithBackoff(ctx, func() (any, error) {
		attempt, cancel := context.WithTimeout(ctx, c.Timeout)
		defer cancel()
		return c.executeWithBreaker(ctx, func() (any, error) {
			return c.svc.Authorize(attempt, req)
		})
	}, retriableError)
	if err != nil {
		c.Logger.Info("auth_callout_authorize",
			slog.String("external_id", externalID),
			slog.String("topic", topic),
			slog.String("action", action.String()),
			slog.String("status", "error"),
			slog.String("error", err.Error()))
		return false
	}

	res := result.(*connect.Response[authv1.AuthzRes])
	msg := res.Msg
	c.Logger.Info("auth_callout_authorize",
		slog.String("external_id", externalID),
		slog.String("topic", topic),
		slog.String("action", action.String()),
		slog.String("status", "ok"),
		slog.Bool("authorized", msg.GetAuthorized()))

	return msg.GetAuthorized()
}
