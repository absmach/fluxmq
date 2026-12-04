// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corebroker "github.com/absmach/fluxmq/broker"
	"github.com/absmach/fluxmq/internal/connguard"
	"github.com/absmach/fluxmq/message"
	"github.com/absmach/fluxmq/mqtt/broker"
	piondtls "github.com/pion/dtls/v3"
	"github.com/plgd-dev/go-coap/v3/dtls"
	coapmsg "github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/noresponse"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
)

// Config holds the CoAP server configuration.
type Config struct {
	Address         string
	ShutdownTimeout time.Duration

	// DTLS configuration (if nil, runs plain UDP)
	TLSConfig *piondtls.Config
}

func buildPublishMessage(topic string, data []byte, clientID, externalID, contentType string) *message.Envelope {
	envelope := message.New(topic, data)
	envelope.PublisherMeta.ContentType = contentType
	envelope.BrokerMeta.Source = message.SourceMetadata{ClientID: clientID, ExternalID: externalID, Protocol: message.ProtocolCoAP}
	return envelope
}

// Server is a CoAP server that bridges CoAP to MQTT.
type Server struct {
	config Config
	broker *broker.Broker
	logger *slog.Logger
	mux    *mux.Router
}

func authFromQuery(r *mux.Message, remoteAddr string) (clientID, username, password string) {
	clientID = corebroker.CoAPClientPrefix + remoteAddr

	queries, err := r.Options().Queries()
	if err != nil {
		return clientID, "", ""
	}

	for _, q := range queries {
		key, value, ok := strings.Cut(q, "=")
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "client_id":
			if value != "" {
				clientID = value
			}
		case "username":
			username = value
		case "password", "authorization":
			password = value
		}
	}

	return clientID, username, password
}

// New creates a new CoAP server.
func New(cfg Config, b *broker.Broker, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	s := &Server{
		config: cfg,
		broker: b,
		logger: logger,
		mux:    mux.NewRouter(),
	}

	s.mux.Handle("/mqtt/publish/{topic}", mux.HandlerFunc(s.guarded(s.handlePublish))) //nolint:errcheck // route registration; only fails on duplicate paths which would be a programming error
	s.mux.Handle("/health", mux.HandlerFunc(s.guarded(s.handleHealth)))                //nolint:errcheck // route registration; only fails on duplicate paths which would be a programming error
	s.mux.DefaultHandleFunc(s.guarded(s.handlePublish))

	return s
}

// Listen starts the CoAP server and blocks until the context is cancelled.
func (s *Server) Listen(ctx context.Context) error {
	if s.config.TLSConfig != nil {
		return s.listenDTLS(ctx)
	}
	return s.listenUDP(ctx)
}

// listenUDP starts a plain UDP CoAP server.
func (s *Server) listenUDP(ctx context.Context) error {
	s.logger.Info("coap_udp_server_starting", slog.String("addr", s.config.Address))

	conn, err := net.NewListenUDP("udp", s.config.Address)
	if err != nil {
		return fmt.Errorf("failed to create UDP listener: %w", err)
	}
	return s.serveUDP(ctx, conn)
}

// serveUDP serves CoAP on conn, which is already bound, until ctx is
// cancelled.
func (s *Server) serveUDP(ctx context.Context, conn *net.UDPConn) error {
	server := udp.NewServer(options.WithMux(s.mux))

	errCh := make(chan error, 1)
	go func() {
		if err := server.Serve(conn); err != nil {
			errCh <- err
		}
	}()

	s.logger.Info("coap_udp_server_started", slog.String("addr", conn.LocalAddr().String()))

	select {
	case err := <-errCh:
		return fmt.Errorf("CoAP UDP server error: %w", err)
	case <-ctx.Done():
		s.logger.Info("coap_udp_server_shutdown_initiated")
		server.Stop()
		s.logger.Info("coap_udp_server_stopped")
		return nil
	}
}

// listenDTLS starts a DTLS-secured CoAP server.
func (s *Server) listenDTLS(ctx context.Context) error {
	if s.config.TLSConfig == nil {
		return fmt.Errorf("dtls config is nil")
	}
	isMTLS := s.config.TLSConfig.ClientAuth == piondtls.RequireAndVerifyClientCert
	s.logger.Info("coap_dtls_server_starting",
		slog.String("addr", s.config.Address),
		slog.Bool("mtls", isMTLS))

	listener, err := net.NewDTLSListener("udp", s.config.Address, s.config.TLSConfig)
	if err != nil {
		return fmt.Errorf("failed to create DTLS listener: %w", err)
	}

	server := dtls.NewServer(options.WithMux(s.mux))

	errCh := make(chan error, 1)
	go func() {
		if err := server.Serve(listener); err != nil {
			errCh <- err
		}
	}()

	s.logger.Info("coap_dtls_server_started",
		slog.String("addr", s.config.Address),
		slog.Bool("mtls", isMTLS))

	select {
	case err := <-errCh:
		return fmt.Errorf("CoAP DTLS server error: %w", err)
	case <-ctx.Done():
		s.logger.Info("coap_dtls_server_shutdown_initiated")
		server.Stop()
		listener.Close()
		s.logger.Info("coap_dtls_server_stopped")
		return nil
	}
}

func (s *Server) handlePublish(w mux.ResponseWriter, r *mux.Message) {
	path, err := r.Options().Path()
	if err != nil {
		s.logger.Warn("coap_publish_path_error", slog.String("error", err.Error()))
		s.sendResponse(w, codes.BadRequest, "invalid path")
		return
	}

	// Normalize path to always start with "/"
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	const (
		publishPrefix = "/mqtt/publish/"
		reservedMQTT  = "/mqtt"
		healthPath    = "/health"
	)

	switch {
	case path == "/mqtt/publish" || path == publishPrefix:
		s.logger.Warn("coap_publish_missing_topic")
		s.sendResponse(w, codes.BadRequest, "topic is required in path")
		return
	case strings.HasPrefix(path, publishPrefix):
		// Legacy path: /mqtt/publish/<topic>
		path = "/" + strings.TrimPrefix(path, publishPrefix)
	case path == healthPath:
		s.logger.Warn("coap_publish_invalid_path", slog.String("path", path))
		s.sendResponse(w, codes.BadRequest, "invalid path")
		return
	case path == reservedMQTT || strings.HasPrefix(path, reservedMQTT+"/"):
		s.logger.Warn("coap_publish_invalid_path", slog.String("path", path))
		s.sendResponse(w, codes.BadRequest, "invalid path")
		return
	}

	topic := strings.TrimPrefix(path, "/")
	if topic == "" {
		s.logger.Warn("coap_publish_missing_topic")
		s.sendResponse(w, codes.BadRequest, "topic is required in path")
		return
	}
	payload, err := r.ReadBody()
	if err != nil {
		s.logger.Warn("coap_publish_read_body_error", slog.String("error", err.Error()))
		s.sendResponse(w, codes.BadRequest, "failed to read body")
		return
	}

	remoteAddr := ""
	if addr := w.Conn().RemoteAddr(); addr != nil {
		remoteAddr = addr.String()
	}

	// Placeholder bridge-level auth hook. A concrete SuperMQ-backed auth
	// implementation will be wired in a follow-up step.
	clientID, username, password := authFromQuery(r, remoteAddr)
	authenticated, externalID, err := s.broker.Authenticate(r.Context(), clientID, username, password)
	if err != nil || !authenticated {
		s.logger.Warn("coap_publish_auth_failed",
			slog.String("client_id", clientID),
			slog.String("topic", topic))
		s.sendResponse(w, codes.Unauthorized, "unauthorized")
		return
	}
	var props map[string]string
	hookReq, ok := s.broker.ApplyPublishHooks(r.Context(), corebroker.BlockingHookRequest{
		ClientID:   clientID,
		ExternalID: externalID,
		Protocol:   corebroker.HookProtocolCoAP,
		Topic:      topic,
		Payload:    payload,
		QoS:        0,
		Retain:     false,
		Properties: props,
	})
	if !ok {
		s.logger.Warn("coap_publish_hook_denied",
			slog.String("client_id", clientID),
			slog.String("topic", topic))
		s.sendResponse(w, codes.Forbidden, "forbidden")
		return
	}
	topic, payload, props = hookReq.Topic, hookReq.Payload, hookReq.Properties
	externalID = hookReq.ExternalID
	if !s.broker.CanPublish(corebroker.WithIngressProtocol(r.Context(), corebroker.HookProtocolCoAP), clientID, topic) {
		s.logger.Warn("coap_publish_forbidden",
			slog.String("client_id", clientID),
			slog.String("topic", topic))
		s.sendResponse(w, codes.Forbidden, "forbidden")
		return
	}

	contentType := ""
	if cf, cfErr := r.Options().ContentFormat(); cfErr == nil {
		contentType = cf.String()
	}

	msg := buildPublishMessage(topic, payload, clientID, externalID, contentType)
	msg.PublisherMeta.Properties = message.FilterUserProperties(props)

	s.logger.Debug("coap_publish",
		slog.String("topic", topic),
		slog.Int("payload_size", len(payload)))

	if err := s.broker.Publish(r.Context(), msg); err != nil {
		s.logger.Error("coap_publish_failed", slog.String("error", err.Error()))
		s.sendResponse(w, codes.InternalServerError, "publish failed")
		return
	}

	s.sendResponse(w, codes.Changed, "ok")
}

func (s *Server) handleHealth(w mux.ResponseWriter, r *mux.Message) {
	s.sendResponse(w, codes.Content, "healthy")
}

// guarded wraps a CoAP mux handler with panic recovery. The go-coap library
// dispatches requests on its own worker goroutines; a panic in our handler
// would otherwise propagate up and could crash the server.
//
// A handler that panics replies 5.00. Without a response set, go-coap answers
// a confirmable request with an empty ACK, which promises a separate response
// that never comes, so the client waits out its own timeout.
func (s *Server) guarded(h func(mux.ResponseWriter, *mux.Message)) func(mux.ResponseWriter, *mux.Message) {
	return func(w mux.ResponseWriter, r *mux.Message) {
		remote := ""
		if c := w.Conn(); c != nil {
			if a := c.RemoteAddr(); a != nil {
				remote = a.String()
			}
		}
		defer connguard.Recover(s.logger, "coap", remote)
		returned := false
		defer func() {
			if !returned {
				s.sendResponse(w, codes.InternalServerError, "internal error")
			}
		}()
		h(w, r)
		returned = true
	}
}

// sendResponse sets the reply to the request being handled. go-coap sends it
// once the handler returns, pairing it with the request: it copies the token,
// and over UDP piggybacks it on the ACK of a confirmable request. A message
// written directly to the connection carries neither, so clients cannot match
// it and confirmable requests time out.
//
// A client may decline a class of responses with the No-Response option
// (RFC 7967). go-coap then refuses the response and still acknowledges a
// confirmable request with an empty ACK; that is the client's choice, not an
// error.
func (s *Server) sendResponse(w mux.ResponseWriter, code codes.Code, body string) {
	err := w.SetResponse(code, coapmsg.TextPlain, bytes.NewReader([]byte(body)))
	if err == nil || errors.Is(err, noresponse.ErrMessageNotInterested) {
		return
	}
	s.logger.Error("coap_send_response_error", slog.String("error", err.Error()))
}
