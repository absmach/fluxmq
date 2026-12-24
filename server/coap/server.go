// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package coap

import (
	"bytes"
	"cmp"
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
	"github.com/absmach/fluxmq/topics"
	piondtls "github.com/pion/dtls/v3"
	"github.com/plgd-dev/go-coap/v3/dtls"
	dtlsServer "github.com/plgd-dev/go-coap/v3/dtls/server"
	coapmsg "github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/noresponse"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/pkg/runner/periodic"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
)

// Config holds the CoAP server configuration.
type Config struct {
	Address         string
	ShutdownTimeout time.Duration

	// DTLS configuration (if nil, runs plain UDP)
	TLSConfig *piondtls.Config

	// Observations holds the observers of every CoAP listener (RFC 7641).
	// When nil, a GET with the Observe option is answered as a plain GET.
	Observations *Observations

	// ObserveKeepAlive is how long a session holding observations may stay
	// silent before the server pings it. Zero means two minutes.
	ObserveKeepAlive time.Duration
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

	// idleTimeout is how long a session without observations may stay
	// silent, and checkInterval how often sessions are checked; tests
	// shorten them. A zero checkInterval keeps go-coap's.
	idleTimeout   time.Duration
	checkInterval time.Duration
}

// authFromQuery reads the credentials of a request. The client ID is whatever
// the request says it is, so requests from different users may carry the same
// one at the same time; authorization therefore uses the identity a request
// authenticated as, never one looked up by client ID.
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

		idleTimeout: defaultSessionIdleTimeout,
	}

	s.mux.Handle("/mqtt/publish/{topic}", mux.HandlerFunc(s.guarded(s.handlePublish))) //nolint:errcheck // route registration; only fails on duplicate paths which would be a programming error
	s.mux.Handle("/health", mux.HandlerFunc(s.guarded(s.handleHealth)))                //nolint:errcheck // route registration; only fails on duplicate paths which would be a programming error
	s.mux.DefaultHandleFunc(s.guarded(s.handleTopic))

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
	opts := []udpServer.Option{options.WithMux(s.mux), s.sessionMonitor()}
	if s.checkInterval > 0 {
		opts = append(opts, options.WithPeriodicRunner(periodic.New(ctx.Done(), s.checkInterval)))
	}
	server := udp.NewServer(opts...)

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

	opts := []dtlsServer.Option{options.WithMux(s.mux), s.sessionMonitor()}
	if s.checkInterval > 0 {
		opts = append(opts, options.WithPeriodicRunner(periodic.New(ctx.Done(), s.checkInterval)))
	}
	server := dtls.NewServer(opts...)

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

// sessionMonitor keeps sessions that hold observations open while their
// endpoints still answer, and drops the others when they fall silent.
func (s *Server) sessionMonitor() sessionMonitorOption {
	opt := sessionMonitorOption{
		idleTimeout: s.idleTimeout,
		keepAlive:   s.config.ObserveKeepAlive,
	}
	if opt.keepAlive <= 0 {
		opt.keepAlive = defaultObserveKeepAlive
	}
	if s.config.Observations != nil {
		opt.observing = s.config.Observations.observing
	}
	return opt
}

// handleTopic serves a request on a topic path: GET reads the topic and,
// with the Observe option, registers or cancels an observation of it
// (RFC 7641); any other method publishes to it.
func (s *Server) handleTopic(w mux.ResponseWriter, r *mux.Message) {
	if r.Code() == codes.GET {
		s.handleRead(w, r)
		return
	}
	s.handlePublish(w, r)
}

// handleRead answers a GET on a topic with its retained message. With
// Observe 0 it also registers the client as an observer, which then receives
// every message published on the topic, or on any topic the path matches as
// an MQTT filter; with Observe 1 it cancels that observation first.
func (s *Server) handleRead(w mux.ResponseWriter, r *mux.Message) {
	path, err := r.Options().Path()
	if err != nil {
		s.sendResponse(w, codes.BadRequest, "invalid path")
		return
	}
	filter := strings.TrimPrefix(path, "/")
	switch {
	case filter == "":
		s.sendResponse(w, codes.BadRequest, "topic is required in path")
		return
	case filter == "mqtt" || strings.HasPrefix(filter, "mqtt/"):
		s.sendResponse(w, codes.BadRequest, "invalid path")
		return
	}

	observe, observeErr := r.Options().Observe()
	register := observeErr == nil && observe == 0

	filter, ok := s.authorizeRead(w, r, filter)
	if !ok {
		return
	}
	if observeErr == nil && observe == 1 && s.config.Observations != nil {
		s.config.Observations.deregister(w.Conn(), r.Token())
	}

	var (
		seq   uint32
		start func()
	)
	if register && s.config.Observations != nil {
		// A server that cannot add the observer answers as to a plain GET,
		// without the Observe option (RFC 7641 section 4.1).
		seq, start, err = s.config.Observations.register(w.Conn(), r.Token(), filter)
		if err != nil {
			s.logger.Warn("coap_observe_register_failed",
				slog.String("filter", filter),
				slog.String("error", err.Error()))
		} else {
			startAfterResponse(r, start)
		}
	}

	// An observe request, registration or cancellation, is answered 2.05 even
	// with nothing retained: clients take any other code as a failure.
	payload, contentType, found := s.retained(filter)
	if observeErr != nil && !found {
		s.sendResponse(w, codes.NotFound, "no retained message")
		return
	}
	cf, hasCF := mediaType(contentType)
	if !hasCF {
		cf = coapmsg.AppOctets
	}
	err = w.SetResponse(codes.Content, cf, bytes.NewReader(payload))
	if err != nil && !errors.Is(err, noresponse.ErrMessageNotInterested) {
		s.logger.Error("coap_send_response_error", slog.String("error", err.Error()))
	}
	if start == nil {
		return
	}
	if err != nil {
		// No response will be written, so none can be overtaken.
		start()
		return
	}
	w.Message().SetObserve(seq)
}

// startAfterResponse runs start once go-coap has written the response to r,
// whatever response that turns out to be, so no notification overtakes it.
func startAfterResponse(r *mux.Message, start func()) {
	if !responsewriter.AfterWrite(r.Context(), start) {
		start()
	}
}

// authorizeRead authenticates the client and checks that it may subscribe to
// filter. It returns the filter as the subscribe hooks left it, or reports
// false once it has answered the request.
func (s *Server) authorizeRead(w mux.ResponseWriter, r *mux.Message, filter string) (string, bool) {
	if err := topics.ValidateTopicFilter(filter); err != nil {
		s.sendResponse(w, codes.BadRequest, "invalid topic")
		return "", false
	}

	remoteAddr := ""
	if addr := w.Conn().RemoteAddr(); addr != nil {
		remoteAddr = addr.String()
	}
	clientID, username, password := authFromQuery(r, remoteAddr)
	ctx := corebroker.WithIngressProtocol(r.Context(), corebroker.HookProtocolCoAP)
	authenticated, externalID, err := s.broker.ValidateCredentials(ctx, clientID, username, password)
	if err != nil || !authenticated {
		s.logger.Warn("coap_read_auth_failed", slog.String("client_id", clientID), slog.String("filter", filter))
		s.sendResponse(w, codes.Unauthorized, "unauthorized")
		return "", false
	}
	identity := cmp.Or(externalID, clientID)
	filter, _, ok := s.broker.ApplySubscribeHooks(ctx, clientID, externalID, corebroker.HookProtocolCoAP, filter, 0)
	if !ok || !s.broker.CanSubscribeIdentity(ctx, identity, filter) {
		s.logger.Warn("coap_read_forbidden", slog.String("client_id", clientID), slog.String("filter", filter))
		s.sendResponse(w, codes.Forbidden, "forbidden")
		return "", false
	}
	return filter, true
}

// retained returns the retained message of topic. A filter with wildcards
// names no single message, so it has none.
func (s *Server) retained(topic string) ([]byte, string, bool) {
	if strings.ContainsAny(topic, "+#") {
		return nil, "", false
	}
	msgs, err := s.broker.GetRetainedMatching(topic)
	if err != nil || len(msgs) == 0 {
		return nil, "", false
	}
	return msgs[0].PayloadBytes(), msgs[0].PublisherMeta.ContentType, true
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
	authenticated, externalID, err := s.broker.ValidateCredentials(r.Context(), clientID, username, password)
	if err != nil || !authenticated {
		s.logger.Warn("coap_publish_auth_failed",
			slog.String("client_id", clientID),
			slog.String("topic", topic))
		s.sendResponse(w, codes.Unauthorized, "unauthorized")
		return
	}
	identity := cmp.Or(externalID, clientID)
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
	if !s.broker.CanPublishIdentity(corebroker.WithIngressProtocol(r.Context(), corebroker.HookProtocolCoAP), identity, topic) {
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
