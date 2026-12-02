// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	amqpbroker "github.com/absmach/fluxmq/amqp/broker"
	amqp1broker "github.com/absmach/fluxmq/amqp1/broker"
	corebroker "github.com/absmach/fluxmq/broker"
	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage"
)

const (
	sessionStateConnected    = "connected"
	sessionStateDisconnected = "disconnected"

	protocolAMQP091 = "amqp0.9.1"
)

type sessionSubscriptionResponse struct {
	ConsumerCount     *int    `json:"consumer_count,omitempty"`
	Filter            string  `json:"filter"`
	QoS               byte    `json:"qos"`
	NoLocal           bool    `json:"no_local"`
	RetainAsPublished bool    `json:"retain_as_published"`
	RetainHandling    byte    `json:"retain_handling"`
	ConsumerGroup     string  `json:"consumer_group,omitempty"`
	SubscriptionID    *uint32 `json:"subscription_id,omitempty"`
}

type sessionResponse struct {
	ConsumerCount     *int                          `json:"consumer_count,omitempty"`
	Transport         string                        `json:"transport,omitempty"`
	ClientID          string                        `json:"client_id"`
	ConnectionName    string                        `json:"connection_name,omitempty"`
	State             string                        `json:"state"`
	Connected         bool                          `json:"connected"`
	Protocol          string                        `json:"protocol"`
	Version           int                           `json:"version"`
	CleanStart        bool                          `json:"clean_start"`
	ExpiryInterval    uint32                        `json:"expiry_interval"`
	ConnectedAt       *time.Time                    `json:"connected_at,omitempty"`
	DisconnectedAt    *time.Time                    `json:"disconnected_at,omitempty"`
	ReceiveMaximum    uint16                        `json:"receive_maximum"`
	MaxPacketSize     uint32                        `json:"max_packet_size"`
	TopicAliasMax     uint16                        `json:"topic_alias_max"`
	RequestResponse   bool                          `json:"request_response"`
	RequestProblem    bool                          `json:"request_problem"`
	HasWill           bool                          `json:"has_will"`
	SubscriptionCount int                           `json:"subscription_count"`
	InflightCount     int                           `json:"inflight_count"`
	OfflineQueueDepth int                           `json:"offline_queue_depth"`
	Subscriptions     []sessionSubscriptionResponse `json:"subscriptions,omitempty"`
}

type listSessionsResponse struct {
	Sessions      []sessionResponse `json:"sessions"`
	NextPageToken string            `json:"next_page_token,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.broker == nil && s.amqpBroker == nil && s.amqp1Broker == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "broker not available")
		return
	}

	state := strings.TrimSpace(r.URL.Query().Get("state"))
	if !validSessionState(state) {
		writeAPIError(w, http.StatusBadRequest, "state must be one of: connected, disconnected, all")
		return
	}

	limit := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			writeAPIError(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = parsed
	}

	prefix := strings.TrimSpace(r.URL.Query().Get("prefix"))
	pageToken := strings.TrimSpace(r.URL.Query().Get("page_token"))

	sessions, nextPageToken, err := s.listSessions(r.Context(), prefix, state, limit, pageToken)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, listSessionsResponse{
		Sessions:      sessions,
		NextPageToken: nextPageToken,
	})
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/api/v1/sessions/" {
		s.handleSessions(w, r)
		return
	}

	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.broker == nil && s.amqpBroker == nil && s.amqp1Broker == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "broker not available")
		return
	}

	clientID, ok := sessionIDFromPath(r)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "session not found")
		return
	}

	if s.broker != nil {
		snapshot, err := s.broker.GetSessionSnapshot(r.Context(), clientID)
		if err == nil {
			writeJSON(w, http.StatusOK, sessionToResponse(*snapshot))
			return
		}
		if !errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	if s.amqpBroker != nil && corebroker.IsAMQP091Client(clientID) {
		connID := strings.TrimPrefix(clientID, corebroker.AMQP091ClientPrefix)
		if s.amqpBroker.HasConnection(connID) {
			writeJSON(w, http.StatusOK, s.amqpSession(clientID, true))
			return
		}
	}

	if s.amqp1Broker != nil && corebroker.IsAMQP1Client(clientID) {
		if snap, ok := s.amqp1Broker.ConnectionSnapshot(strings.TrimPrefix(clientID, corebroker.AMQP1ClientPrefix)); ok {
			writeJSON(w, http.StatusOK, amqp1SessionResponse(snap, true))
			return
		}
	}

	writeAPIError(w, http.StatusNotFound, "session not found")
}

func (s *Server) listSessions(ctx context.Context, prefix, state string, limit int, pageToken string) ([]sessionResponse, string, error) {
	byClientID := make(map[string]sessionResponse)

	// MQTT sessions are paged by their broker, because a snapshot reads the
	// message and subscription stores. mqttNext bounds this page when MQTT has
	// more: merging a later client would move the page token past MQTT sessions
	// that have not been returned yet.
	mqttNext := ""
	if s.broker != nil {
		snapshots, next, err := s.broker.ListSessions(ctx, mqttbroker.SessionListFilter{
			Prefix:    prefix,
			State:     state,
			Limit:     limit,
			PageToken: pageToken,
		})
		if err != nil {
			return nil, "", err
		}
		mqttNext = next
		for _, snapshot := range snapshots {
			resp := sessionToResponse(snapshot)
			byClientID[resp.ClientID] = resp
		}
	}

	inPage := func(clientID string) bool {
		return strings.HasPrefix(clientID, prefix) && clientID > pageToken &&
			(mqttNext == "" || clientID <= mqttNext)
	}

	if s.amqp1Broker != nil && stateAllowsConnected(state) {
		for _, snap := range s.amqp1Broker.ConnectionSnapshots() {
			if !inPage(snap.ClientID) {
				continue
			}
			byClientID[snap.ClientID] = amqp1SessionResponse(snap, false)
		}
	}

	clientIDs := make([]string, 0, len(byClientID))
	for clientID := range byClientID {
		clientIDs = append(clientIDs, clientID)
	}
	if s.amqpBroker != nil && stateAllowsConnected(state) {
		for _, connID := range s.amqpBroker.ConnectionIDs() {
			clientID := corebroker.PrefixedAMQP091ClientID(connID)
			if _, exists := byClientID[clientID]; !exists && inPage(clientID) {
				clientIDs = append(clientIDs, clientID)
			}
		}
	}
	slices.Sort(clientIDs)

	nextPageToken := mqttNext
	if limit > 0 && limit < len(clientIDs) {
		clientIDs = clientIDs[:limit]
		nextPageToken = clientIDs[limit-1]
	}

	page := make([]sessionResponse, 0, len(clientIDs))
	for _, clientID := range clientIDs {
		resp, ok := byClientID[clientID]
		if !ok {
			resp = s.amqpSession(clientID, false)
		}
		page = append(page, resp)
	}

	return page, nextPageToken, nil
}

// amqpSession describes the AMQP 0.9.1 connection behind a prefixed client ID.
func (s *Server) amqpSession(clientID string, includeSubscriptions bool) sessionResponse {
	connID := strings.TrimPrefix(clientID, corebroker.AMQP091ClientPrefix)
	return amqpSessionResponse(
		clientID,
		s.amqpBroker.ConnectionName(connID),
		s.amqpBroker.ConnectionSubscriptions(connID),
		includeSubscriptions,
	)
}

func stateAllowsConnected(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "", "all", sessionStateConnected:
		return true
	default:
		return false
	}
}

func amqpSessionResponse(
	clientID,
	connectionName string,
	subscriptions []amqpbroker.SubscriptionSnapshot,
	includeSubscriptions bool,
) sessionResponse {
	consumerCount := 0
	for _, sub := range subscriptions {
		consumerCount += sub.ConsumerCount
	}
	resp := sessionResponse{
		ConsumerCount:     &consumerCount,
		ClientID:          clientID,
		ConnectionName:    connectionName,
		State:             sessionStateConnected,
		Connected:         true,
		Protocol:          protocolAMQP091,
		Transport:         "tcp",
		SubscriptionCount: len(subscriptions),
	}

	if includeSubscriptions && len(subscriptions) > 0 {
		resp.Subscriptions = make([]sessionSubscriptionResponse, 0, len(subscriptions))
		for _, sub := range subscriptions {
			count := sub.ConsumerCount
			resp.Subscriptions = append(resp.Subscriptions, sessionSubscriptionResponse{
				ConsumerCount: &count,
				Filter:        sub.Filter,
				QoS:           sub.QoS,
			})
		}
	}

	return resp
}

func amqp1SessionResponse(snap amqp1broker.ConnectionSnapshot, includeSubscriptions bool) sessionResponse {
	resp := sessionResponse{ClientID: snap.ClientID, ConnectionName: snap.ContainerID, State: sessionStateConnected, Connected: true, Protocol: "amqp1.0", Transport: "tcp", ConnectedAt: timePtr(snap.ConnectedAt), SubscriptionCount: len(snap.Subscriptions)}
	if includeSubscriptions {
		for _, sub := range snap.Subscriptions {
			resp.Subscriptions = append(resp.Subscriptions, sessionSubscriptionResponse{Filter: sub.Filter, ConsumerGroup: sub.ConsumerGroup, QoS: 1})
		}
	}
	return resp
}

func sessionIDFromPath(r *http.Request) (string, bool) {
	const prefix = "/api/v1/sessions/"

	escaped := r.URL.EscapedPath()
	if !strings.HasPrefix(escaped, prefix) {
		return "", false
	}

	rawID := strings.TrimPrefix(escaped, prefix)
	if rawID == "" || strings.Contains(rawID, "/") {
		return "", false
	}

	clientID, err := url.PathUnescape(rawID)
	if err != nil || clientID == "" {
		return "", false
	}

	return clientID, true
}

func sessionToResponse(snapshot mqttbroker.SessionSnapshot) sessionResponse {
	resp := sessionResponse{
		ClientID:          snapshot.ClientID,
		State:             snapshot.State,
		Connected:         snapshot.Connected,
		Protocol:          protocolLabel(snapshot.ClientID, snapshot.Version),
		Transport:         snapshot.Transport,
		Version:           int(snapshot.Version),
		CleanStart:        snapshot.CleanStart,
		ExpiryInterval:    snapshot.ExpiryInterval,
		ConnectedAt:       timePtr(snapshot.ConnectedAt),
		DisconnectedAt:    timePtr(snapshot.DisconnectedAt),
		ReceiveMaximum:    snapshot.ReceiveMaximum,
		MaxPacketSize:     snapshot.MaxPacketSize,
		TopicAliasMax:     snapshot.TopicAliasMax,
		RequestResponse:   snapshot.RequestResponse,
		RequestProblem:    snapshot.RequestProblem,
		HasWill:           snapshot.HasWill,
		SubscriptionCount: snapshot.SubscriptionCount,
		InflightCount:     snapshot.InflightCount,
		OfflineQueueDepth: snapshot.OfflineQueueDepth,
	}

	if len(snapshot.Subscriptions) > 0 {
		resp.Subscriptions = make([]sessionSubscriptionResponse, 0, len(snapshot.Subscriptions))
		for _, sub := range snapshot.Subscriptions {
			resp.Subscriptions = append(resp.Subscriptions, sessionSubscriptionResponse{
				Filter:            sub.Filter,
				QoS:               sub.QoS,
				NoLocal:           sub.NoLocal,
				RetainAsPublished: sub.RetainAsPublished,
				RetainHandling:    sub.RetainHandling,
				ConsumerGroup:     sub.ConsumerGroup,
				SubscriptionID:    sub.SubscriptionID,
			})
		}
	}

	return resp
}

func protocolLabel(clientID string, version byte) string {
	switch version {
	case 3:
		return "mqtt3.1"
	case 4:
		return "mqtt3.1.1"
	case 5:
		return "mqtt5"
	default:
		if corebroker.IsAMQP091Client(clientID) {
			return protocolAMQP091
		}
		if corebroker.IsAMQP1Client(clientID) {
			return "amqp1.0"
		}
		return "unknown"
	}
}

func validSessionState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "", "all", sessionStateConnected, sessionStateDisconnected:
		return true
	default:
		return false
	}
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func writeAPIError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, errorResponse{Error: message})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	//nolint:errchkjson // payload is always a serializable struct; write errors are unrecoverable in HTTP handlers
	_ = json.NewEncoder(w).Encode(payload)
}
