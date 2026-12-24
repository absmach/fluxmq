// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package broker

import corebroker "github.com/absmach/fluxmq/broker"

// isReservedClientID reports whether the client ID has a prefix the broker
// gives to AMQP connections or CoAP observations. Messages for such an ID are
// routed to that protocol, so an MQTT client using it would get none.
func isReservedClientID(clientID string) bool {
	return corebroker.IsAMQP1Client(clientID) ||
		corebroker.IsAMQP091Client(clientID) ||
		corebroker.IsCoAPObserver(clientID)
}
