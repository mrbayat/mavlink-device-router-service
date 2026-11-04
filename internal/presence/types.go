package presence

import (
	"mavlink-device-router-service/mtls"
)

const (
	EventConnected    = "endpoint.connected"
	EventDisconnected = "endpoint.disconnected"

	TypeDMLink        = "dm_link"
	TypeGCSController = "gcs_controller"

	ReasonDetach         = "detach"
	ReasonSuperseded     = "superseded"
	ReasonRouterShutdown = "router_shutdown"
)

// Event is one presence edge event published to Kafka.
type Event struct {
	EventID          string `json:"event_id"`
	EventType        string `json:"event_type"`
	SessionID        string `json:"session_id"`
	RouterInstanceID string `json:"router_instance_id"`
	EndpointType     string `json:"endpoint_type"`
	EndpointID       string `json:"endpoint_id"`
	At               string `json:"at"`
	Reason           string `json:"reason,omitempty"`
}

// KafkaKey is the partition key for a presence event.
func KafkaKey(endpointType, endpointID string) string {
	return endpointType + ":" + endpointID
}

// EndpointTypeOf maps an mTLS role string to a presence endpoint type.
func EndpointTypeOf(role string) (string, bool) {
	switch role {
	case mtls.RoleDMLink:
		return TypeDMLink, true
	case mtls.RoleGCS:
		return TypeGCSController, true
	default:
		return "", false
	}
}
