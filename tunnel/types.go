// Package tunnel encodes and decodes version-1 Tunnel messages.
package tunnel

const (
	startByte = 0xA1
	version   = 1
	headerLen = 11
	maxTotal  = 1024
	maxBody   = maxTotal - headerLen // 1013

	maxDataPayload = 280
	maxIDBytes     = 64
	maxTextBytes   = 128

	offType       = 2
	offSession    = 3
	offPayloadLen = 7
)

// Type is a Tunnel message type.
type Type uint8

const (
	TypeHello       Type = 1
	TypeHealth      Type = 2
	TypeData        Type = 3
	TypeOpenSession Type = 4
	TypeSessionOK   Type = 5
	TypeSessionDeny Type = 6
	TypeClose       Type = 7
	TypeError       Type = 8
)

// Role is the HELLO sender role.
type Role uint8

const (
	RoleDMLink Role = 1
	RoleGCS    Role = 2
)

// DenyReason is the SESSION_DENY reason byte.
type DenyReason uint8

const (
	DenyUnauthorized      DenyReason = 1
	DenyDMLinkOffline     DenyReason = 2
	DenyPolicyUnavailable DenyReason = 3
	DenyBadRequest        DenyReason = 4
)

// CloseReason is the CLOSE reason byte.
type CloseReason uint8

const (
	CloseNormal     CloseReason = 1
	CloseRevoked    CloseReason = 2
	CloseSuperseded CloseReason = 3
)

// ErrorReason is the ERROR reason byte.
type ErrorReason uint8

const (
	ErrorBadFrame           ErrorReason = 1
	ErrorUnsupportedVersion ErrorReason = 2
	ErrorLimitExceeded      ErrorReason = 3
)

// Message is a validated Tunnel message.
type Message interface {
	Type() Type
	SessionID() uint32
}

// Hello is sent with session_id 0.
type Hello struct {
	Role Role
	ID   string
}

func (Hello) Type() Type        { return TypeHello }
func (Hello) SessionID() uint32 { return 0 }

// Health is sent with session_id 0 and an empty payload.
type Health struct{}

func (Health) Type() Type        { return TypeHealth }
func (Health) SessionID() uint32 { return 0 }

// Data carries raw bytes. Session 0 is allowed.
type Data struct {
	Session uint32
	Payload []byte
}

func (m Data) Type() Type        { return TypeData }
func (m Data) SessionID() uint32 { return m.Session }

// OpenSession asks the router to bind a DM Link. session_id is 0.
type OpenSession struct {
	DMLinkID string
}

func (OpenSession) Type() Type        { return TypeOpenSession }
func (OpenSession) SessionID() uint32 { return 0 }

// SessionOK assigns a non-zero session_id. The id is not repeated in the payload.
type SessionOK struct {
	Session  uint32
	DMLinkID string
}

func (m SessionOK) Type() Type        { return TypeSessionOK }
func (m SessionOK) SessionID() uint32 { return m.Session }

// SessionDeny is sent with session_id 0.
type SessionDeny struct {
	Reason DenyReason
}

func (SessionDeny) Type() Type        { return TypeSessionDeny }
func (SessionDeny) SessionID() uint32 { return 0 }

// Close is sent with session_id 0.
type Close struct {
	Reason CloseReason
	Text   string
}

func (Close) Type() Type        { return TypeClose }
func (Close) SessionID() uint32 { return 0 }

// Error is sent with session_id 0.
type Error struct {
	Reason ErrorReason
	Text   string
}

func (Error) Type() Type        { return TypeError }
func (Error) SessionID() uint32 { return 0 }

func (t Type) String() string {
	switch t {
	case TypeHello:
		return "HELLO"
	case TypeHealth:
		return "HEALTH"
	case TypeData:
		return "DATA"
	case TypeOpenSession:
		return "OPEN_SESSION"
	case TypeSessionOK:
		return "SESSION_OK"
	case TypeSessionDeny:
		return "SESSION_DENY"
	case TypeClose:
		return "CLOSE"
	case TypeError:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}
