package tunnel

import (
	"encoding/binary"
	"unicode/utf8"
)

// Encode writes a validated Tunnel v1 message. Invalid messages are not encoded.
func Encode(msg Message) ([]byte, error) {
	typ, session, payload, err := marshal(msg)
	if err != nil {
		return nil, err
	}
	return writeFrame(typ, session, payload), nil
}

func writeFrame(typ Type, session uint32, payload []byte) []byte {
	out := make([]byte, headerLen+len(payload))
	out[0] = startByte
	out[1] = version
	out[offType] = byte(typ)
	binary.BigEndian.PutUint32(out[offSession:offPayloadLen], session)
	binary.BigEndian.PutUint32(out[offPayloadLen:headerLen], uint32(len(payload)))
	copy(out[headerLen:], payload)
	return out
}

func marshal(msg Message) (Type, uint32, []byte, error) {
	switch m := msg.(type) {
	case Hello:
		return marshalHello(m)
	case *Hello:
		return marshalHello(*m)
	case Health:
		return TypeHealth, 0, nil, nil
	case *Health:
		return TypeHealth, 0, nil, nil
	case Data:
		return marshalData(m)
	case *Data:
		return marshalData(*m)
	case OpenSession:
		return marshalOpenSession(m)
	case *OpenSession:
		return marshalOpenSession(*m)
	case SessionOK:
		return marshalSessionOK(m)
	case *SessionOK:
		return marshalSessionOK(*m)
	case SessionDeny:
		return marshalSessionDeny(m)
	case *SessionDeny:
		return marshalSessionDeny(*m)
	case Close:
		return marshalClose(m)
	case *Close:
		return marshalClose(*m)
	case Error:
		return marshalError(m)
	case *Error:
		return marshalError(*m)
	default:
		return 0, 0, nil, ErrInvalidFrame
	}
}

func marshalHello(m Hello) (Type, uint32, []byte, error) {
	if !validRole(m.Role) {
		return 0, 0, nil, ErrInvalidFrame
	}
	if err := checkID(m.ID); err != nil {
		return 0, 0, nil, err
	}
	return TypeHello, 0, append([]byte{byte(m.Role)}, m.ID...), nil
}

func marshalData(m Data) (Type, uint32, []byte, error) {
	n := len(m.Payload)
	if n == 0 {
		return 0, 0, nil, ErrInvalidFrame
	}
	if n > maxDataPayload {
		return 0, 0, nil, ErrLimitExceeded
	}
	return TypeData, m.Session, copyBytes(m.Payload), nil
}

func marshalOpenSession(m OpenSession) (Type, uint32, []byte, error) {
	payload, err := idBytes(m.DMLinkID)
	if err != nil {
		return 0, 0, nil, err
	}
	return TypeOpenSession, 0, payload, nil
}

func marshalSessionOK(m SessionOK) (Type, uint32, []byte, error) {
	if m.Session == 0 {
		return 0, 0, nil, ErrInvalidFrame
	}
	payload, err := idBytes(m.DMLinkID)
	if err != nil {
		return 0, 0, nil, err
	}
	return TypeSessionOK, m.Session, payload, nil
}

func marshalSessionDeny(m SessionDeny) (Type, uint32, []byte, error) {
	if !validDeny(m.Reason) {
		return 0, 0, nil, ErrInvalidFrame
	}
	return TypeSessionDeny, 0, []byte{byte(m.Reason)}, nil
}

func marshalClose(m Close) (Type, uint32, []byte, error) {
	if !validClose(m.Reason) {
		return 0, 0, nil, ErrInvalidFrame
	}
	if err := checkText(m.Text); err != nil {
		return 0, 0, nil, err
	}
	return TypeClose, 0, append([]byte{byte(m.Reason)}, m.Text...), nil
}

func marshalError(m Error) (Type, uint32, []byte, error) {
	if !validError(m.Reason) {
		return 0, 0, nil, ErrInvalidFrame
	}
	if err := checkText(m.Text); err != nil {
		return 0, 0, nil, err
	}
	return TypeError, 0, append([]byte{byte(m.Reason)}, m.Text...), nil
}

func idBytes(id string) ([]byte, error) {
	if err := checkID(id); err != nil {
		return nil, err
	}
	return []byte(id), nil
}

func checkID(id string) error {
	return checkString(id, 1, maxIDBytes)
}

func checkText(text string) error {
	return checkString(text, 0, maxTextBytes)
}

func checkString(s string, min, max int) error {
	n := len(s)
	if n < min {
		return ErrInvalidFrame
	}
	if n > max {
		return ErrLimitExceeded
	}
	if !utf8.ValidString(s) {
		return ErrInvalidFrame
	}
	return nil
}

func copyBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func validRole(r Role) bool { return r == RoleDMLink || r == RoleGCS }
func validDeny(r DenyReason) bool {
	return r >= DenyUnauthorized && r <= DenyBadRequest
}
func validClose(r CloseReason) bool {
	return r >= CloseNormal && r <= CloseSuperseded
}
func validError(r ErrorReason) bool {
	return r >= ErrorBadFrame && r <= ErrorLimitExceeded
}
