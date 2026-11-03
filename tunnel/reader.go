package tunnel

import (
	"encoding/binary"
	"io"
	"unicode/utf8"
)

// Reader decodes Tunnel messages from a reliable byte stream.
// A protocol or unexpected-EOF error is sticky: later ReadMessage
// calls return the same error and do not read more bytes.
type Reader struct {
	src io.Reader
	err error
}

// NewReader returns a Tunnel message reader over r.
func NewReader(r io.Reader) *Reader {
	return &Reader{src: r}
}

// ReadMessage returns the next validated message.
// io.EOF means the stream ended on a message boundary.
func (r *Reader) ReadMessage() (Message, error) {
	if r.err != nil {
		return nil, r.err
	}
	msg, err := r.readOne()
	if sticky(err) {
		r.err = err
	}
	return msg, err
}

func (r *Reader) readOne() (Message, error) {
	hdr := make([]byte, headerLen)
	if _, err := io.ReadFull(r.src, hdr); err != nil {
		return nil, err
	}

	typ, session, plen, err := inspectHeader(hdr)
	if err != nil {
		return nil, err
	}
	if err := checkDeclared(typ, session, plen); err != nil {
		return nil, err
	}

	payload, err := readPayload(r.src, plen)
	if err != nil {
		return nil, err
	}
	return decodePayload(typ, session, payload)
}

// inspectHeader rejects a bad start byte, a non-v1 version, or a
// payload_length above the total-size cap. The caller must not read
// the body after any of these errors.
func inspectHeader(hdr []byte) (typ Type, session, plen uint32, err error) {
	if hdr[0] != startByte {
		return 0, 0, 0, ErrInvalidFrame
	}
	if hdr[1] != version {
		return 0, 0, 0, ErrUnsupportedVersion
	}
	typ = Type(hdr[offType])
	session = binary.BigEndian.Uint32(hdr[offSession:offPayloadLen])
	plen = binary.BigEndian.Uint32(hdr[offPayloadLen:headerLen])
	if plen > maxBody {
		return 0, 0, 0, ErrLimitExceeded
	}
	return typ, session, plen, nil
}

func checkDeclared(typ Type, session, plen uint32) error {
	min, max, ok := payloadBounds(typ)
	if !ok {
		return ErrInvalidFrame
	}
	if plen > uint32(max) {
		return ErrLimitExceeded
	}
	if plen < uint32(min) {
		return ErrInvalidFrame
	}
	return checkSession(typ, session)
}

func readPayload(r io.Reader, plen uint32) ([]byte, error) {
	if plen == 0 {
		return nil, nil
	}
	payload := make([]byte, plen)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return payload, nil
}

func payloadBounds(t Type) (min, max int, ok bool) {
	switch t {
	case TypeHello:
		return 2, 1 + maxIDBytes, true
	case TypeHealth:
		return 0, 0, true
	case TypeData:
		return 1, maxDataPayload, true
	case TypeOpenSession, TypeSessionOK:
		return 1, maxIDBytes, true
	case TypeSessionDeny:
		return 1, 1, true
	case TypeClose, TypeError:
		return 1, 1 + maxTextBytes, true
	default:
		return 0, 0, false
	}
}

func checkSession(t Type, session uint32) error {
	switch t {
	case TypeData:
		return nil
	case TypeSessionOK:
		if session == 0 {
			return ErrInvalidFrame
		}
	default:
		if session != 0 {
			return ErrInvalidFrame
		}
	}
	return nil
}

func decodePayload(typ Type, session uint32, payload []byte) (Message, error) {
	switch typ {
	case TypeHello:
		if !validRole(Role(payload[0])) {
			return nil, ErrInvalidFrame
		}
		id, err := utf8String(payload[1:])
		if err != nil {
			return nil, err
		}
		return Hello{Role: Role(payload[0]), ID: id}, nil
	case TypeHealth:
		return Health{}, nil
	case TypeData:
		return Data{Session: session, Payload: copyBytes(payload)}, nil
	case TypeOpenSession:
		id, err := utf8String(payload)
		if err != nil {
			return nil, err
		}
		return OpenSession{DMLinkID: id}, nil
	case TypeSessionOK:
		id, err := utf8String(payload)
		if err != nil {
			return nil, err
		}
		return SessionOK{Session: session, DMLinkID: id}, nil
	case TypeSessionDeny:
		reason := DenyReason(payload[0])
		if !validDeny(reason) {
			return nil, ErrInvalidFrame
		}
		return SessionDeny{Reason: reason}, nil
	case TypeClose:
		reason := CloseReason(payload[0])
		if !validClose(reason) {
			return nil, ErrInvalidFrame
		}
		text, err := utf8String(payload[1:])
		if err != nil {
			return nil, err
		}
		return Close{Reason: reason, Text: text}, nil
	case TypeError:
		reason := ErrorReason(payload[0])
		if !validError(reason) {
			return nil, ErrInvalidFrame
		}
		text, err := utf8String(payload[1:])
		if err != nil {
			return nil, err
		}
		return Error{Reason: reason, Text: text}, nil
	default:
		return nil, ErrInvalidFrame
	}
}

func utf8String(b []byte) (string, error) {
	if !utf8.Valid(b) {
		return "", ErrInvalidFrame
	}
	return string(b), nil
}
