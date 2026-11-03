package tunnel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

type oneByteReader struct {
	r io.Reader
}

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

type spyReader struct {
	r     io.Reader
	n     int
	calls int
}

func (s *spyReader) Read(p []byte) (int, error) {
	s.calls++
	n, err := s.r.Read(p)
	s.n += n
	return n, err
}

func raw(ver, typ byte, session, plen uint32, payload []byte) []byte {
	buf := make([]byte, headerLen+len(payload))
	buf[0] = startByte
	buf[1] = ver
	buf[2] = typ
	binary.BigEndian.PutUint32(buf[3:7], session)
	binary.BigEndian.PutUint32(buf[7:11], plen)
	copy(buf[11:], payload)
	return buf
}

func mustEncode(t *testing.T, msg Message) []byte {
	t.Helper()
	b, err := Encode(msg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func readOne(t *testing.T, data []byte) Message {
	t.Helper()
	msg, err := NewReader(bytes.NewReader(data)).ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestRoundTripAllTypes(t *testing.T) {
	cases := []Message{
		Hello{Role: RoleDMLink, ID: "pixhawk-1"},
		Hello{Role: RoleGCS, ID: "gcs-main"},
		Health{},
		Data{Session: 0, Payload: []byte{0xfe, 0x09, 0x00}},
		Data{Session: 42, Payload: []byte{0xfd, 0x01, 0x02, 0x03}},
		OpenSession{DMLinkID: "device-a"},
		SessionOK{Session: 7, DMLinkID: "device-a"},
		SessionDeny{Reason: DenyUnauthorized},
		Close{Reason: CloseNormal, Text: "bye"},
		Error{Reason: ErrorBadFrame, Text: "crc"},
	}
	for _, want := range cases {
		t.Run(want.Type().String(), func(t *testing.T) {
			got := readOne(t, mustEncode(t, want))
			if !messagesEqual(got, want) {
				t.Fatalf("got %#v, want %#v", got, want)
			}
		})
	}
}

func TestCloseAndErrorEmptyText(t *testing.T) {
	for _, want := range []Message{
		Close{Reason: CloseRevoked, Text: ""},
		Error{Reason: ErrorLimitExceeded, Text: ""},
	} {
		got := readOne(t, mustEncode(t, want))
		if !messagesEqual(got, want) {
			t.Fatalf("got %#v, want %#v", got, want)
		}
	}
}

func TestTwoMessagesInOneBuffer(t *testing.T) {
	first := mustEncode(t, Health{})
	second := mustEncode(t, Hello{Role: RoleDMLink, ID: "uav"})
	buf := append(append([]byte{}, first...), second...)
	r := NewReader(bytes.NewReader(buf))
	a, err := r.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadMessage(); !errors.Is(err, io.EOF) {
		t.Fatalf("third read: %v", err)
	}
	if _, ok := a.(Health); !ok {
		t.Fatalf("first = %#v", a)
	}
	hello, ok := b.(Hello)
	if !ok || hello.ID != "uav" {
		t.Fatalf("second = %#v", b)
	}
}

func TestOneByteReads(t *testing.T) {
	want := Hello{Role: RoleGCS, ID: "one-byte"}
	wire := mustEncode(t, want)
	got, err := NewReader(&oneByteReader{r: bytes.NewReader(wire)}).ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !messagesEqual(got, want) {
		t.Fatalf("got %#v", got)
	}
}

func TestEmptyInputEOF(t *testing.T) {
	_, err := NewReader(bytes.NewReader(nil)).ReadMessage()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want EOF", err)
	}
}

func TestUnexpectedEOFSticky(t *testing.T) {
	t.Run("mid-header", func(t *testing.T) {
		spy := &spyReader{r: bytes.NewReader([]byte{startByte, version, byte(TypeHealth)})}
		r := NewReader(spy)
		if _, err := r.ReadMessage(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v", err)
		}
		reads := spy.calls
		if _, err := r.ReadMessage(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("sticky err = %v", err)
		}
		if spy.calls != reads {
			t.Fatalf("second read consumed more bytes: calls %d -> %d", reads, spy.calls)
		}
	})
	t.Run("mid-payload", func(t *testing.T) {
		wire := raw(version, byte(TypeData), 1, 10, []byte{1, 2, 3})
		spy := &spyReader{r: bytes.NewReader(wire)}
		r := NewReader(spy)
		if _, err := r.ReadMessage(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v", err)
		}
		reads := spy.calls
		if _, err := r.ReadMessage(); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("sticky err = %v", err)
		}
		if spy.calls != reads {
			t.Fatal("second read consumed more bytes")
		}
	})
}

func TestUnsupportedVersionDoesNotReadBody(t *testing.T) {
	hdr := raw(2, byte(TypeData), 0, 1<<30, nil)
	if len(hdr) != headerLen {
		t.Fatal(len(hdr))
	}
	extra := bytes.Repeat([]byte{0xab}, 64)
	spy := &spyReader{r: bytes.NewReader(append(hdr, extra...))}
	r := NewReader(spy)
	if _, err := r.ReadMessage(); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("err = %v", err)
	}
	if spy.n != headerLen {
		t.Fatalf("read %d bytes, want header only (%d)", spy.n, headerLen)
	}
	if _, err := r.ReadMessage(); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("sticky err = %v", err)
	}
	if spy.n != headerLen {
		t.Fatal("sticky read consumed the body")
	}
}

func TestPayloadLengthOverTotalDoesNotReadBody(t *testing.T) {
	hdr := raw(version, byte(TypeData), 0, maxBody+1, nil)
	extra := bytes.Repeat([]byte{0xcd}, 32)
	spy := &spyReader{r: bytes.NewReader(append(hdr, extra...))}
	r := NewReader(spy)
	if _, err := r.ReadMessage(); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v", err)
	}
	if spy.n != headerLen {
		t.Fatalf("read %d bytes, want header only", spy.n)
	}
}

func TestDataPayload281(t *testing.T) {
	if _, err := Encode(Data{Payload: make([]byte, 281)}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("encode: %v", err)
	}
	wire := raw(version, byte(TypeData), 9, 281, make([]byte, 281))
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("decode: %v", err)
	}
}

func TestIDLength65(t *testing.T) {
	long := strings.Repeat("a", 65)
	if _, err := Encode(Hello{Role: RoleDMLink, ID: long}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("hello encode: %v", err)
	}
	if _, err := Encode(OpenSession{DMLinkID: long}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("open encode: %v", err)
	}
	wire := raw(version, byte(TypeOpenSession), 0, 65, []byte(long))
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("open decode: %v", err)
	}
}

func TestInvalidUTF8ID(t *testing.T) {
	bad := []byte{0xff, 0xfe}
	if _, err := Encode(OpenSession{DMLinkID: string(bad)}); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("encode: %v", err)
	}
	wire := raw(version, byte(TypeHello), 0, 3, append([]byte{byte(RoleDMLink)}, bad...))
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("decode: %v", err)
	}
}

func TestSessionOKZeroSession(t *testing.T) {
	if _, err := Encode(SessionOK{Session: 0, DMLinkID: "dev"}); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("encode: %v", err)
	}
	wire := raw(version, byte(TypeSessionOK), 0, 3, []byte("dev"))
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("decode: %v", err)
	}
}

func TestHelloNonZeroSession(t *testing.T) {
	wire := raw(version, byte(TypeHello), 99, 4, append([]byte{byte(RoleGCS)}, []byte("ab")...))
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("decode: %v", err)
	}
}

func TestUnknownSessionDenyReason(t *testing.T) {
	if _, err := Encode(SessionDeny{Reason: 0}); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("encode 0: %v", err)
	}
	if _, err := Encode(SessionDeny{Reason: 5}); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("encode 5: %v", err)
	}
	wire := raw(version, byte(TypeSessionDeny), 0, 1, []byte{5})
	if _, err := NewReader(bytes.NewReader(wire)).ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("decode: %v", err)
	}
}

func TestBadStartByteSticky(t *testing.T) {
	wire := mustEncode(t, Health{})
	wire[0] = 0x00
	spy := &spyReader{r: bytes.NewReader(wire)}
	r := NewReader(spy)
	if _, err := r.ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("err = %v", err)
	}
	reads := spy.calls
	n := spy.n
	if _, err := r.ReadMessage(); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("sticky err = %v", err)
	}
	if spy.calls != reads || spy.n != n {
		t.Fatal("sticky invalid start read more bytes")
	}
}

func messagesEqual(a, b Message) bool {
	switch x := a.(type) {
	case Hello:
		y, ok := b.(Hello)
		return ok && x == y
	case Health:
		_, ok := b.(Health)
		return ok
	case Data:
		y, ok := b.(Data)
		return ok && x.Session == y.Session && bytes.Equal(x.Payload, y.Payload)
	case OpenSession:
		y, ok := b.(OpenSession)
		return ok && x == y
	case SessionOK:
		y, ok := b.(SessionOK)
		return ok && x == y
	case SessionDeny:
		y, ok := b.(SessionDeny)
		return ok && x == y
	case Close:
		y, ok := b.(Close)
		return ok && x == y
	case Error:
		y, ok := b.(Error)
		return ok && x == y
	default:
		return false
	}
}
