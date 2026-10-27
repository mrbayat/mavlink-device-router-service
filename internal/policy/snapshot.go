package policy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"time"
)

const (
	EventPublished = "router.policy.published"
	modeFullDuplex = "full-duplex"
	roleDevice     = "device"
	roleGCS        = "gcs"
	fingerprintLen = 64
)

var (
	ErrInvalidSnapshot  = errors.New("policy: invalid snapshot")
	ErrRevisionConflict = errors.New("policy: revision hash conflict")
)

// Identity is one snapshot identity.
type Identity struct {
	ID          string `json:"id"`
	Role        string `json:"role"`
	Fingerprint string `json:"fingerprint"`
}

// Grant is one snapshot grant.
type Grant struct {
	Device string `json:"device"`
	GCS    string `json:"gcs"`
	Mode   string `json:"mode"`
}

// Snapshot is identities and grants only. This is what is hashed and stored.
type Snapshot struct {
	Identities []Identity `json:"identities"`
	Grants     []Grant    `json:"grants"`
}

// Published is one router.policy.published body after validation.
type Published struct {
	Revision    int64
	PublishedAt time.Time
	Snapshot    Snapshot
	Hash        string
}

type wireMessage struct {
	EventType   string     `json:"event_type"`
	Revision    int64      `json:"revision"`
	PublishedAt string     `json:"published_at"`
	Identities  []Identity `json:"identities"`
	Grants      []Grant    `json:"grants"`
}

// ParseMessage reads one published policy. Extra fields are rejected.
func ParseMessage(raw []byte) (Published, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var msg wireMessage
	if err := dec.Decode(&msg); err != nil {
		return Published{}, ErrInvalidSnapshot
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Published{}, ErrInvalidSnapshot
	}
	if msg.EventType != EventPublished || msg.Revision < 1 {
		return Published{}, ErrInvalidSnapshot
	}
	publishedAt, err := time.Parse(time.RFC3339, msg.PublishedAt)
	if err != nil {
		return Published{}, ErrInvalidSnapshot
	}
	snap, err := normalizeSnapshot(msg.Identities, msg.Grants)
	if err != nil {
		return Published{}, err
	}
	return Published{
		Revision:    msg.Revision,
		PublishedAt: publishedAt.UTC(),
		Snapshot:    snap,
		Hash:        Hash(snap),
	}, nil
}

// ParseSnapshot validates a stored {identities, grants} object.
func ParseSnapshot(raw []byte) (Snapshot, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var snap Snapshot
	if err := dec.Decode(&snap); err != nil {
		return Snapshot{}, ErrInvalidSnapshot
	}
	return normalizeSnapshot(snap.Identities, snap.Grants)
}

// ValidateRecord checks a stored row against the hash rules.
func ValidateRecord(rec Record) error {
	snap, err := normalizeSnapshot(rec.Snapshot.Identities, rec.Snapshot.Grants)
	if err != nil {
		return err
	}
	if Hash(snap) != rec.Hash || rec.Revision < 1 {
		return ErrInvalidSnapshot
	}
	return nil
}

func normalizeSnapshot(idents []Identity, grants []Grant) (Snapshot, error) {
	if idents == nil {
		idents = []Identity{}
	}
	if grants == nil {
		grants = []Grant{}
	}
	outIDs := make([]Identity, 0, len(idents))
	byID := make(map[string]Identity, len(idents))
	seenFP := make(map[string]struct{}, len(idents))
	for _, id := range idents {
		id.ID = strings.TrimSpace(id.ID)
		id.Role = strings.TrimSpace(id.Role)
		fp, err := normalizeFingerprint(id.Fingerprint)
		if err != nil || id.ID == "" || (id.Role != roleDevice && id.Role != roleGCS) {
			return Snapshot{}, ErrInvalidSnapshot
		}
		if _, dup := byID[id.ID]; dup {
			return Snapshot{}, ErrInvalidSnapshot
		}
		if _, dup := seenFP[fp]; dup {
			return Snapshot{}, ErrInvalidSnapshot
		}
		id.Fingerprint = fp
		byID[id.ID] = id
		seenFP[fp] = struct{}{}
		outIDs = append(outIDs, id)
	}
	sort.Slice(outIDs, func(i, j int) bool { return outIDs[i].ID < outIDs[j].ID })

	outGrants := make([]Grant, 0, len(grants))
	seenPair := make(map[string]struct{}, len(grants))
	for _, g := range grants {
		g.Device = strings.TrimSpace(g.Device)
		g.GCS = strings.TrimSpace(g.GCS)
		g.Mode = strings.TrimSpace(g.Mode)
		dev, okDev := byID[g.Device]
		gcs, okGCS := byID[g.GCS]
		key := g.Device + "\x00" + g.GCS
		if g.Mode != modeFullDuplex || !okDev || !okGCS || dev.Role != roleDevice || gcs.Role != roleGCS {
			return Snapshot{}, ErrInvalidSnapshot
		}
		if _, dup := seenPair[key]; dup {
			return Snapshot{}, ErrInvalidSnapshot
		}
		seenPair[key] = struct{}{}
		outGrants = append(outGrants, g)
	}
	sort.Slice(outGrants, func(i, j int) bool {
		if outGrants[i].Device != outGrants[j].Device {
			return outGrants[i].Device < outGrants[j].Device
		}
		return outGrants[i].GCS < outGrants[j].GCS
	})
	return Snapshot{Identities: outIDs, Grants: outGrants}, nil
}

func normalizeFingerprint(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	raw, err := hex.DecodeString(s)
	if err != nil || len(s) != fingerprintLen || len(raw) != sha256.Size {
		return "", ErrInvalidSnapshot
	}
	return s, nil
}

// Hash is lowercase hex SHA-256 of compact JSON {identities, grants}.
func Hash(snap Snapshot) string {
	if snap.Identities == nil {
		snap.Identities = []Identity{}
	}
	if snap.Grants == nil {
		snap.Grants = []Grant{}
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
