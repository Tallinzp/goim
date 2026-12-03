package msgstore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/Tallinzp/goim/internal/session"
)

// Conversation types, as the head's type field stores them.
const (
	TypeSingle = "single"
	TypeGroup  = "group"
)

var groupIDRe = regexp.MustCompile(`^[0-9a-f]{24}$`)

// Conv is a parsed conversation ID: s:<appid>:<uidA>:<uidB> with uidA < uidB
// for one-to-one, g:<appid>:<24 lowercase hex> for a group (spec, Data model).
type Conv struct {
	ID    string
	AppID string
	Type  string    // TypeSingle or TypeGroup
	UIDs  [2]string // TypeSingle only, UIDs[0] < UIDs[1]
	Group string    // TypeGroup only: 24 lowercase hex
}

// SingleConv returns the one-to-one conversation ID of a and b, in either order.
func SingleConv(appid, a, b string) (string, error) {
	if err := session.ValidAppID(appid); err != nil {
		return "", fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	for _, u := range []string{a, b} {
		if err := session.ValidUID(u); err != nil {
			return "", fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
	}
	if a == b {
		return "", fmt.Errorf("%w: a one-to-one conversation with oneself (%q)", ErrBadRequest, a)
	}
	if b < a {
		a, b = b, a
	}
	return "s:" + appid + ":" + a + ":" + b, nil
}

// GroupConvFor returns the ID of the group creator makes with cmid:
// g:<appid>:<the first 24 hex digits of SHA-256(appid 0x00 creator 0x00 cmid)>.
// The same request always names the same group, so a resend is a dedup hit.
func GroupConvFor(appid, creator, cmid string) (string, error) {
	if err := session.ValidAppID(appid); err != nil {
		return "", fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	sum := sha256.Sum256([]byte(appid + "\x00" + creator + "\x00" + cmid))
	return "g:" + appid + ":" + hex.EncodeToString(sum[:12]), nil
}

// ParseConv parses a conversation ID; any other form is ErrBadRequest.
func ParseConv(id string) (Conv, error) {
	bad := func() (Conv, error) {
		return Conv{}, fmt.Errorf("%w: conversation ID %q", ErrBadRequest, id)
	}
	p := strings.Split(id, ":")
	if len(p) < 3 || session.ValidAppID(p[1]) != nil {
		return bad()
	}
	c := Conv{ID: id, AppID: p[1]}
	switch {
	case p[0] == "s" && len(p) == 4:
		if session.ValidUID(p[2]) != nil || session.ValidUID(p[3]) != nil || p[2] >= p[3] {
			return bad()
		}
		c.Type, c.UIDs = TypeSingle, [2]string{p[2], p[3]}
	case p[0] == "g" && len(p) == 3:
		if !groupIDRe.MatchString(p[2]) {
			return bad()
		}
		c.Type, c.Group = TypeGroup, p[2]
	default:
		return bad()
	}
	return c, nil
}

// Has reports whether uid is one of a one-to-one conversation's two users.
// It is always false for a group: group membership is in the head.
func (c Conv) Has(uid string) bool {
	return c.Type == TypeSingle && (uid == c.UIDs[0] || uid == c.UIDs[1])
}
