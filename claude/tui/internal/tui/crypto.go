// Package tui implements the Nectere Bubble Tea Claude Code CLI client,
// daemon discovery and REST/SSE client, HMAC conversation header signing,
// interactive modals, and live Swarm/Board/Mesh/Proof inspector panes.
package tui

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strings"
)

// SignConvHeader computes the domain-separated HMAC-SHA256 conversation header
// signature matching activeconv.SignCaller(key, convID, 0, "mcp_conv_header")
// byte-for-byte.
func SignConvHeader(key, convID string) string {
	mac := hmac.New(sha256.New, []byte(key))
	fmt.Fprintf(mac, "nectere-caller/v1|%s|0|mcp_conv_header", convID)
	return hex.EncodeToString(mac.Sum(nil))
}

// IsLoopbackURL reports whether rawURL targets the local loopback interface
// (localhost, 127.0.0.0/8, or ::1).
func IsLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// NormalizeWorkspaceKey canonicalizes a workspace path or file:// URI
// identically to activeconv.NormalizeWorkspaceKey.
func NormalizeWorkspaceKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			s = u.Path
		} else {
			s = s[len("file://"):]
		}
		if strings.TrimSpace(s) == "" {
			return ""
		}
	}
	s = filepath.ToSlash(filepath.Clean(s))
	if s != "/" {
		s = strings.TrimRight(s, "/")
	}
	return s
}

// NewUUIDv4 generates a random RFC 4122 UUID v4 string using crypto/rand.
func NewUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
