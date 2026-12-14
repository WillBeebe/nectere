package relay

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	sqliteDriverName = "sqlite"
	sqliteTimeout    = 10 * time.Second

	// MaxOAuthClients caps RFC 7591 dynamically registered clients with LRU eviction.
	MaxOAuthClients = 256

	// AuthTransactionTTL bounds the lifetime of browser OAuth authorization transactions.
	AuthTransactionTTL = 10 * time.Minute
	// AuthCodeTTL bounds the lifetime of single-use authorization codes.
	AuthCodeTTL = 60 * time.Second
	// DefaultAccessTokenTTL is the default lifetime of issued opaque access tokens.
	DefaultAccessTokenTTL = 1 * time.Hour
	// DefaultRefreshTokenTTL is the default lifetime of issued rotating refresh tokens.
	DefaultRefreshTokenTTL = 30 * 24 * time.Hour

	// AccessTokenPrefix prefixes all opaque relay access tokens.
	AccessTokenPrefix = "nexrly_at_"
	// RefreshTokenPrefix prefixes all opaque relay refresh tokens.
	RefreshTokenPrefix = "nexrly_rt_"
	// ClientIDPrefix prefixes dynamically registered client identifiers.
	ClientIDPrefix = "nexrly_cid_"
	// ClientSecretPrefix prefixes dynamically registered client secrets.
	ClientSecretPrefix = "nexrly_cs_"
)

const storeSchemaSQL = `
CREATE TABLE IF NOT EXISTS oauth_clients (
	client_id TEXT PRIMARY KEY,
	client_secret_hash TEXT NOT NULL DEFAULT '',
	client_name TEXT NOT NULL DEFAULT '',
	redirect_uris_json TEXT NOT NULL,
	grant_types_json TEXT NOT NULL,
	response_types_json TEXT NOT NULL,
	token_endpoint_auth_method TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	last_used_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_oauth_clients_lru ON oauth_clients(last_used_at ASC, created_at ASC, client_id ASC);

CREATE TABLE IF NOT EXISTS auth_transactions (
	tx_hash TEXT PRIMARY KEY,
	cookie_hash TEXT NOT NULL,
	csrf_hash TEXT NOT NULL,
	upstream_state_hash TEXT NOT NULL DEFAULT '',
	upstream_nonce TEXT NOT NULL DEFAULT '',
	upstream_code_verifier TEXT NOT NULL DEFAULT '',
	step TEXT NOT NULL,
	client_id TEXT NOT NULL,
	redirect_uri TEXT NOT NULL,
	client_state TEXT NOT NULL DEFAULT '',
	scope TEXT NOT NULL DEFAULT '',
	resource TEXT NOT NULL DEFAULT '',
	resource_explicit INTEGER NOT NULL DEFAULT 0,
	code_challenge TEXT NOT NULL,
	code_challenge_method TEXT NOT NULL,
	provider TEXT NOT NULL DEFAULT '',
	user_id TEXT NOT NULL DEFAULT '',
	identity_provider TEXT NOT NULL DEFAULT '',
	identity_sub TEXT NOT NULL DEFAULT '',
	identity_email TEXT NOT NULL DEFAULT '',
	identity_email_verified INTEGER NOT NULL DEFAULT 0,
	allowed_scopes TEXT NOT NULL DEFAULT '',
	allowed_peers_json TEXT NOT NULL DEFAULT '[]',
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_auth_transactions_upstream_state ON auth_transactions(upstream_state_hash) WHERE upstream_state_hash != '';
CREATE INDEX IF NOT EXISTS idx_auth_transactions_expires ON auth_transactions(expires_at);

CREATE TABLE IF NOT EXISTS auth_codes (
	code_hash TEXT PRIMARY KEY,
	family_id TEXT NOT NULL,
	client_id TEXT NOT NULL,
	redirect_uri TEXT NOT NULL,
	resource TEXT NOT NULL,
	resource_explicit INTEGER NOT NULL DEFAULT 0,
	scope TEXT NOT NULL,
	peers_json TEXT NOT NULL,
	code_challenge TEXT NOT NULL,
	code_challenge_method TEXT NOT NULL,
	user_id TEXT NOT NULL,
	identity_provider TEXT NOT NULL,
	identity_sub TEXT NOT NULL,
	identity_email TEXT NOT NULL,
	identity_email_verified INTEGER NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL,
	consumed_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_auth_codes_expires ON auth_codes(expires_at);
CREATE INDEX IF NOT EXISTS idx_auth_codes_family ON auth_codes(family_id);

CREATE TABLE IF NOT EXISTS access_tokens (
	token_hash TEXT PRIMARY KEY,
	family_id TEXT NOT NULL,
	client_id TEXT NOT NULL,
	user_id TEXT NOT NULL,
	resource TEXT NOT NULL,
	scope TEXT NOT NULL,
	peers_json TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL,
	revoked_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_access_tokens_family ON access_tokens(family_id);
CREATE INDEX IF NOT EXISTS idx_access_tokens_expires ON access_tokens(expires_at);

CREATE TABLE IF NOT EXISTS refresh_tokens (
	token_hash TEXT PRIMARY KEY,
	family_id TEXT NOT NULL,
	client_id TEXT NOT NULL,
	user_id TEXT NOT NULL,
	identity_provider TEXT NOT NULL,
	identity_sub TEXT NOT NULL,
	identity_email TEXT NOT NULL,
	identity_email_verified INTEGER NOT NULL,
	resource TEXT NOT NULL,
	scope TEXT NOT NULL,
	peers_json TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL,
	rotated_at INTEGER NOT NULL DEFAULT 0,
	replaced_by_hash TEXT NOT NULL DEFAULT '',
	revoked_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_refresh_tokens_family ON refresh_tokens(family_id);
CREATE INDEX IF NOT EXISTS idx_refresh_tokens_expires ON refresh_tokens(expires_at);

CREATE TABLE IF NOT EXISTS swarm_attachments (
	user_id TEXT NOT NULL,
	peer TEXT NOT NULL,
	swarm_id TEXT NOT NULL,
	member_name TEXT NOT NULL,
	role TEXT NOT NULL,
	conv_id TEXT NOT NULL,
	session_token TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (user_id, peer, swarm_id)
);
CREATE INDEX IF NOT EXISTS idx_swarm_attachments_expires ON swarm_attachments(expires_at) WHERE expires_at > 0;
`

var (
	// ErrNoSQLiteDriver indicates the "sqlite" database/sql driver is not registered.
	ErrNoSQLiteDriver = errors.New("relay: sqlite database/sql driver is not registered")

	// Token / OAuth grant store errors.
	ErrInvalidTx            = errors.New("invalid or unknown authorization transaction")
	ErrTxExpired            = errors.New("authorization transaction expired")
	ErrTxCSRFMismatch       = errors.New("authorization transaction CSRF/cookie mismatch")
	ErrInvalidGrant         = errors.New("invalid grant")
	ErrAuthCodeReplayed     = fmt.Errorf("%w: authorization code already consumed", ErrInvalidGrant)
	ErrAuthCodeExpired      = fmt.Errorf("%w: authorization code expired", ErrInvalidGrant)
	ErrRefreshTokenReplayed = fmt.Errorf("%w: refresh token already rotated", ErrInvalidGrant)
	ErrTokenRevoked         = fmt.Errorf("%w: token revoked", ErrInvalidGrant)
	ErrTokenExpired         = fmt.Errorf("%w: token expired", ErrInvalidGrant)
	ErrTokenNotFound        = errors.New("token not found")
	ErrInvalidScopeGrant    = errors.New("requested scope exceeds grant")
	ErrInvalidResourceGrant = errors.New("requested resource does not match grant")
	ErrClientMismatch       = errors.New("client mismatch")
	ErrRedirectMismatch     = errors.New("redirect_uri mismatch")
	ErrPKCEFailed           = errors.New("PKCE verification failed")
	ErrPolicyDenied         = errors.New("user no longer authorized by policy")
)

// StoreOption configures a Store instance.
type StoreOption func(*Store)

// WithStoreClock overrides the store's time source (primarily for deterministic tests).
func WithStoreClock(now func() time.Time) StoreOption {
	return func(s *Store) {
		if now != nil {
			s.now = now
		}
	}
}

// Store persists OAuth clients, browser auth transactions, codes, opaque tokens,
// and user swarm attachments in a 0600 WAL-mode SQLite database.
type Store struct {
	dbPath  string
	writeDB *sql.DB
	readDB  *sql.DB
	now     func() time.Time
}

// OpenStore opens or initializes the SQLite WAL 0600 store at dbPath.
func OpenStore(dbPath string, opts ...StoreOption) (*Store, error) {
	if !slices.Contains(sql.Drivers(), sqliteDriverName) {
		return nil, ErrNoSQLiteDriver
	}
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" {
		return nil, errors.New("relay: sqlite dbPath is required")
	}
	absPath, err := filepath.Abs(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("relay: abs sqlite path %q: %w", dbPath, err)
	}
	if st, lerr := os.Lstat(absPath); lerr == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("relay: refusing symlink sqlite path %q", absPath)
		}
		if st.IsDir() {
			return nil, fmt.Errorf("relay: sqlite path %q is a directory", absPath)
		}
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return nil, fmt.Errorf("relay: stat sqlite path %q: %w", absPath, lerr)
	}

	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return nil, fmt.Errorf("relay: mkdir sqlite dir: %w", err)
	}
	// Ensure database file is created with mode 0600 before SQLite opens it.
	f, err := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("relay: create sqlite db %q: %w", absPath, err)
	}
	_ = f.Close()
	if err := os.Chmod(absPath, 0o600); err != nil {
		return nil, fmt.Errorf("relay: chmod sqlite db %q: %w", absPath, err)
	}

	writeDSN, err := sqliteFileURI(absPath, "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)")
	if err != nil {
		return nil, err
	}
	readDSN, err := sqliteFileURI(absPath, "mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)&_pragma=query_only(ON)")
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), sqliteTimeout)
	defer cancel()

	writeDB, err := openPingSQLite(ctx, "writeDB", writeDSN, 1)
	if err != nil {
		return nil, err
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, storeSchemaSQL)
		return execErr
	}); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("relay: init sqlite schema: %w", err)
	}
	chmodSQLiteFiles0600(absPath)

	readDB, err := openPingSQLite(ctx, "readDB", readDSN, 4)
	if err != nil {
		_ = writeDB.Close()
		return nil, err
	}

	s := &Store{
		dbPath:  absPath,
		writeDB: writeDB,
		readDB:  readDB,
		now:     func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Close closes both read and write SQLite handles.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	var firstErr error
	if s.readDB != nil {
		firstErr = s.readDB.Close()
	}
	if s.writeDB != nil {
		if err := s.writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// JournalMode returns the active SQLite journal_mode pragma.
func (s *Store) JournalMode(ctx context.Context) (string, error) {
	if s == nil || s.readDB == nil {
		return "", errors.New("relay: store closed")
	}
	var mode string
	if err := s.readDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(mode)), nil
}

// BusyTimeout returns the configured SQLite busy_timeout pragma in milliseconds.
func (s *Store) BusyTimeout(ctx context.Context) (int, error) {
	if s == nil || s.writeDB == nil {
		return 0, errors.New("relay: store closed")
	}
	var ms int
	if err := s.writeDB.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&ms); err != nil {
		return 0, err
	}
	return ms, nil
}

// OAuthClient represents a registered OAuth 2.1 client in oauth_clients.
type OAuthClient struct {
	ClientID                string
	ClientSecretHash        string
	ClientName              string
	RedirectURIs            []string
	GrantTypes              []string
	ResponseTypes           []string
	TokenEndpointAuthMethod string
	Scope                   string
	CreatedAt               time.Time
	LastUsedAt              time.Time
}

// CreateClient inserts an OAuthClient, enforcing the 256-client cap with LRU eviction.
func (s *Store) CreateClient(ctx context.Context, client OAuthClient) (OAuthClient, error) {
	if s == nil || s.writeDB == nil {
		return OAuthClient{}, errors.New("relay: store closed")
	}
	now := s.nowUTC()
	nowNS := now.UnixNano()
	client.CreatedAt = now
	client.LastUsedAt = now

	redirJSON, err := json.Marshal(client.RedirectURIs)
	if err != nil {
		return OAuthClient{}, err
	}
	grantsJSON, err := json.Marshal(client.GrantTypes)
	if err != nil {
		return OAuthClient{}, err
	}
	respJSON, err := json.Marshal(client.ResponseTypes)
	if err != nil {
		return OAuthClient{}, err
	}

	err = retrySQLiteBusy(ctx, func() error {
		tx, txErr := s.writeDB.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()

		var count int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM oauth_clients`).Scan(&count); err != nil {
			return err
		}
		if count >= MaxOAuthClients {
			evict := count - MaxOAuthClients + 1
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM oauth_clients
				WHERE client_id IN (
					SELECT client_id FROM oauth_clients
					ORDER BY last_used_at ASC, created_at ASC, client_id ASC
					LIMIT ?
				)`, evict); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO oauth_clients (
				client_id, client_secret_hash, client_name, redirect_uris_json,
				grant_types_json, response_types_json, token_endpoint_auth_method,
				scope, created_at, last_used_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			client.ClientID, client.ClientSecretHash, client.ClientName, string(redirJSON),
			string(grantsJSON), string(respJSON), client.TokenEndpointAuthMethod,
			client.Scope, nowNS, nowNS,
		); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		return nil
	})
	if err != nil {
		return OAuthClient{}, err
	}
	return client, nil
}

// GetClient loads an OAuthClient by clientID and optionally updates its LRU last_used_at.
func (s *Store) GetClient(ctx context.Context, clientID string, touch bool) (OAuthClient, bool, error) {
	if s == nil || s.readDB == nil || s.writeDB == nil {
		return OAuthClient{}, false, errors.New("relay: store closed")
	}
	cleanID := strings.TrimSpace(clientID)
	if cleanID == "" {
		return OAuthClient{}, false, nil
	}

	var out OAuthClient
	var redirJSON, grantsJSON, respJSON string
	var createdNS, lastUsedNS int64

	if touch {
		nowNS := s.nowUTC().UnixNano()
		err := retrySQLiteBusy(ctx, func() error {
			tx, txErr := s.writeDB.BeginTx(ctx, nil)
			if txErr != nil {
				return txErr
			}
			defer func() {
				if tx != nil {
					_ = tx.Rollback()
				}
			}()
			err := tx.QueryRowContext(ctx, `
				SELECT client_id, client_secret_hash, client_name, redirect_uris_json,
				       grant_types_json, response_types_json, token_endpoint_auth_method,
				       scope, created_at, last_used_at
				FROM oauth_clients WHERE client_id = ?`, cleanID).Scan(
				&out.ClientID, &out.ClientSecretHash, &out.ClientName, &redirJSON,
				&grantsJSON, &respJSON, &out.TokenEndpointAuthMethod,
				&out.Scope, &createdNS, &lastUsedNS,
			)
			if err != nil {
				return err
			}
			nextUsed := max(nowNS, lastUsedNS+1)
			if _, err := tx.ExecContext(ctx, `UPDATE oauth_clients SET last_used_at = ? WHERE client_id = ?`, nextUsed, cleanID); err != nil {
				return err
			}
			lastUsedNS = nextUsed
			if err := tx.Commit(); err != nil {
				return err
			}
			tx = nil
			return nil
		})
		if errors.Is(err, sql.ErrNoRows) {
			return OAuthClient{}, false, nil
		}
		if err != nil {
			return OAuthClient{}, false, err
		}
	} else {
		err := retrySQLiteBusy(ctx, func() error {
			return s.readDB.QueryRowContext(ctx, `
				SELECT client_id, client_secret_hash, client_name, redirect_uris_json,
				       grant_types_json, response_types_json, token_endpoint_auth_method,
				       scope, created_at, last_used_at
				FROM oauth_clients WHERE client_id = ?`, cleanID).Scan(
				&out.ClientID, &out.ClientSecretHash, &out.ClientName, &redirJSON,
				&grantsJSON, &respJSON, &out.TokenEndpointAuthMethod,
				&out.Scope, &createdNS, &lastUsedNS,
			)
		})
		if errors.Is(err, sql.ErrNoRows) {
			return OAuthClient{}, false, nil
		}
		if err != nil {
			return OAuthClient{}, false, err
		}
	}

	if err := json.Unmarshal([]byte(redirJSON), &out.RedirectURIs); err != nil {
		return OAuthClient{}, false, err
	}
	if err := json.Unmarshal([]byte(grantsJSON), &out.GrantTypes); err != nil {
		return OAuthClient{}, false, err
	}
	if err := json.Unmarshal([]byte(respJSON), &out.ResponseTypes); err != nil {
		return OAuthClient{}, false, err
	}
	out.CreatedAt = time.Unix(0, createdNS).UTC()
	out.LastUsedAt = time.Unix(0, lastUsedNS).UTC()
	return out, true, nil
}

// CountClients returns the total number of registered OAuth clients.
func (s *Store) CountClients(ctx context.Context) (int, error) {
	if s == nil || s.readDB == nil {
		return 0, errors.New("relay: store closed")
	}
	var n int
	err := retrySQLiteBusy(ctx, func() error {
		return s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM oauth_clients`).Scan(&n)
	})
	return n, err
}

// SwarmAttachment binds a remote authenticated user and peer/swarm to a member identity.
type SwarmAttachment struct {
	UserID       string
	Peer         string
	SwarmID      string
	MemberName   string
	Role         string
	ConvID       string
	SessionToken string
	CreatedAt    time.Time
	UpdatedAt    time.Time
	ExpiresAt    time.Time
}

// UpsertSwarmAttachment inserts or updates (user_id, peer, swarm_id) attachment state.
func (s *Store) UpsertSwarmAttachment(ctx context.Context, att SwarmAttachment) error {
	if s == nil || s.writeDB == nil {
		return errors.New("relay: store closed")
	}
	if strings.TrimSpace(att.UserID) == "" || strings.TrimSpace(att.Peer) == "" || strings.TrimSpace(att.SwarmID) == "" {
		return errors.New("relay: swarm attachment user_id, peer, and swarm_id are required")
	}
	if strings.TrimSpace(att.MemberName) == "" || strings.TrimSpace(att.Role) == "" || strings.TrimSpace(att.ConvID) == "" {
		return errors.New("relay: swarm attachment member_name, role, and conv_id are required")
	}
	nowNS := s.nowUTC().UnixNano()
	var expNS int64
	if !att.ExpiresAt.IsZero() {
		expNS = att.ExpiresAt.UTC().UnixNano()
	}

	return retrySQLiteBusy(ctx, func() error {
		_, err := s.writeDB.ExecContext(ctx, `
			INSERT INTO swarm_attachments (
				user_id, peer, swarm_id, member_name, role, conv_id, session_token,
				created_at, updated_at, expires_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(user_id, peer, swarm_id) DO UPDATE SET
				member_name = excluded.member_name,
				role = excluded.role,
				conv_id = excluded.conv_id,
				session_token = excluded.session_token,
				updated_at = excluded.updated_at,
				expires_at = excluded.expires_at`,
			att.UserID, att.Peer, att.SwarmID, att.MemberName, att.Role, att.ConvID,
			att.SessionToken, nowNS, nowNS, expNS,
		)
		return err
	})
}

// GetSwarmAttachment returns the active (non-expired) attachment for (userID, peer, swarmID).
func (s *Store) GetSwarmAttachment(ctx context.Context, userID, peer, swarmID string) (SwarmAttachment, bool, error) {
	if s == nil || s.readDB == nil {
		return SwarmAttachment{}, false, errors.New("relay: store closed")
	}
	nowNS := s.nowUTC().UnixNano()
	var out SwarmAttachment
	var createdNS, updatedNS, expNS int64

	err := retrySQLiteBusy(ctx, func() error {
		return s.readDB.QueryRowContext(ctx, `
			SELECT user_id, peer, swarm_id, member_name, role, conv_id, session_token,
			       created_at, updated_at, expires_at
			FROM swarm_attachments
			WHERE user_id = ? AND peer = ? AND swarm_id = ?
			  AND (expires_at = 0 OR expires_at > ?)`,
			userID, peer, swarmID, nowNS).Scan(
			&out.UserID, &out.Peer, &out.SwarmID, &out.MemberName, &out.Role, &out.ConvID,
			&out.SessionToken, &createdNS, &updatedNS, &expNS,
		)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return SwarmAttachment{}, false, nil
	}
	if err != nil {
		return SwarmAttachment{}, false, err
	}
	out.CreatedAt = time.Unix(0, createdNS).UTC()
	out.UpdatedAt = time.Unix(0, updatedNS).UTC()
	if expNS > 0 {
		out.ExpiresAt = time.Unix(0, expNS).UTC()
	}
	return out, true, nil
}

// ListSwarmAttachments lists active attachments for a user (optionally filtered by peer).
func (s *Store) ListSwarmAttachments(ctx context.Context, userID, peer string) ([]SwarmAttachment, error) {
	if s == nil || s.readDB == nil {
		return nil, errors.New("relay: store closed")
	}
	nowNS := s.nowUTC().UnixNano()
	var out []SwarmAttachment

	err := retrySQLiteBusy(ctx, func() error {
		out = out[:0]
		query := `
			SELECT user_id, peer, swarm_id, member_name, role, conv_id, session_token,
			       created_at, updated_at, expires_at
			FROM swarm_attachments
			WHERE user_id = ? AND (expires_at = 0 OR expires_at > ?)`
		args := []any{userID, nowNS}
		if peer != "" {
			query += ` AND peer = ?`
			args = append(args, peer)
		}
		query += ` ORDER BY updated_at DESC, swarm_id ASC`
		rows, qErr := s.readDB.QueryContext(ctx, query, args...)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		for rows.Next() {
			var att SwarmAttachment
			var createdNS, updatedNS, expNS int64
			if sErr := rows.Scan(
				&att.UserID, &att.Peer, &att.SwarmID, &att.MemberName, &att.Role,
				&att.ConvID, &att.SessionToken, &createdNS, &updatedNS, &expNS,
			); sErr != nil {
				return sErr
			}
			att.CreatedAt = time.Unix(0, createdNS).UTC()
			att.UpdatedAt = time.Unix(0, updatedNS).UTC()
			if expNS > 0 {
				att.ExpiresAt = time.Unix(0, expNS).UTC()
			}
			out = append(out, att)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DeleteSwarmAttachment removes an attachment row for (userID, peer, swarmID).
func (s *Store) DeleteSwarmAttachment(ctx context.Context, userID, peer, swarmID string) error {
	if s == nil || s.writeDB == nil {
		return errors.New("relay: store closed")
	}
	return retrySQLiteBusy(ctx, func() error {
		_, err := s.writeDB.ExecContext(ctx, `
			DELETE FROM swarm_attachments WHERE user_id = ? AND peer = ? AND swarm_id = ?`,
			userID, peer, swarmID)
		return err
	})
}

// PruneStats reports the number of expired rows deleted per table.
type PruneStats struct {
	AuthTransactions int64
	AuthCodes        int64
	AccessTokens     int64
	RefreshTokens    int64
	SwarmAttachments int64
}

// PruneExpired deletes expired rows from all ephemeral tables.
func (s *Store) PruneExpired(ctx context.Context) (PruneStats, error) {
	if s == nil || s.writeDB == nil {
		return PruneStats{}, errors.New("relay: store closed")
	}
	nowNS := s.nowUTC().UnixNano()
	var stats PruneStats

	err := retrySQLiteBusy(ctx, func() error {
		tx, txErr := s.writeDB.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()

		execCount := func(query string, args ...any) (int64, error) {
			res, err := tx.ExecContext(ctx, query, args...)
			if err != nil {
				return 0, err
			}
			n, _ := res.RowsAffected()
			return n, nil
		}
		var err error
		if stats.AuthTransactions, err = execCount(`DELETE FROM auth_transactions WHERE expires_at <= ?`, nowNS); err != nil {
			return err
		}
		if stats.AuthCodes, err = execCount(`DELETE FROM auth_codes WHERE expires_at <= ?`, nowNS); err != nil {
			return err
		}
		if stats.AccessTokens, err = execCount(`DELETE FROM access_tokens WHERE expires_at <= ?`, nowNS); err != nil {
			return err
		}
		if stats.RefreshTokens, err = execCount(`DELETE FROM refresh_tokens WHERE expires_at <= ?`, nowNS); err != nil {
			return err
		}
		if stats.SwarmAttachments, err = execCount(`DELETE FROM swarm_attachments WHERE expires_at > 0 AND expires_at <= ?`, nowNS); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		return nil
	})
	return stats, err
}

// StartPruner periodically runs PruneExpired until ctx is cancelled.
func (s *Store) StartPruner(ctx context.Context, interval time.Duration) {
	if s == nil || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.PruneExpired(ctx)
		}
	}
}

func (s *Store) nowUTC() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func generateOpaqueSecret(prefix string, numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

func hashSecret(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func sqliteFileURI(absPath, rawQuery string) (string, error) {
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

func openPingSQLite(ctx context.Context, role, dsn string, maxConns int) (*sql.DB, error) {
	db, err := sql.Open(sqliteDriverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("relay: open %s: %w", role, err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("relay: ping %s: %w", role, err)
	}
	return db, nil
}

func chmodSQLiteFiles0600(absPath string) {
	for _, p := range []string{absPath, absPath + "-wal", absPath + "-shm"} {
		if _, err := os.Lstat(p); err == nil {
			_ = os.Chmod(p, 0o600)
		}
	}
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked")
}

func retrySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 2 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err = fn(); err == nil || !isSQLiteBusyErr(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		if backoff < 50*time.Millisecond {
			backoff *= 2
		}
	}
	return err
}
