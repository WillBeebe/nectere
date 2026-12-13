package relay

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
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

// CreateAuthTxParams contains the client parameters for a new browser auth transaction.
type CreateAuthTxParams struct {
	ClientID            string
	RedirectURI         string
	ClientState         string
	Scope               string
	Resource            string
	ResourceExplicit    bool
	CodeChallenge       string
	CodeChallengeMethod string
}

// AuthTxSecrets holds the plaintext ephemeral secrets returned to the browser / cookie.
type AuthTxSecrets struct {
	TxID        string
	CookieToken string
	CSRFToken   string
	ExpiresAt   time.Time
}

// AuthTransaction represents a persisted browser authorization transaction.
type AuthTransaction struct {
	TxHash               string
	CookieHash           string
	CSRFHash             string
	UpstreamStateHash    string
	UpstreamNonce        string
	UpstreamCodeVerifier string
	Step                 string
	ClientID             string
	RedirectURI          string
	ClientState          string
	Scope                string
	Resource             string
	ResourceExplicit     bool
	CodeChallenge        string
	CodeChallengeMethod  string
	Provider             string
	UserID               string
	Identity             VerifiedIdentity
	AllowedScopes        []string
	AllowedPeers         []string
	CreatedAt            time.Time
	ExpiresAt            time.Time
}

// CreateAuthTransaction creates a new 10m TTL authorization transaction storing only hashed secrets.
func (s *Store) CreateAuthTransaction(ctx context.Context, p CreateAuthTxParams) (AuthTxSecrets, error) {
	if s == nil || s.writeDB == nil {
		return AuthTxSecrets{}, errors.New("relay: store closed")
	}
	txID, err := generateOpaqueSecret("", 32)
	if err != nil {
		return AuthTxSecrets{}, err
	}
	cookieTok, err := generateOpaqueSecret("", 32)
	if err != nil {
		return AuthTxSecrets{}, err
	}
	csrfTok, err := generateOpaqueSecret("", 32)
	if err != nil {
		return AuthTxSecrets{}, err
	}
	now := s.nowUTC()
	exp := now.Add(AuthTransactionTTL)

	err = retrySQLiteBusy(ctx, func() error {
		_, eErr := s.writeDB.ExecContext(ctx, `
			INSERT INTO auth_transactions (
				tx_hash, cookie_hash, csrf_hash, step,
				client_id, redirect_uri, client_state, scope, resource, resource_explicit,
				code_challenge, code_challenge_method, created_at, expires_at
			) VALUES (?, ?, ?, 'select_provider', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			hashSecret(txID), hashSecret(cookieTok), hashSecret(csrfTok),
			p.ClientID, p.RedirectURI, p.ClientState, p.Scope, p.Resource, boolToInt(p.ResourceExplicit),
			p.CodeChallenge, p.CodeChallengeMethod, now.UnixNano(), exp.UnixNano(),
		)
		return eErr
	})
	if err != nil {
		return AuthTxSecrets{}, err
	}
	return AuthTxSecrets{
		TxID:        txID,
		CookieToken: cookieTok,
		CSRFToken:   csrfTok,
		ExpiresAt:   exp,
	}, nil
}

// StartAuthTxUpstreamLogin validates the browser cookie + tx and binds a hashed upstream state + nonce.
func (s *Store) StartAuthTxUpstreamLogin(ctx context.Context, rawTx, rawCookie, provider string) (upstreamState, upstreamNonce, upstreamCodeVerifier string, err error) {
	if s == nil || s.writeDB == nil {
		return "", "", "", errors.New("relay: store closed")
	}
	txHash := hashSecret(rawTx)
	cookieHash := hashSecret(rawCookie)
	upstreamState, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", "", err
	}
	upstreamNonce, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", "", err
	}
	upstreamCodeVerifier, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", "", err
	}
	nowNS := s.nowUTC().UnixNano()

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

		var dbCookieHash, step string
		var expNS int64
		if err := tx.QueryRowContext(ctx, `
			SELECT cookie_hash, step, expires_at
			FROM auth_transactions WHERE tx_hash = ?`, txHash).Scan(&dbCookieHash, &step, &expNS); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrInvalidTx
			}
			return err
		}
		if expNS <= nowNS {
			return ErrTxExpired
		}
		if subtle.ConstantTimeCompare([]byte(cookieHash), []byte(dbCookieHash)) != 1 {
			return ErrTxCSRFMismatch
		}
		if step != "select_provider" {
			return ErrInvalidTx
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE auth_transactions
			SET provider = ?, upstream_state_hash = ?, upstream_nonce = ?,
			    upstream_code_verifier = ?, step = 'awaiting_callback'
			WHERE tx_hash = ? AND step = 'select_provider'`,
			provider, hashSecret(upstreamState), upstreamNonce, upstreamCodeVerifier, txHash,
		)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrInvalidTx
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		return nil
	})
	if err != nil {
		return "", "", "", err
	}
	return upstreamState, upstreamNonce, upstreamCodeVerifier, nil
}

// ClaimAuthTxCallback atomically claims an awaiting_callback transaction for upstream code exchange.
func (s *Store) ClaimAuthTxCallback(ctx context.Context, provider, rawUpstreamState, rawCookie string) (AuthTransaction, error) {
	if s == nil || s.writeDB == nil {
		return AuthTransaction{}, errors.New("relay: store closed")
	}
	stateHash := hashSecret(rawUpstreamState)
	cookieHash := hashSecret(rawCookie)
	nowNS := s.nowUTC().UnixNano()

	var rec AuthTransaction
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

		scanned, err := scanAuthTxRow(tx.QueryRowContext(ctx, `
			SELECT `+authTxSelectCols+`
			FROM auth_transactions WHERE upstream_state_hash = ?`, stateHash))
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrInvalidTx
			}
			return err
		}
		if scanned.ExpiresAt.UnixNano() <= nowNS {
			return ErrTxExpired
		}
		if subtle.ConstantTimeCompare([]byte(cookieHash), []byte(scanned.CookieHash)) != 1 {
			return ErrTxCSRFMismatch
		}
		if scanned.Step != "awaiting_callback" || scanned.Provider != provider {
			return ErrInvalidTx
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE auth_transactions SET step = 'exchanging'
			WHERE tx_hash = ? AND step = 'awaiting_callback'`, scanned.TxHash)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrInvalidTx
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		scanned.Step = "exchanging"
		rec = scanned
		return nil
	})
	return rec, err
}

// AdvanceAuthTxToConsent stores the allowlisted user details and issues a fresh CSRF token.
func (s *Store) AdvanceAuthTxToConsent(ctx context.Context, txHash string, id VerifiedIdentity, user MatchedUser, allowedScopes []string) (rawTx, rawCSRF string, err error) {
	if s == nil || s.writeDB == nil {
		return "", "", errors.New("relay: store closed")
	}
	rawTx, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", err
	}
	rawCSRF, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", err
	}
	peersJSON, err := json.Marshal(user.Peers)
	if err != nil {
		return "", "", err
	}
	newTxHash := hashSecret(rawTx)
	newCSRFHash := hashSecret(rawCSRF)
	scopesStr := strings.Join(allowedScopes, " ")
	nowNS := s.nowUTC().UnixNano()

	err = retrySQLiteBusy(ctx, func() error {
		res, eErr := s.writeDB.ExecContext(ctx, `
			UPDATE auth_transactions
			SET tx_hash = ?, csrf_hash = ?, step = 'consent',
			    user_id = ?, identity_provider = ?, identity_sub = ?,
			    identity_email = ?, identity_email_verified = ?,
			    allowed_scopes = ?, allowed_peers_json = ?
			WHERE tx_hash = ? AND step = 'exchanging' AND expires_at > ?`,
			newTxHash, newCSRFHash,
			user.UserID, id.Provider, id.Subject,
			id.Email, boolToInt(id.EmailVerified),
			scopesStr, string(peersJSON),
			txHash, nowNS,
		)
		if eErr != nil {
			return eErr
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrInvalidTx
		}
		return nil
	})
	if err != nil {
		return "", "", err
	}
	return rawTx, rawCSRF, nil
}

// ConsumeAuthTxConsent validates tx + cookie + csrf, marks/deletes the transaction,
// and returns the transaction state atomically (single-use).
func (s *Store) ConsumeAuthTxConsent(ctx context.Context, rawTx, rawCookie, rawCSRF string) (AuthTransaction, error) {
	if s == nil || s.writeDB == nil {
		return AuthTransaction{}, errors.New("relay: store closed")
	}
	txHash := hashSecret(rawTx)
	cookieHash := hashSecret(rawCookie)
	csrfHash := hashSecret(rawCSRF)
	nowNS := s.nowUTC().UnixNano()

	var rec AuthTransaction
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

		scanned, err := scanAuthTxRow(tx.QueryRowContext(ctx, `
			SELECT `+authTxSelectCols+`
			FROM auth_transactions WHERE tx_hash = ?`, txHash))
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrInvalidTx
			}
			return err
		}
		if scanned.ExpiresAt.UnixNano() <= nowNS {
			return ErrTxExpired
		}
		if subtle.ConstantTimeCompare([]byte(cookieHash), []byte(scanned.CookieHash)) != 1 ||
			subtle.ConstantTimeCompare([]byte(csrfHash), []byte(scanned.CSRFHash)) != 1 {
			return ErrTxCSRFMismatch
		}
		if scanned.Step != "consent" {
			return ErrInvalidTx
		}
		res, err := tx.ExecContext(ctx, `
			DELETE FROM auth_transactions WHERE tx_hash = ? AND step = 'consent'`, txHash)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrInvalidTx
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		rec = scanned
		return nil
	})
	return rec, err
}

// DeleteAuthTransaction removes a transaction by its stored txHash.
func (s *Store) DeleteAuthTransaction(ctx context.Context, txHash string) error {
	if s == nil || s.writeDB == nil || txHash == "" {
		return nil
	}
	return retrySQLiteBusy(ctx, func() error {
		_, err := s.writeDB.ExecContext(ctx, `DELETE FROM auth_transactions WHERE tx_hash = ?`, txHash)
		return err
	})
}

// IssueAuthCodeParams describes the authorization grant encoded into a 60s auth code.
type IssueAuthCodeParams struct {
	ClientID            string
	RedirectURI         string
	Resource            string
	ResourceExplicit    bool
	Scopes              []string
	Peers               []string
	CodeChallenge       string
	CodeChallengeMethod string
	UserID              string
	Identity            VerifiedIdentity
}

// IssueAuthCode creates a 60s single-use authorization code storing only its SHA-256 hash.
func (s *Store) IssueAuthCode(ctx context.Context, p IssueAuthCodeParams) (rawCode, familyID string, err error) {
	if s == nil || s.writeDB == nil {
		return "", "", errors.New("relay: store closed")
	}
	rawCode, err = generateOpaqueSecret("", 32)
	if err != nil {
		return "", "", err
	}
	var famBytes [16]byte
	if _, err = rand.Read(famBytes[:]); err != nil {
		return "", "", err
	}
	familyID = hex.EncodeToString(famBytes[:])

	peersJSON, err := json.Marshal(p.Peers)
	if err != nil {
		return "", "", err
	}
	now := s.nowUTC()
	exp := now.Add(AuthCodeTTL)

	err = retrySQLiteBusy(ctx, func() error {
		_, eErr := s.writeDB.ExecContext(ctx, `
			INSERT INTO auth_codes (
				code_hash, family_id, client_id, redirect_uri, resource, resource_explicit,
				scope, peers_json, code_challenge, code_challenge_method,
				user_id, identity_provider, identity_sub, identity_email, identity_email_verified,
				created_at, expires_at, consumed_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
			hashSecret(rawCode), familyID, p.ClientID, p.RedirectURI, p.Resource, boolToInt(p.ResourceExplicit),
			strings.Join(p.Scopes, " "), string(peersJSON), p.CodeChallenge, p.CodeChallengeMethod,
			p.UserID, p.Identity.Provider, p.Identity.Subject, p.Identity.Email, boolToInt(p.Identity.EmailVerified),
			now.UnixNano(), exp.UnixNano(),
		)
		return eErr
	})
	if err != nil {
		return "", "", err
	}
	return rawCode, familyID, nil
}

// TokenPair represents newly minted opaque access & refresh tokens.
type TokenPair struct {
	AccessToken  string
	RefreshToken string
	TokenType    string
	ExpiresIn    int64
	ExpiresAt    time.Time
	Scope        string
	Scopes       []string
	Resource     string
	FamilyID     string
	UserID       string
}

// ExchangeAuthCodeParams carries parameters to consume an auth code and mint tokens.
type ExchangeAuthCodeParams struct {
	Code            string
	ClientID        string
	RedirectURI     string
	Resource        string
	CodeVerifier    string
	AccessTokenTTL  time.Duration
	RefreshTokenTTL time.Duration
	CheckPolicy     func(VerifiedIdentity) (MatchedUser, bool)
}

// ExchangeAuthCode atomically consumes a single-use auth code with PKCE S256 and
// RFC 8707 exact resource checks. Replaying a consumed code revokes the entire family_id.
func (s *Store) ExchangeAuthCode(ctx context.Context, p ExchangeAuthCodeParams) (TokenPair, error) {
	if s == nil || s.writeDB == nil {
		return TokenPair{}, errors.New("relay: store closed")
	}
	codeHash := hashSecret(p.Code)
	atTTL := p.AccessTokenTTL
	if atTTL <= 0 {
		atTTL = DefaultAccessTokenTTL
	}
	rtTTL := p.RefreshTokenTTL
	if rtTTL <= 0 {
		rtTTL = DefaultRefreshTokenTTL
	}
	now := s.nowUTC()
	nowNS := now.UnixNano()

	accessTok, err := generateOpaqueSecret(AccessTokenPrefix, 32)
	if err != nil {
		return TokenPair{}, err
	}
	refreshTok, err := generateOpaqueSecret(RefreshTokenPrefix, 32)
	if err != nil {
		return TokenPair{}, err
	}

	var pair TokenPair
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

		var (
			familyID, clientID, redirectURI, resource, scopeStr, peersJSON string
			codeChallenge, codeChallengeMethod, userID                     string
			idProv, idSub, idEmail                                         string
			resourceExplicitInt, idEmailVerInt                             int
			expNS, consumedNS                                              int64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT family_id, client_id, redirect_uri, resource, resource_explicit,
			       scope, peers_json, code_challenge, code_challenge_method,
			       user_id, identity_provider, identity_sub, identity_email, identity_email_verified,
			       expires_at, consumed_at
			FROM auth_codes WHERE code_hash = ?`, codeHash).Scan(
			&familyID, &clientID, &redirectURI, &resource, &resourceExplicitInt,
			&scopeStr, &peersJSON, &codeChallenge, &codeChallengeMethod,
			&userID, &idProv, &idSub, &idEmail, &idEmailVerInt,
			&expNS, &consumedNS,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrInvalidGrant
			}
			return err
		}

		if consumedNS != 0 {
			if rErr := revokeFamilyTx(ctx, tx, familyID, nowNS); rErr != nil {
				return rErr
			}
			if cErr := tx.Commit(); cErr != nil {
				return cErr
			}
			tx = nil
			return ErrAuthCodeReplayed
		}
		if expNS <= nowNS {
			return ErrAuthCodeExpired
		}
		if p.ClientID != clientID {
			return ErrClientMismatch
		}
		if p.RedirectURI != redirectURI {
			return ErrRedirectMismatch
		}
		if resourceExplicitInt != 0 {
			if p.Resource == "" || p.Resource != resource {
				return ErrInvalidResourceGrant
			}
		} else if p.Resource != "" && p.Resource != resource {
			return ErrInvalidResourceGrant
		}
		if codeChallengeMethod != "S256" || !verifyPKCES256(p.CodeVerifier, codeChallenge) {
			return ErrPKCEFailed
		}

		ident := VerifiedIdentity{
			Provider:      idProv,
			Subject:       idSub,
			Email:         idEmail,
			EmailVerified: idEmailVerInt != 0,
		}
		if p.CheckPolicy != nil {
			matched, ok := p.CheckPolicy(ident)
			if !ok {
				return ErrPolicyDenied
			}
			userID = matched.UserID
			var peers []string
			if peersJSON != "" {
				_ = json.Unmarshal([]byte(peersJSON), &peers)
			}
			// Intersect granted scopes with live policy scopes.
			grantedScopes := intersectScopes(strings.Fields(scopeStr), matched.Scopes)
			if len(grantedScopes) == 0 {
				return ErrPolicyDenied
			}
			scopeStr = strings.Join(grantedScopes, " ")
			if b, mErr := json.Marshal(matched.Peers); mErr == nil {
				peersJSON = string(b)
			}
		}

		res, err := tx.ExecContext(ctx, `
			UPDATE auth_codes SET consumed_at = ?
			WHERE code_hash = ? AND consumed_at = 0`, nowNS, codeHash)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrAuthCodeReplayed
		}

		atExp := now.Add(atTTL)
		rtExp := now.Add(rtTTL)
		atHash := hashSecret(accessTok)
		rtHash := hashSecret(refreshTok)

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO access_tokens (
				token_hash, family_id, client_id, user_id, resource, scope, peers_json,
				created_at, expires_at, revoked_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
			atHash, familyID, clientID, userID, resource, scopeStr, peersJSON, nowNS, atExp.UnixNano(),
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO refresh_tokens (
				token_hash, family_id, client_id, user_id,
				identity_provider, identity_sub, identity_email, identity_email_verified,
				resource, scope, peers_json, created_at, expires_at, rotated_at, replaced_by_hash, revoked_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, '', 0)`,
			rtHash, familyID, clientID, userID,
			idProv, idSub, idEmail, idEmailVerInt,
			resource, scopeStr, peersJSON, nowNS, rtExp.UnixNano(),
		); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil

		pair = TokenPair{
			AccessToken:  accessTok,
			RefreshToken: refreshTok,
			TokenType:    "Bearer",
			ExpiresIn:    int64(atTTL.Seconds()),
			ExpiresAt:    atExp,
			Scope:        scopeStr,
			Scopes:       strings.Fields(scopeStr),
			Resource:     resource,
			FamilyID:     familyID,
			UserID:       userID,
		}
		return nil
	})
	if err != nil {
		return TokenPair{}, err
	}
	return pair, nil
}

// RotateRefreshParams carries parameters for rotating a refresh token.
type RotateRefreshParams struct {
	RefreshToken    string
	ClientID        string
	RequestedScopes []string
	Resource        string
	AccessTokenTTL  time.Duration
	RefreshTokenTTL time.Duration
	CheckPolicy     func(VerifiedIdentity) (MatchedUser, bool)
}

// RotateRefreshToken atomically rotates a refresh token, enforces live PolicyStore checks
// and non-widening scope/resource, and revokes the entire family_id on replay.
func (s *Store) RotateRefreshToken(ctx context.Context, p RotateRefreshParams) (TokenPair, error) {
	if s == nil || s.writeDB == nil {
		return TokenPair{}, errors.New("relay: store closed")
	}
	rtHash := hashSecret(p.RefreshToken)
	atTTL := p.AccessTokenTTL
	if atTTL <= 0 {
		atTTL = DefaultAccessTokenTTL
	}
	rtTTL := p.RefreshTokenTTL
	if rtTTL <= 0 {
		rtTTL = DefaultRefreshTokenTTL
	}
	now := s.nowUTC()
	nowNS := now.UnixNano()

	newAccessTok, err := generateOpaqueSecret(AccessTokenPrefix, 32)
	if err != nil {
		return TokenPair{}, err
	}
	newRefreshTok, err := generateOpaqueSecret(RefreshTokenPrefix, 32)
	if err != nil {
		return TokenPair{}, err
	}
	newATHash := hashSecret(newAccessTok)
	newRTHash := hashSecret(newRefreshTok)

	var pair TokenPair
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

		var (
			familyID, clientID, userID, resource, scopeStr, peersJSON string
			idProv, idSub, idEmail                                    string
			idEmailVerInt                                             int
			expNS, rotatedNS, revokedNS                               int64
		)
		err := tx.QueryRowContext(ctx, `
			SELECT family_id, client_id, user_id,
			       identity_provider, identity_sub, identity_email, identity_email_verified,
			       resource, scope, peers_json, expires_at, rotated_at, revoked_at
			FROM refresh_tokens WHERE token_hash = ?`, rtHash).Scan(
			&familyID, &clientID, &userID,
			&idProv, &idSub, &idEmail, &idEmailVerInt,
			&resource, &scopeStr, &peersJSON, &expNS, &rotatedNS, &revokedNS,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrInvalidGrant
			}
			return err
		}

		if revokedNS != 0 {
			return ErrTokenRevoked
		}
		if rotatedNS != 0 {
			if rErr := revokeFamilyTx(ctx, tx, familyID, nowNS); rErr != nil {
				return rErr
			}
			if cErr := tx.Commit(); cErr != nil {
				return cErr
			}
			tx = nil
			return ErrRefreshTokenReplayed
		}
		if expNS <= nowNS {
			return ErrTokenExpired
		}
		if p.ClientID != clientID {
			return ErrClientMismatch
		}
		if p.Resource != "" && p.Resource != resource {
			return ErrInvalidResourceGrant
		}

		grantScopes := strings.Fields(scopeStr)
		if len(p.RequestedScopes) > 0 {
			if !scopesContainAll(grantScopes, p.RequestedScopes) {
				return ErrInvalidScopeGrant
			}
		}

		effectiveScopes := grantScopes
		if p.CheckPolicy != nil {
			ident := VerifiedIdentity{
				Provider:      idProv,
				Subject:       idSub,
				Email:         idEmail,
				EmailVerified: idEmailVerInt != 0,
			}
			matched, ok := p.CheckPolicy(ident)
			if !ok {
				if rErr := revokeFamilyTx(ctx, tx, familyID, nowNS); rErr != nil {
					return rErr
				}
				if cErr := tx.Commit(); cErr != nil {
					return cErr
				}
				tx = nil
				return ErrPolicyDenied
			}
			userID = matched.UserID
			if b, mErr := json.Marshal(matched.Peers); mErr == nil {
				peersJSON = string(b)
			}
			effectiveScopes = intersectScopes(grantScopes, matched.Scopes)
			if len(effectiveScopes) == 0 {
				if rErr := revokeFamilyTx(ctx, tx, familyID, nowNS); rErr != nil {
					return rErr
				}
				if cErr := tx.Commit(); cErr != nil {
					return cErr
				}
				tx = nil
				return ErrPolicyDenied
			}
		}
		if len(p.RequestedScopes) > 0 {
			if !scopesContainAll(effectiveScopes, p.RequestedScopes) {
				return ErrInvalidScopeGrant
			}
			normReq, err := NormalizeScopes(p.RequestedScopes)
			if err != nil {
				return ErrInvalidScopeGrant
			}
			effectiveScopes = normReq
		}

		res, err := tx.ExecContext(ctx, `
			UPDATE refresh_tokens
			SET rotated_at = ?, replaced_by_hash = ?
			WHERE token_hash = ? AND rotated_at = 0 AND revoked_at = 0`,
			nowNS, newRTHash, rtHash,
		)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return ErrRefreshTokenReplayed
		}

		newScopeStr := strings.Join(effectiveScopes, " ")
		atExp := now.Add(atTTL)
		rtExp := now.Add(rtTTL)

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO access_tokens (
				token_hash, family_id, client_id, user_id, resource, scope, peers_json,
				created_at, expires_at, revoked_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
			newATHash, familyID, clientID, userID, resource, newScopeStr, peersJSON, nowNS, atExp.UnixNano(),
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO refresh_tokens (
				token_hash, family_id, client_id, user_id,
				identity_provider, identity_sub, identity_email, identity_email_verified,
				resource, scope, peers_json, created_at, expires_at, rotated_at, replaced_by_hash, revoked_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, '', 0)`,
			newRTHash, familyID, clientID, userID,
			idProv, idSub, idEmail, idEmailVerInt,
			resource, newScopeStr, peersJSON, nowNS, rtExp.UnixNano(),
		); err != nil {
			return err
		}

		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil

		pair = TokenPair{
			AccessToken:  newAccessTok,
			RefreshToken: newRefreshTok,
			TokenType:    "Bearer",
			ExpiresIn:    int64(atTTL.Seconds()),
			ExpiresAt:    atExp,
			Scope:        newScopeStr,
			Scopes:       effectiveScopes,
			Resource:     resource,
			FamilyID:     familyID,
			UserID:       userID,
		}
		return nil
	})
	if err != nil {
		return TokenPair{}, err
	}
	return pair, nil
}

// AccessTokenRecord represents a validated opaque access token row.
type AccessTokenRecord struct {
	UserID    string
	ClientID  string
	FamilyID  string
	Resource  string
	Scopes    []string
	Peers     []string
	CreatedAt time.Time
	ExpiresAt time.Time
}

// LookupAccessToken looks up an opaque access token by SHA-256 hash and enforces non-revoked, non-expired status.
func (s *Store) LookupAccessToken(ctx context.Context, rawToken string) (AccessTokenRecord, error) {
	if s == nil || s.readDB == nil {
		return AccessTokenRecord{}, errors.New("relay: store closed")
	}
	if !strings.HasPrefix(rawToken, AccessTokenPrefix) {
		return AccessTokenRecord{}, ErrTokenNotFound
	}
	tokHash := hashSecret(rawToken)
	nowNS := s.nowUTC().UnixNano()

	var rec AccessTokenRecord
	var scopeStr, peersJSON string
	var createdNS, expNS, revokedNS int64

	err := retrySQLiteBusy(ctx, func() error {
		return s.readDB.QueryRowContext(ctx, `
			SELECT user_id, client_id, family_id, resource, scope, peers_json, created_at, expires_at, revoked_at
			FROM access_tokens WHERE token_hash = ?`, tokHash).Scan(
			&rec.UserID, &rec.ClientID, &rec.FamilyID, &rec.Resource,
			&scopeStr, &peersJSON, &createdNS, &expNS, &revokedNS,
		)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return AccessTokenRecord{}, ErrTokenNotFound
	}
	if err != nil {
		return AccessTokenRecord{}, err
	}
	if revokedNS != 0 {
		return AccessTokenRecord{}, ErrTokenRevoked
	}
	if expNS <= nowNS {
		return AccessTokenRecord{}, ErrTokenExpired
	}
	rec.Scopes = strings.Fields(scopeStr)
	if peersJSON != "" {
		if err := json.Unmarshal([]byte(peersJSON), &rec.Peers); err != nil {
			return AccessTokenRecord{}, err
		}
	}
	rec.CreatedAt = time.Unix(0, createdNS).UTC()
	rec.ExpiresAt = time.Unix(0, expNS).UTC()
	return rec, nil
}

// RevokeToken implements RFC 7009 token revocation. Revoking a refresh token revokes
// the entire token family_id. Unknown tokens succeed without error per RFC 7009 §2.2.
func (s *Store) RevokeToken(ctx context.Context, rawToken, tokenTypeHint, clientID string) error {
	if s == nil || s.writeDB == nil {
		return errors.New("relay: store closed")
	}
	if strings.TrimSpace(rawToken) == "" {
		return nil
	}
	tokHash := hashSecret(rawToken)
	nowNS := s.nowUTC().UnixNano()

	tryAccess := func(tx *sql.Tx) (bool, error) {
		var rowClient string
		err := tx.QueryRowContext(ctx, `SELECT client_id FROM access_tokens WHERE token_hash = ?`, tokHash).Scan(&rowClient)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if clientID != "" && rowClient != clientID {
			return true, nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE access_tokens SET revoked_at = ? WHERE token_hash = ? AND revoked_at = 0`, nowNS, tokHash); err != nil {
			return false, err
		}
		return true, nil
	}
	tryRefresh := func(tx *sql.Tx) (bool, error) {
		var rowClient, familyID string
		err := tx.QueryRowContext(ctx, `SELECT client_id, family_id FROM refresh_tokens WHERE token_hash = ?`, tokHash).Scan(&rowClient, &familyID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if clientID != "" && rowClient != clientID {
			return true, nil
		}
		if err := revokeFamilyTx(ctx, tx, familyID, nowNS); err != nil {
			return false, err
		}
		return true, nil
	}

	return retrySQLiteBusy(ctx, func() error {
		tx, txErr := s.writeDB.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()

		order := []func(*sql.Tx) (bool, error){tryAccess, tryRefresh}
		if tokenTypeHint == "refresh_token" || (tokenTypeHint == "" && strings.HasPrefix(rawToken, RefreshTokenPrefix)) {
			order = []func(*sql.Tx) (bool, error){tryRefresh, tryAccess}
		}
		for _, fn := range order {
			found, err := fn(tx)
			if err != nil {
				return err
			}
			if found {
				break
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		return nil
	})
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

const authTxSelectCols = `
	tx_hash, cookie_hash, csrf_hash, upstream_state_hash, upstream_nonce, upstream_code_verifier,
	step, client_id, redirect_uri, client_state, scope, resource, resource_explicit,
	code_challenge, code_challenge_method, provider, user_id,
	identity_provider, identity_sub, identity_email, identity_email_verified,
	allowed_scopes, allowed_peers_json, created_at, expires_at`

func scanAuthTxRow(row *sql.Row) (AuthTransaction, error) {
	var rec AuthTransaction
	var resExpInt, emailVerInt int
	var allowedScopesStr, allowedPeersJSON string
	var createdNS, expNS int64

	err := row.Scan(
		&rec.TxHash, &rec.CookieHash, &rec.CSRFHash, &rec.UpstreamStateHash, &rec.UpstreamNonce, &rec.UpstreamCodeVerifier,
		&rec.Step, &rec.ClientID, &rec.RedirectURI, &rec.ClientState, &rec.Scope, &rec.Resource, &resExpInt,
		&rec.CodeChallenge, &rec.CodeChallengeMethod, &rec.Provider, &rec.UserID,
		&rec.Identity.Provider, &rec.Identity.Subject, &rec.Identity.Email, &emailVerInt,
		&allowedScopesStr, &allowedPeersJSON, &createdNS, &expNS,
	)
	if err != nil {
		return AuthTransaction{}, err
	}
	rec.ResourceExplicit = resExpInt != 0
	rec.Identity.EmailVerified = emailVerInt != 0
	rec.AllowedScopes = strings.Fields(allowedScopesStr)
	if allowedPeersJSON != "" {
		if err := json.Unmarshal([]byte(allowedPeersJSON), &rec.AllowedPeers); err != nil {
			return AuthTransaction{}, err
		}
	}
	rec.CreatedAt = time.Unix(0, createdNS).UTC()
	rec.ExpiresAt = time.Unix(0, expNS).UTC()
	return rec, nil
}

func revokeFamilyTx(ctx context.Context, tx *sql.Tx, familyID string, nowNS int64) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE access_tokens SET revoked_at = ?
		WHERE family_id = ? AND revoked_at = 0`, nowNS, familyID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE refresh_tokens SET revoked_at = ?
		WHERE family_id = ? AND revoked_at = 0`, nowNS, familyID); err != nil {
		return err
	}
	return nil
}

func verifyPKCES256(verifier, expectedChallenge string) bool {
	if !isValidPKCEVerifier(verifier) || expectedChallenge == "" {
		return false
	}
	sum := sha256.Sum256([]byte(verifier))
	got := base64.RawURLEncoding.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(got), []byte(expectedChallenge)) == 1
}

func isValidPKCEVerifier(v string) bool {
	if len(v) < 43 || len(v) > 128 {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~' {
			continue
		}
		return false
	}
	return true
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
