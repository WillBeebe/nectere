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
	"strings"
	"time"
)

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
