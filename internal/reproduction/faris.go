package reproduction

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

// Wire constants matching fari/file/v1 (bb-2-d26251e1 §1.1, §1.4, §1.5).
const (
	MagicFaris = "FARIS1\x00\x01"
	MagicFarix = "FARIX1\x00\x01"

	FarisSchema      = "fari/file/signed/v1"
	FarixSchema      = "fari/file/encrypted/v1"
	FarixCipherSuite = "X25519-HKDF-SHA256-AES-256-GCM"

	farisSigDomain = "fari/file/signed/v1\x00"

	FarisFlagEmbedded uint16 = 0x0000
	FarisFlagDetached uint16 = 0x0001

	maxFarisFileBytes       = 64 << 20
	maxSignedHeaderBytes    = 65536
	maxEncryptedHeaderBytes = 1 << 20
	maxFarisLabels          = 32
	maxFarixRecipients      = 256
	farisFixedHeaderLen     = 16
	farisPayloadLenSize     = 8
	farisSignatureLen       = ed25519.SignatureSize
	farisFooterLen          = sha256.Size
	farixNonceLen           = 12
)

// FarisRetentionPolicy mirrors fari/file/v1 RetentionPolicy.
type FarisRetentionPolicy struct {
	Mode              string `json:"mode"`
	MinRetainUntilUTC string `json:"min_retain_until_utc,omitempty"`
	MaxRetainUntilUTC string `json:"max_retain_until_utc,omitempty"`
	DeleteAfterExpiry bool   `json:"delete_after_expiry,omitempty"`
}

// FarisSignedHeader mirrors fari/file/signed/v1 SignedHeader.
type FarisSignedHeader struct {
	Schema              string                `json:"schema"`
	SignerID            string                `json:"signer_id"`
	SignerEd25519SHA256 string                `json:"signer_ed25519_sha256"`
	SignerPublic        nex.Public            `json:"signer_public"`
	ContentKind         string                `json:"content_kind"`
	ContentSHA256       string                `json:"content_sha256"`
	ContentSize         int64                 `json:"content_size"`
	CreatedAtUTC        string                `json:"created_at_utc"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *FarisRetentionPolicy `json:"retention,omitempty"`
	Labels              map[string]string     `json:"labels,omitempty"`
}

// FarisSignOptions configures creation of a canonical .faris signed file.
type FarisSignOptions struct {
	ContentKind  string
	Detached     bool
	CreatedAtUTC time.Time
	ExpiresAtUTC time.Time
	Retention    *FarisRetentionPolicy
	Labels       map[string]string
}

// FarisSignedFile is the decoded and verified representation of a .faris file.
type FarisSignedFile struct {
	Flags        uint16            `json:"flags"`
	Header       FarisSignedHeader `json:"header"`
	Payload      []byte            `json:"payload,omitempty"`
	Signature    []byte            `json:"signature"`
	FooterSHA256 string            `json:"footer_sha256"`
}

type farixRecipientSlot struct {
	RecipientID     string `json:"recipient_id"`
	EphemeralX25519 string `json:"ephemeral_x25519_b64"`
	WrapNonce       string `json:"wrap_nonce_b64"`
	WrappedCEK      string `json:"wrapped_cek_b64"`
}

type farixEncryptedHeader struct {
	Schema              string                `json:"schema"`
	FileID              string                `json:"file_id"`
	SenderID            string                `json:"sender_id"`
	SenderEd25519SHA256 string                `json:"sender_ed25519_sha256"`
	SenderPublic        nex.Public            `json:"sender_public"`
	CipherSuite         string                `json:"cipher_suite"`
	InnerKind           string                `json:"inner_kind"`
	CreatedAtUTC        string                `json:"created_at_utc"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *FarisRetentionPolicy `json:"retention,omitempty"`
	Recipients          []farixRecipientSlot  `json:"recipients"`
}

// RevocationPayload is the canonical signed payload of speculum/revocation/v1.
type RevocationPayload struct {
	Schema         string `json:"schema"`
	TargetKind     string `json:"target_kind"`
	TargetValue    string `json:"target_value"`
	Reason         string `json:"reason"`
	EffectiveAtUTC string `json:"effective_at_utc"`
	IssuerID       string `json:"issuer_id"`
}

// RevocationRecord pairs a RevocationPayload with the issuer public key and
// its Nexum SignedPacket proof (speculum/revocation/v1).
type RevocationRecord struct {
	Schema       string            `json:"schema"`
	Payload      RevocationPayload `json:"payload"`
	IssuerPublic nex.Public        `json:"issuer_public"`
	Proof        nex.SignedPacket  `json:"proof"`
}

func buildFarisSigInput(flags uint16, headerBytes []byte, contentSize uint64, contentHashRaw []byte) []byte {
	buf := make([]byte, 0, len(farisSigDomain)+2+4+len(headerBytes)+8+sha256.Size)
	buf = append(buf, farisSigDomain...)
	buf = binary.BigEndian.AppendUint16(buf, flags)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(headerBytes)))
	buf = append(buf, headerBytes...)
	buf = binary.BigEndian.AppendUint64(buf, contentSize)
	buf = append(buf, contentHashRaw...)
	return buf
}

// SignFaris creates a canonical embedded or detached .faris ("FARIS1\x00\x01")
// signed file byte-for-byte compatible with fari/wire/file and speculum/farifile.
func SignFaris(signer nex.Identity, payload []byte, opts FarisSignOptions) ([]byte, error) {
	pub, err := speculum.ValidatePrivateKey(signer)
	if err != nil {
		return nil, fmt.Errorf("%w: signer key: %v", ErrInvalidFormat, err)
	}
	if len(payload) > maxFarisFileBytes {
		return nil, fmt.Errorf("%w: payload size %d exceeds max %d", ErrInvalidFormat, len(payload), maxFarisFileBytes)
	}
	contentKind := opts.ContentKind
	if contentKind == "" {
		contentKind = "raw"
	}
	if !isValidFarisContentKind(contentKind) {
		return nil, fmt.Errorf("%w: unsupported content_kind %q", ErrInvalidFormat, contentKind)
	}

	created := opts.CreatedAtUTC
	if created.IsZero() {
		created = time.Now().UTC()
	} else {
		created = created.UTC()
	}
	var expires time.Time
	var expiresStr string
	if !opts.ExpiresAtUTC.IsZero() {
		expires = opts.ExpiresAtUTC.UTC()
		if !expires.After(created) {
			return nil, fmt.Errorf("%w: expires_at_utc must be strictly after created_at_utc", ErrInvalidFormat)
		}
		expiresStr = expires.Format(time.RFC3339Nano)
	}
	if err := validateFarisRetention(opts.Retention, created); err != nil {
		return nil, err
	}
	if err := validateFarisLabels(opts.Labels); err != nil {
		return nil, err
	}

	contentSum := sha256.Sum256(payload)
	var retCopy *FarisRetentionPolicy
	if opts.Retention != nil {
		cp := *opts.Retention
		retCopy = &cp
	}
	var labelsCopy map[string]string
	if len(opts.Labels) > 0 {
		labelsCopy = make(map[string]string, len(opts.Labels))
		for k, v := range opts.Labels {
			labelsCopy[k] = v
		}
	}
	hdr := FarisSignedHeader{
		Schema:              FarisSchema,
		SignerID:            pub.ID(),
		SignerEd25519SHA256: speculum.Ed25519Fingerprint(pub.Signing),
		SignerPublic:        clonePublic(pub),
		ContentKind:         contentKind,
		ContentSHA256:       hex.EncodeToString(contentSum[:]),
		ContentSize:         int64(len(payload)),
		CreatedAtUTC:        created.Format(time.RFC3339Nano),
		ExpiresAtUTC:        expiresStr,
		Retention:           retCopy,
		Labels:              labelsCopy,
	}
	headerBytes, err := json.Marshal(hdr)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal .faris header: %v", ErrInvalidFormat, err)
	}
	if len(headerBytes) == 0 || len(headerBytes) > maxSignedHeaderBytes {
		return nil, fmt.Errorf("%w: .faris header length %d outside [1, %d]", ErrInvalidFormat, len(headerBytes), maxSignedHeaderBytes)
	}

	flags := FarisFlagEmbedded
	wirePayload := payload
	if opts.Detached {
		flags = FarisFlagDetached
		wirePayload = nil
	}

	sigInput := buildFarisSigInput(flags, headerBytes, uint64(len(payload)), contentSum[:])
	sig := ed25519.Sign(ed25519.PrivateKey(signer.Signing), sigInput)

	totalLen := uint64(farisFixedHeaderLen) + uint64(len(headerBytes)) + farisPayloadLenSize + uint64(len(wirePayload)) + farisSignatureLen + farisFooterLen
	if totalLen > maxFarisFileBytes {
		return nil, fmt.Errorf("%w: .faris wire size %d exceeds max %d", ErrInvalidFormat, totalLen, maxFarisFileBytes)
	}

	out := make([]byte, totalLen)
	copy(out[0:8], MagicFaris)
	binary.BigEndian.PutUint16(out[8:10], flags)
	binary.BigEndian.PutUint16(out[10:12], 0)
	binary.BigEndian.PutUint32(out[12:16], uint32(len(headerBytes)))
	pos := farisFixedHeaderLen
	pos += copy(out[pos:], headerBytes)
	binary.BigEndian.PutUint64(out[pos:pos+farisPayloadLenSize], uint64(len(wirePayload)))
	pos += farisPayloadLenSize
	pos += copy(out[pos:], wirePayload)
	pos += copy(out[pos:], sig)
	footer := sha256.Sum256(out[:pos])
	copy(out[pos:], footer[:])
	return out, nil
}

// VerifyFaris verifies an embedded .faris file against a caller-pinned key at now.
// Returns ErrExpired (alongside the cryptographically verified FarisSignedFile)
// when the signature and content are valid but the file has expired at now.
func VerifyFaris(data []byte, pinned nex.Public, now time.Time) (FarisSignedFile, error) {
	sf, expired, err := verifyFarisInternal(data, nil, false, pinned, now)
	if err != nil {
		return FarisSignedFile{}, err
	}
	if expired {
		return sf, fmt.Errorf("%w: .faris expired at %s", ErrExpired, sf.Header.ExpiresAtUTC)
	}
	return sf, nil
}

// VerifyDetachedFaris verifies a detached .faris signature against content and
// a caller-pinned key at now.
func VerifyDetachedFaris(sigData, content []byte, pinned nex.Public, now time.Time) (FarisSignedFile, error) {
	sf, expired, err := verifyFarisInternal(sigData, content, true, pinned, now)
	if err != nil {
		return FarisSignedFile{}, err
	}
	if expired {
		return sf, fmt.Errorf("%w: .faris expired at %s", ErrExpired, sf.Header.ExpiresAtUTC)
	}
	return sf, nil
}

// verifyFarisOverBytes verifies either an embedded or detached .faris whose
// signed payload must match expectedContent. Returns expired=true only after
// all cryptographic, canonical, and digest checks succeed.
func verifyFarisOverBytes(farisBytes, expectedContent []byte, pinned nex.Public, now time.Time) (FarisSignedFile, bool, error) {
	if len(farisBytes) < len(MagicFaris)+2 {
		return FarisSignedFile{}, false, fmt.Errorf("%w: truncated .faris", ErrInvalidFormat)
	}
	if string(farisBytes[:8]) != MagicFaris {
		return FarisSignedFile{}, false, fmt.Errorf("%w: expected .faris magic", ErrInvalidMagic)
	}
	flags := binary.BigEndian.Uint16(farisBytes[8:10])
	if flags == FarisFlagDetached {
		return verifyFarisInternal(farisBytes, expectedContent, true, pinned, now)
	}
	sf, expired, err := verifyFarisInternal(farisBytes, nil, false, pinned, now)
	if err != nil {
		return FarisSignedFile{}, false, err
	}
	if expectedContent != nil && !bytes.Equal(sf.Payload, expectedContent) {
		return FarisSignedFile{}, false, fmt.Errorf("%w: embedded .faris payload disagrees with expected content", ErrTampered)
	}
	return sf, expired, nil
}

func verifyFarisInternal(data, detachedContent []byte, expectDetached bool, pinned nex.Public, now time.Time) (FarisSignedFile, bool, error) {
	var zero FarisSignedFile
	if len(data) < len(MagicFaris) || string(data[:8]) != MagicFaris {
		return zero, false, fmt.Errorf("%w: expected .faris magic", ErrInvalidMagic)
	}
	minLen := farisFixedHeaderLen + 1 + farisPayloadLenSize + farisSignatureLen + farisFooterLen
	if len(data) < minLen || len(data) > maxFarisFileBytes {
		return zero, false, fmt.Errorf("%w: .faris length %d outside [%d, %d]", ErrInvalidFormat, len(data), minLen, maxFarisFileBytes)
	}

	footerStart := len(data) - farisFooterLen
	wantFooter := sha256.Sum256(data[:footerStart])
	if subtle.ConstantTimeCompare(wantFooter[:], data[footerStart:]) != 1 {
		return zero, false, fmt.Errorf("%w: .faris footer SHA-256 mismatch", ErrTampered)
	}

	flags := binary.BigEndian.Uint16(data[8:10])
	if flags&^FarisFlagDetached != 0 {
		return zero, false, fmt.Errorf("%w: .faris reserved flags set (0x%04x)", ErrInvalidFormat, flags)
	}
	reserved := binary.BigEndian.Uint16(data[10:12])
	if reserved != 0 {
		return zero, false, fmt.Errorf("%w: .faris reserved field non-zero (0x%04x)", ErrInvalidFormat, reserved)
	}
	if expectDetached && flags != FarisFlagDetached {
		return zero, false, fmt.Errorf("%w: expected detached .faris flag", ErrInvalidFormat)
	}
	if !expectDetached && flags != FarisFlagEmbedded {
		return zero, false, fmt.Errorf("%w: expected embedded .faris flag (got detached)", ErrInvalidFormat)
	}

	headerLen := binary.BigEndian.Uint32(data[12:16])
	if headerLen == 0 || headerLen > maxSignedHeaderBytes {
		return zero, false, fmt.Errorf("%w: .faris header length %d outside [1, %d]", ErrInvalidFormat, headerLen, maxSignedHeaderBytes)
	}
	sigStart := footerStart - farisSignatureLen
	headerEnd := farisFixedHeaderLen + int(headerLen)
	if headerEnd+farisPayloadLenSize > sigStart {
		return zero, false, fmt.Errorf("%w: truncated .faris header", ErrInvalidFormat)
	}
	headerBytes := data[farisFixedHeaderLen:headerEnd]
	payloadLen := binary.BigEndian.Uint64(data[headerEnd : headerEnd+farisPayloadLenSize])
	payloadStart := headerEnd + farisPayloadLenSize
	if payloadLen > maxFarisFileBytes || uint64(sigStart-payloadStart) != payloadLen {
		return zero, false, fmt.Errorf("%w: .faris payload length mismatch", ErrInvalidFormat)
	}
	wirePayload := data[payloadStart:sigStart]
	sig := data[sigStart:footerStart]

	var hdr FarisSignedHeader
	if err := decodeStrictJSON(headerBytes, &hdr); err != nil {
		return zero, false, fmt.Errorf("%w: invalid .faris header JSON: %v", ErrInvalidFormat, err)
	}
	canonicalHeader, err := json.Marshal(hdr)
	if err != nil || !bytes.Equal(headerBytes, canonicalHeader) {
		return zero, false, fmt.Errorf("%w: noncanonical .faris header JSON", ErrInvalidFormat)
	}

	createdAt, expiresAt, hasExpiry, contentHashRaw, err := validateFarisHeader(hdr)
	if err != nil {
		return zero, false, err
	}
	if flags == FarisFlagDetached {
		if payloadLen != 0 {
			return zero, false, fmt.Errorf("%w: detached .faris must have payload_len=0", ErrInvalidFormat)
		}
	} else if payloadLen != uint64(hdr.ContentSize) {
		return zero, false, fmt.Errorf("%w: embedded .faris payload_len %d != content_size %d", ErrInvalidFormat, payloadLen, hdr.ContentSize)
	}

	if err := validatePublicKey(pinned); err != nil {
		return zero, false, fmt.Errorf("%w: pinned key: %v", ErrInvalidFormat, err)
	}
	if pinned.ID() != hdr.SignerID ||
		speculum.Ed25519Fingerprint(pinned.Signing) != hdr.SignerEd25519SHA256 ||
		!publicKeyEqual(hdr.SignerPublic, pinned) {
		return zero, false, fmt.Errorf("%w: pinned signer public key does not match .faris header", ErrSignatureInvalid)
	}

	sigInput := buildFarisSigInput(flags, headerBytes, uint64(hdr.ContentSize), contentHashRaw)
	if !ed25519.Verify(ed25519.PublicKey(pinned.Signing), sigInput, sig) {
		return zero, false, fmt.Errorf("%w: .faris Ed25519 signature invalid", ErrSignatureInvalid)
	}

	content := wirePayload
	if flags == FarisFlagDetached {
		content = detachedContent
	}
	if int64(len(content)) != hdr.ContentSize {
		return zero, false, fmt.Errorf("%w: content size %d != header content_size %d", ErrTampered, len(content), hdr.ContentSize)
	}
	actualSum := sha256.Sum256(content)
	if subtle.ConstantTimeCompare(actualSum[:], contentHashRaw) != 1 {
		return zero, false, fmt.Errorf("%w: content SHA-256 mismatch", ErrTampered)
	}

	checkNow := now
	if checkNow.IsZero() {
		checkNow = time.Now().UTC()
	} else {
		checkNow = checkNow.UTC()
	}
	expired := false
	if hasExpiry && !checkNow.Before(expiresAt) {
		expired = true
	}
	_ = createdAt

	var outPayload []byte
	if flags == FarisFlagEmbedded {
		outPayload = append([]byte(nil), wirePayload...)
	}
	return FarisSignedFile{
		Flags:        flags,
		Header:       hdr,
		Payload:      outPayload,
		Signature:    append([]byte(nil), sig...),
		FooterSHA256: hex.EncodeToString(wantFooter[:]),
	}, expired, nil
}

func validateFarisHeader(hdr FarisSignedHeader) (createdAt, expiresAt time.Time, hasExpiry bool, contentHashRaw []byte, err error) {
	if hdr.Schema != FarisSchema {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: unexpected .faris schema %q", ErrInvalidFormat, hdr.Schema)
	}
	if err := validatePublicKey(hdr.SignerPublic); err != nil {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: signer_public: %v", ErrInvalidFormat, err)
	}
	if speculum.ValidateSHA256(hdr.SignerID) != nil || hdr.SignerID != hdr.SignerPublic.ID() {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: signer_id does not match signer_public", ErrInvalidFormat)
	}
	if speculum.ValidateSHA256(hdr.SignerEd25519SHA256) != nil || hdr.SignerEd25519SHA256 != speculum.Ed25519Fingerprint(hdr.SignerPublic.Signing) {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: signer_ed25519_sha256 does not match signer_public", ErrInvalidFormat)
	}
	if !isValidFarisContentKind(hdr.ContentKind) {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: unsupported content_kind %q", ErrInvalidFormat, hdr.ContentKind)
	}
	if speculum.ValidateSHA256(hdr.ContentSHA256) != nil {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: invalid content_sha256", ErrInvalidFormat)
	}
	contentHashRaw, err = hex.DecodeString(hdr.ContentSHA256)
	if err != nil || len(contentHashRaw) != sha256.Size {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: invalid content_sha256 bytes", ErrInvalidFormat)
	}
	if hdr.ContentSize < 0 || hdr.ContentSize > maxFarisFileBytes {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: content_size %d out of bounds", ErrInvalidFormat, hdr.ContentSize)
	}
	createdAt, err = parseCanonicalUTC(hdr.CreatedAtUTC)
	if err != nil {
		return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: created_at_utc: %v", ErrInvalidFormat, err)
	}
	if hdr.ExpiresAtUTC != "" {
		expiresAt, err = parseCanonicalUTC(hdr.ExpiresAtUTC)
		if err != nil {
			return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: expires_at_utc: %v", ErrInvalidFormat, err)
		}
		if !expiresAt.After(createdAt) {
			return time.Time{}, time.Time{}, false, nil, fmt.Errorf("%w: expires_at_utc must be after created_at_utc", ErrInvalidFormat)
		}
		hasExpiry = true
	}
	if err := validateFarisRetention(hdr.Retention, createdAt); err != nil {
		return time.Time{}, time.Time{}, false, nil, err
	}
	if err := validateFarisLabels(hdr.Labels); err != nil {
		return time.Time{}, time.Time{}, false, nil, err
	}
	return createdAt, expiresAt, hasExpiry, contentHashRaw, nil
}

// validateFarixEnvelope checks structural, header, recipient, and footer
// integrity of an encrypted .farix entry inside a .speculum capsule without
// requiring recipient decryption keys.
func validateFarixEnvelope(data []byte) error {
	if len(data) < len(MagicFarix) || string(data[:8]) != MagicFarix {
		return fmt.Errorf("%w: expected .farix magic", ErrInvalidMagic)
	}
	minLen := farisFixedHeaderLen + 1 + farixNonceLen + farisPayloadLenSize + 16 + farisSignatureLen + farisFooterLen
	if len(data) < minLen || len(data) > maxFarisFileBytes+65536 {
		return fmt.Errorf("%w: .farix length %d out of bounds", ErrInvalidFormat, len(data))
	}
	footerStart := len(data) - farisFooterLen
	wantFooter := sha256.Sum256(data[:footerStart])
	if subtle.ConstantTimeCompare(wantFooter[:], data[footerStart:]) != 1 {
		return fmt.Errorf("%w: .farix footer SHA-256 mismatch", ErrTampered)
	}
	if binary.BigEndian.Uint16(data[8:10]) != 0 || binary.BigEndian.Uint16(data[10:12]) != 0 {
		return fmt.Errorf("%w: .farix flags and reserved fields must be zero", ErrInvalidFormat)
	}
	headerLen := binary.BigEndian.Uint32(data[12:16])
	if headerLen == 0 || headerLen > maxEncryptedHeaderBytes {
		return fmt.Errorf("%w: .farix header length %d out of bounds", ErrInvalidFormat, headerLen)
	}
	sigStart := footerStart - farisSignatureLen
	headerEnd := farisFixedHeaderLen + int(headerLen)
	if headerEnd+farixNonceLen+farisPayloadLenSize+16 > sigStart {
		return fmt.Errorf("%w: truncated .farix envelope", ErrInvalidFormat)
	}
	headerBytes := data[farisFixedHeaderLen:headerEnd]
	ctLenStart := headerEnd + farixNonceLen
	ctLen := binary.BigEndian.Uint64(data[ctLenStart : ctLenStart+farisPayloadLenSize])
	ctStart := ctLenStart + farisPayloadLenSize
	if ctLen < 16 || uint64(sigStart-ctStart) != ctLen {
		return fmt.Errorf("%w: .farix ciphertext length mismatch", ErrInvalidFormat)
	}

	var hdr farixEncryptedHeader
	if err := decodeStrictJSON(headerBytes, &hdr); err != nil {
		return fmt.Errorf("%w: invalid .farix header JSON: %v", ErrInvalidFormat, err)
	}
	canonical, err := json.Marshal(hdr)
	if err != nil || !bytes.Equal(headerBytes, canonical) {
		return fmt.Errorf("%w: noncanonical .farix header JSON", ErrInvalidFormat)
	}
	if hdr.Schema != FarixSchema || hdr.CipherSuite != FarixCipherSuite || hdr.InnerKind != "faris" {
		return fmt.Errorf("%w: unexpected .farix schema, cipher suite, or inner kind", ErrInvalidFormat)
	}
	if len(hdr.FileID) != 32 || !isLowerHex(hdr.FileID) {
		return fmt.Errorf("%w: invalid .farix file_id", ErrInvalidFormat)
	}
	if err := validatePublicKey(hdr.SenderPublic); err != nil {
		return fmt.Errorf("%w: .farix sender_public: %v", ErrInvalidFormat, err)
	}
	if hdr.SenderID != hdr.SenderPublic.ID() || hdr.SenderEd25519SHA256 != speculum.Ed25519Fingerprint(hdr.SenderPublic.Signing) {
		return fmt.Errorf("%w: .farix sender identity mismatch", ErrInvalidFormat)
	}
	createdAt, err := parseCanonicalUTC(hdr.CreatedAtUTC)
	if err != nil {
		return fmt.Errorf("%w: .farix created_at_utc: %v", ErrInvalidFormat, err)
	}
	if hdr.ExpiresAtUTC != "" {
		exp, err := parseCanonicalUTC(hdr.ExpiresAtUTC)
		if err != nil {
			return fmt.Errorf("%w: .farix expires_at_utc: %v", ErrInvalidFormat, err)
		}
		if !exp.After(createdAt) {
			return fmt.Errorf("%w: .farix expires_at_utc must be after created_at_utc", ErrInvalidFormat)
		}
	}
	if err := validateFarisRetention(hdr.Retention, createdAt); err != nil {
		return err
	}
	if len(hdr.Recipients) == 0 || len(hdr.Recipients) > maxFarixRecipients {
		return fmt.Errorf("%w: .farix recipients count %d out of bounds", ErrInvalidFormat, len(hdr.Recipients))
	}
	var prevID string
	for i, r := range hdr.Recipients {
		if speculum.ValidateSHA256(r.RecipientID) != nil {
			return fmt.Errorf("%w: .farix recipient[%d] invalid recipient_id", ErrInvalidFormat, i)
		}
		if i > 0 && r.RecipientID <= prevID {
			return fmt.Errorf("%w: .farix recipients must be strictly ascending and unique", ErrInvalidFormat)
		}
		prevID = r.RecipientID
		if b, err := base64.StdEncoding.DecodeString(r.EphemeralX25519); err != nil || len(b) != 32 {
			return fmt.Errorf("%w: .farix recipient[%d] invalid ephemeral_x25519_b64", ErrInvalidFormat, i)
		}
		if b, err := base64.StdEncoding.DecodeString(r.WrapNonce); err != nil || len(b) != 12 {
			return fmt.Errorf("%w: .farix recipient[%d] invalid wrap_nonce_b64", ErrInvalidFormat, i)
		}
		if b, err := base64.StdEncoding.DecodeString(r.WrappedCEK); err != nil || len(b) != 48 {
			return fmt.Errorf("%w: .farix recipient[%d] invalid wrapped_cek_b64", ErrInvalidFormat, i)
		}
	}
	payloadNonce := data[headerEnd : headerEnd+farixNonceLen]
	ciphertext := data[ctStart:sigStart]
	outerSig := data[sigStart:footerStart]
	ctSum := sha256.Sum256(ciphertext)
	outerDomain := "fari/file/encrypted/v1\x00"
	sigInput := make([]byte, 0, len(outerDomain)+2+4+len(headerBytes)+farixNonceLen+8+sha256.Size)
	sigInput = append(sigInput, outerDomain...)
	sigInput = binary.BigEndian.AppendUint16(sigInput, 0)
	sigInput = binary.BigEndian.AppendUint32(sigInput, headerLen)
	sigInput = append(sigInput, headerBytes...)
	sigInput = append(sigInput, payloadNonce...)
	sigInput = binary.BigEndian.AppendUint64(sigInput, ctLen)
	sigInput = append(sigInput, ctSum[:]...)
	if !ed25519.Verify(ed25519.PublicKey(hdr.SenderPublic.Signing), sigInput, outerSig) {
		return fmt.Errorf("%w: .farix outer Ed25519 signature invalid", ErrSignatureInvalid)
	}
	return nil
}

// SignRevocation creates a cryptographically signed speculum/revocation/v1 record.
func SignRevocation(issuer nex.Identity, targetKind, targetValue, reason string, now, effectiveAt time.Time) (RevocationRecord, error) {
	var zero RevocationRecord
	pub, err := speculum.ValidatePrivateKey(issuer)
	if err != nil {
		return zero, fmt.Errorf("%w: revocation issuer key: %v", ErrInvalidFormat, err)
	}
	if !isValidRevocationTargetKind(targetKind) {
		return zero, fmt.Errorf("%w: invalid revocation target_kind %q", ErrInvalidFormat, targetKind)
	}
	if speculum.ValidateSHA256(targetValue) != nil {
		return zero, fmt.Errorf("%w: revocation target_value must be lowercase SHA-256", ErrInvalidFormat)
	}
	if err := validateTextField("reason", reason, maxTextFieldBytes, false); err != nil {
		return zero, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if effectiveAt.IsZero() {
		effectiveAt = now
	} else {
		effectiveAt = effectiveAt.UTC()
	}
	payload := RevocationPayload{
		Schema:         RevocationPayloadSchema,
		TargetKind:     targetKind,
		TargetValue:    targetValue,
		Reason:         reason,
		EffectiveAtUTC: effectiveAt.Format(time.RFC3339Nano),
		IssuerID:       pub.ID(),
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return zero, err
	}
	payloadHex := digestBytes(payloadBytes)
	streamID := RevocationStreamPrefix + payloadHex[:16]
	genesis, err := nex.PacketGenesisHash(streamID, nex.PacketKindAudit, pub.ID())
	if err != nil {
		return zero, err
	}
	pkt, err := nex.SignPacket(issuer, nex.SignedPacket{
		Version:        nex.PacketVersionV1,
		StreamID:       streamID,
		Kind:           nex.PacketKindAudit,
		Seq:            0,
		TotalPackets:   1,
		PrevPacketHash: genesis,
		PayloadBytes:   payloadBytes,
		AuthorID:       pub.ID(),
		CreatedAtUTC:   now.Format(time.RFC3339Nano),
	})
	if err != nil {
		return zero, err
	}
	return RevocationRecord{
		Schema:       RevocationRecordSchema,
		Payload:      payload,
		IssuerPublic: clonePublic(pub),
		Proof:        pkt,
	}, nil
}

// VerifyRevocation verifies rec against caller-pinned revocation keys and
// returns its effective UTC timestamp.
func VerifyRevocation(rec RevocationRecord, pinnedKeys []nex.Public) (time.Time, error) {
	if len(pinnedKeys) == 0 {
		return time.Time{}, fmt.Errorf("%w: no pinned revocation keys configured", ErrSignatureInvalid)
	}
	if rec.Schema != RevocationRecordSchema {
		return time.Time{}, fmt.Errorf("%w: unexpected revocation schema %q", ErrInvalidFormat, rec.Schema)
	}
	if err := validatePublicKey(rec.IssuerPublic); err != nil {
		return time.Time{}, fmt.Errorf("%w: revocation issuer_public: %v", ErrInvalidFormat, err)
	}
	var matchedPin *nex.Public
	for i := range pinnedKeys {
		pk := pinnedKeys[i]
		if validatePublicKey(pk) != nil {
			continue
		}
		if pk.ID() == rec.IssuerPublic.ID() && publicKeyEqual(pk, rec.IssuerPublic) {
			matchedPin = &pk
			break
		}
	}
	if matchedPin == nil {
		return time.Time{}, fmt.Errorf("%w: revocation issuer_public not in pinned revocation keys", ErrSignatureInvalid)
	}
	if err := nex.VerifyPacket(*matchedPin, rec.Proof); err != nil {
		return time.Time{}, fmt.Errorf("%w: revocation proof: %v", ErrSignatureInvalid, err)
	}
	if rec.Proof.Kind != nex.PacketKindAudit || rec.Proof.Seq != 0 || rec.Proof.TotalPackets != 1 {
		return time.Time{}, fmt.Errorf("%w: invalid revocation packet header", ErrInvalidFormat)
	}
	var verifiedPayload RevocationPayload
	if err := decodeStrictJSON(rec.Proof.PayloadBytes, &verifiedPayload); err != nil {
		return time.Time{}, fmt.Errorf("%w: revocation payload: %v", ErrInvalidFormat, err)
	}
	if verifiedPayload != rec.Payload {
		return time.Time{}, fmt.Errorf("%w: revocation payload disagrees with signed proof bytes", ErrTampered)
	}
	canonical, err := json.Marshal(verifiedPayload)
	if err != nil || !bytes.Equal(rec.Proof.PayloadBytes, canonical) {
		return time.Time{}, fmt.Errorf("%w: noncanonical revocation payload", ErrInvalidFormat)
	}
	if verifiedPayload.Schema != RevocationPayloadSchema ||
		!isValidRevocationTargetKind(verifiedPayload.TargetKind) ||
		speculum.ValidateSHA256(verifiedPayload.TargetValue) != nil ||
		verifiedPayload.IssuerID != matchedPin.ID() {
		return time.Time{}, fmt.Errorf("%w: invalid revocation payload fields", ErrInvalidFormat)
	}
	if err := validateTextField("reason", verifiedPayload.Reason, maxTextFieldBytes, false); err != nil {
		return time.Time{}, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	wantStream := RevocationStreamPrefix + digestBytes(rec.Proof.PayloadBytes)[:16]
	if rec.Proof.StreamID != wantStream {
		return time.Time{}, fmt.Errorf("%w: revocation stream_id mismatch", ErrTampered)
	}
	genesis, err := nex.PacketGenesisHash(wantStream, nex.PacketKindAudit, matchedPin.ID())
	if err != nil || subtle.ConstantTimeCompare([]byte(rec.Proof.PrevPacketHash), []byte(genesis)) != 1 {
		return time.Time{}, fmt.Errorf("%w: revocation genesis hash mismatch", ErrTampered)
	}
	eff, err := parseCanonicalUTC(verifiedPayload.EffectiveAtUTC)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: effective_at_utc: %v", ErrInvalidFormat, err)
	}
	if _, err := parseCanonicalUTC(rec.Proof.CreatedAtUTC); err != nil {
		return time.Time{}, fmt.Errorf("%w: proof created_at_utc: %v", ErrInvalidFormat, err)
	}
	return eff, nil
}

func isValidFarisContentKind(kind string) bool {
	switch kind {
	case "fari", "farib", "raw", "speculum-capsule", "attestation":
		return true
	default:
		return false
	}
}

func isValidRevocationTargetKind(kind string) bool {
	switch kind {
	case "signer_id", "ed25519_sha256", "artifact_sha256", "recipe_digest", "capsule_sha256":
		return true
	default:
		return false
	}
}

func validateFarisRetention(r *FarisRetentionPolicy, createdAt time.Time) error {
	if r == nil {
		return nil
	}
	switch r.Mode {
	case "ephemeral", "standard", "archival", "pinned":
	default:
		return fmt.Errorf("%w: invalid retention mode %q", ErrRetentionViolation, r.Mode)
	}
	var minRet, maxRet time.Time
	var err error
	if r.MinRetainUntilUTC != "" {
		if minRet, err = parseCanonicalUTC(r.MinRetainUntilUTC); err != nil {
			return fmt.Errorf("%w: min_retain_until_utc: %v", ErrRetentionViolation, err)
		}
	}
	if r.MaxRetainUntilUTC != "" {
		if maxRet, err = parseCanonicalUTC(r.MaxRetainUntilUTC); err != nil {
			return fmt.Errorf("%w: max_retain_until_utc: %v", ErrRetentionViolation, err)
		}
		if maxRet.Before(createdAt) {
			return fmt.Errorf("%w: max_retain_until_utc precedes created_at_utc", ErrRetentionViolation)
		}
	}
	if !minRet.IsZero() && !maxRet.IsZero() && minRet.After(maxRet) {
		return fmt.Errorf("%w: min_retain_until_utc exceeds max_retain_until_utc", ErrRetentionViolation)
	}
	return nil
}

func validateFarisLabels(labels map[string]string) error {
	if len(labels) > maxFarisLabels {
		return fmt.Errorf("%w: labels count %d exceeds max %d", ErrInvalidFormat, len(labels), maxFarisLabels)
	}
	for k, v := range labels {
		if err := validateTextField("label key", k, 128, false); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
		}
		if len(v) > maxTextFieldBytes {
			return fmt.Errorf("%w: label %q value exceeds %d bytes", ErrInvalidFormat, k, maxTextFieldBytes)
		}
		if !utf8.ValidString(v) {
			return fmt.Errorf("%w: label %q value is not valid UTF-8", ErrInvalidFormat, k)
		}
		for _, r := range v {
			if r == 0 || unicode.IsControl(r) {
				return fmt.Errorf("%w: label %q value contains disallowed control characters", ErrInvalidFormat, k)
			}
		}
	}
	return nil
}

func parseCanonicalUTC(s string) (time.Time, error) {
	if !strings.HasSuffix(s, "Z") {
		return time.Time{}, errors.New("timestamp must be canonical UTC RFC3339Nano ending with 'Z'")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	utc := t.UTC()
	if utc.Format(time.RFC3339Nano) != s {
		return time.Time{}, errors.New("non-canonical RFC3339Nano UTC timestamp")
	}
	return utc, nil
}

func publicKeyEqual(a, b nex.Public) bool {
	if len(a.Signing) != len(b.Signing) || len(a.Encryption) != len(b.Encryption) {
		return false
	}
	return subtle.ConstantTimeCompare(a.Signing, b.Signing) == 1 &&
		subtle.ConstantTimeCompare(a.Encryption, b.Encryption) == 1
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return len(s) > 0
}
