package modeldir

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nexum/v3/circuit"
)

const (
	// ModelCardSchemaV1 identifies the Layer-2 ModelCard payload schema.
	ModelCardSchemaV1 = "modeldir.card/v1"

	cardDigestDomain     = "modeldir.card.v1\x00"
	comlinkBindingDomain = "modeldir.comlink-binding.v1\x00"

	metaCardDigestKey = "modeldir.card_sha256"
	metaCardJSONKey   = "modeldir.card"
	metaComlinkSigKey = "modeldir.comlink_sig"
	metaProviderKey   = "modeldir.provider"
	metaEndpointKey   = "modeldir.service_endpoint"
	metaFamilyKey     = "modeldir.model_family"
	metaClusterKey    = "modeldir.host_cluster"
	metaRegionKey     = "modeldir.region"
	metaWrapperKey    = "modeldir.wrapper"
)

// Pricing defines per-million-token USD pricing for a model.
type Pricing struct {
	InputPerMillionUSD  float64 `json:"input_per_million_usd"`
	OutputPerMillionUSD float64 `json:"output_per_million_usd"`
}

// Validate checks that pricing values are finite and non-negative.
func (p Pricing) Validate() error {
	if math.IsNaN(p.InputPerMillionUSD) || math.IsInf(p.InputPerMillionUSD, 0) || p.InputPerMillionUSD < 0 {
		return fmt.Errorf("%w: invalid input_per_million_usd %v", ErrInvalidModelCard, p.InputPerMillionUSD)
	}
	if math.IsNaN(p.OutputPerMillionUSD) || math.IsInf(p.OutputPerMillionUSD, 0) || p.OutputPerMillionUSD < 0 {
		return fmt.Errorf("%w: invalid output_per_million_usd %v", ErrInvalidModelCard, p.OutputPerMillionUSD)
	}
	return nil
}

// EstimateCostUSD computes USD cost for u using p.
func (p Pricing) EstimateCostUSD(u TokenUsage) float64 {
	return (float64(u.InputTokens)*p.InputPerMillionUSD + float64(u.OutputTokens)*p.OutputPerMillionUSD) / 1_000_000.0
}

// ModelIdentity binds a ModelID and FailureDomain with an optional Comlink credential.
type ModelIdentity struct {
	ModelID       string              `json:"model_id"`
	DisplayName   string              `json:"display_name,omitempty"`
	Version       string              `json:"version,omitempty"`
	Domain        FailureDomain       `json:"domain"`
	ComlinkNumber string              `json:"comlink_number,omitempty"`
	Credential    *circuit.Credential `json:"credential,omitempty"`
}

// Clone returns a deep copy of ModelIdentity.
func (id ModelIdentity) Clone() ModelIdentity {
	cp := id
	if id.Credential != nil {
		cred := *id.Credential
		cred.Owner.Signing = bytes.Clone(id.Credential.Owner.Signing)
		cred.Owner.Encryption = bytes.Clone(id.Credential.Owner.Encryption)
		cred.Mother = bytes.Clone(id.Credential.Mother)
		cred.Signature = bytes.Clone(id.Credential.Signature)
		cp.Credential = &cred
	}
	return cp
}

// Validate verifies ModelID, FailureDomain completeness, and optional Comlink credential binding.
func (id ModelIdentity) Validate() error {
	if err := validateToken("model_id", id.ModelID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidModelCard, err)
	}
	if err := id.Domain.ValidateForDiversity(); err != nil {
		return err
	}
	if id.ComlinkNumber != "" && id.Credential == nil {
		return fmt.Errorf("%w: comlink_number %q set without credential", ErrInvalidComlinkBinding, id.ComlinkNumber)
	}
	if id.Credential != nil {
		if err := id.Credential.Verify(); err != nil {
			return fmt.Errorf("%w: credential verification failed: %v", ErrInvalidComlinkBinding, err)
		}
		if id.ComlinkNumber == "" {
			return fmt.Errorf("%w: comlink_number required when credential is present", ErrInvalidComlinkBinding)
		}
		if id.ComlinkNumber != id.Credential.Number {
			return fmt.Errorf("%w: comlink_number %q != credential.number %q", ErrInvalidComlinkBinding, id.ComlinkNumber, id.Credential.Number)
		}
	}
	return nil
}

// ModelCard describes an advertised, diversity-classified model endpoint.
type ModelCard struct {
	Schema              string             `json:"schema"`
	Identity            ModelIdentity      `json:"identity"`
	IssuerID            string             `json:"issuer_id"`
	Revision            uint64             `json:"revision"`
	IssuedAt            time.Time          `json:"issued_at"`
	ExpiresAt           time.Time          `json:"expires_at"`
	Capabilities        []Capability       `json:"capabilities"`
	ContextWindowTokens int                `json:"context_window_tokens,omitempty"`
	MaxOutputTokens     int                `json:"max_output_tokens,omitempty"`
	Pricing             Pricing            `json:"pricing,omitempty"`
	CostUnits           uint64             `json:"cost_units"`
	CostUnit            string             `json:"cost_unit"`
	Availability        forum.Availability `json:"availability"`
	AvailableSlots      uint32             `json:"available_slots"`
	Metadata            map[string]string  `json:"metadata,omitempty"`
}

// Clone returns a deep copy of ModelCard.
func (c ModelCard) Clone() ModelCard {
	cp := c
	cp.Identity = c.Identity.Clone()
	if c.Capabilities != nil {
		cp.Capabilities = slices.Clone(c.Capabilities)
	}
	if c.Metadata != nil {
		cp.Metadata = make(map[string]string, len(c.Metadata))
		for k, v := range c.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// Normalize returns a canonicalized copy of ModelCard with defaults filled where empty.
func (c ModelCard) Normalize() ModelCard {
	cp := c.Clone()
	if cp.Schema == "" {
		cp.Schema = ModelCardSchemaV1
	}
	cp.Identity.Domain = cp.Identity.Domain.Normalize()
	if cp.Identity.Credential != nil && cp.Identity.ComlinkNumber == "" {
		cp.Identity.ComlinkNumber = cp.Identity.Credential.Number
	}
	if !cp.IssuedAt.IsZero() {
		cp.IssuedAt = cp.IssuedAt.UTC()
	}
	if !cp.ExpiresAt.IsZero() {
		cp.ExpiresAt = cp.ExpiresAt.UTC()
	}
	cp.Capabilities = normalizeCapabilities(cp.Capabilities)
	if cp.CostUnit == "" {
		cp.CostUnit = "microusd"
	}
	if cp.Availability == "" {
		cp.Availability = forum.AvailabilityAvailable
		if cp.AvailableSlots == 0 {
			cp.AvailableSlots = 1
		}
	}
	return cp
}

// Validate enforces structural and semantic invariants on ModelCard.
func (c ModelCard) Validate() error {
	if c.Schema != ModelCardSchemaV1 {
		return fmt.Errorf("%w: invalid schema %q, want %q", ErrInvalidModelCard, c.Schema, ModelCardSchemaV1)
	}
	if err := c.Identity.Validate(); err != nil {
		return err
	}
	if err := validateToken("issuer_id", c.IssuerID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidModelCard, err)
	}
	if c.Revision == 0 {
		return fmt.Errorf("%w: revision must be >= 1", ErrInvalidModelCard)
	}
	if c.IssuedAt.IsZero() || c.ExpiresAt.IsZero() || !c.ExpiresAt.After(c.IssuedAt) {
		return fmt.Errorf("%w: invalid validity window [issued_at=%v, expires_at=%v]", ErrInvalidModelCard, c.IssuedAt, c.ExpiresAt)
	}
	if len(c.Capabilities) == 0 {
		return fmt.Errorf("%w: at least one capability is required", ErrInvalidModelCard)
	}
	seen := make(map[Capability]struct{}, len(c.Capabilities))
	for i, capVal := range c.Capabilities {
		norm := capVal.Normalize()
		if !norm.Valid() || norm != capVal {
			return fmt.Errorf("%w: capabilities[%d] %q must be normalized valid token", ErrInvalidCapability, i, capVal)
		}
		if _, dup := seen[norm]; dup {
			return fmt.Errorf("%w: duplicate capability %q", ErrInvalidCapability, norm)
		}
		seen[norm] = struct{}{}
	}
	if c.ContextWindowTokens < 0 || c.MaxOutputTokens < 0 {
		return fmt.Errorf("%w: negative token window limit", ErrInvalidModelCard)
	}
	if err := c.Pricing.Validate(); err != nil {
		return err
	}
	if err := validateToken("cost_unit", c.CostUnit); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidModelCard, err)
	}
	if !c.Availability.Valid() {
		return fmt.Errorf("%w: invalid availability %q", ErrInvalidModelCard, c.Availability)
	}
	if c.Availability == forum.AvailabilityOffline && c.AvailableSlots > 0 {
		return fmt.Errorf("%w: offline card cannot advertise available_slots > 0", ErrInvalidModelCard)
	}
	if c.Availability == forum.AvailabilityAvailable && c.AvailableSlots == 0 {
		return fmt.Errorf("%w: available card must advertise available_slots >= 1", ErrInvalidModelCard)
	}
	for k := range c.Metadata {
		if err := validateToken("metadata key", k); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidModelCard, err)
		}
		if strings.HasPrefix(k, "modeldir.") {
			return fmt.Errorf("%w: metadata key %q uses reserved modeldir. prefix", ErrInvalidModelCard, k)
		}
	}
	return nil
}

// HasCapability reports whether c supports capVal (normalized).
func (c ModelCard) HasCapability(capVal Capability) bool {
	want := capVal.Normalize()
	for _, have := range c.Capabilities {
		if have.Normalize() == want {
			return true
		}
	}
	return false
}

// CanonicalCardBytes produces deterministic, domain-separated bytes covering
// every field of ModelCard verbatim so any post-signing mutation changes the digest.
func CanonicalCardBytes(c ModelCard) []byte {
	var buf bytes.Buffer
	buf.WriteString(cardDigestDomain)

	writeLenString(&buf, c.Schema)
	writeLenString(&buf, c.Identity.ModelID)
	writeLenString(&buf, c.Identity.DisplayName)
	writeLenString(&buf, c.Identity.Version)
	writeLenString(&buf, c.Identity.Domain.Provider)
	writeLenString(&buf, c.Identity.Domain.ServiceEndpoint)
	writeLenString(&buf, c.Identity.Domain.ModelFamily)
	writeLenString(&buf, c.Identity.Domain.HostCluster)
	writeLenString(&buf, c.Identity.Domain.Region)
	writeLenString(&buf, c.Identity.Domain.Wrapper)
	writeLenString(&buf, c.Identity.ComlinkNumber)

	if c.Identity.Credential != nil {
		buf.WriteByte(1)
		writeLenString(&buf, c.Identity.Credential.Number)
		writeLenBytes(&buf, c.Identity.Credential.Owner.Signing)
		writeLenBytes(&buf, c.Identity.Credential.Owner.Encryption)
		writeLenBytes(&buf, c.Identity.Credential.Mother)
		writeLenBytes(&buf, c.Identity.Credential.Signature)
	} else {
		buf.WriteByte(0)
	}

	writeLenString(&buf, c.IssuerID)
	writeUint64(&buf, c.Revision)
	writeLenString(&buf, c.IssuedAt.UTC().Format(time.RFC3339Nano))
	writeLenString(&buf, c.ExpiresAt.UTC().Format(time.RFC3339Nano))

	writeUint32(&buf, uint32(len(c.Capabilities)))
	for _, capVal := range c.Capabilities {
		writeLenString(&buf, string(capVal))
	}

	writeUint64(&buf, uint64(c.ContextWindowTokens))
	writeUint64(&buf, uint64(c.MaxOutputTokens))

	inUSD := c.Pricing.InputPerMillionUSD
	if inUSD == 0 {
		inUSD = 0
	}
	outUSD := c.Pricing.OutputPerMillionUSD
	if outUSD == 0 {
		outUSD = 0
	}
	writeUint64(&buf, math.Float64bits(inUSD))
	writeUint64(&buf, math.Float64bits(outUSD))
	writeUint64(&buf, c.CostUnits)
	writeLenString(&buf, c.CostUnit)
	writeLenString(&buf, string(c.Availability))
	writeUint32(&buf, c.AvailableSlots)
	writeStringMap(&buf, c.Metadata)

	return buf.Bytes()
}

// CardDigest returns the lowercase hex SHA-256 digest of CanonicalCardBytes(c).
func CardDigest(c ModelCard) string {
	sum := sha256.Sum256(CanonicalCardBytes(c))
	return hex.EncodeToString(sum[:])
}

// ComlinkBindingBytes returns the domain-separated payload signed by the Comlink
// peer's Ed25519 owner key to bind a ModelCard to its circuit.Credential.
func ComlinkBindingBytes(c ModelCard) []byte {
	dig := CardDigest(c)
	out := make([]byte, 0, len(comlinkBindingDomain)+len(dig))
	out = append(out, comlinkBindingDomain...)
	out = append(out, dig...)
	return out
}

// SignedModelCard binds a ModelCard to a Forum SignedListing and optional
// Comlink Ed25519 peer identity signature.
type SignedModelCard struct {
	Card             ModelCard           `json:"card"`
	Listing          forum.SignedListing `json:"listing"`
	ComlinkSignature string              `json:"comlink_signature,omitempty"`
}

// Clone returns a deep copy of SignedModelCard.
func (s SignedModelCard) Clone() SignedModelCard {
	return SignedModelCard{
		Card: s.Card.Clone(),
		Listing: forum.SignedListing{
			Listing:   s.Listing.Listing.Clone(),
			Signature: s.Listing.Signature,
		},
		ComlinkSignature: s.ComlinkSignature,
	}
}

// SignModelCard validates card, optionally signs the Comlink identity binding
// with comlinkSigner, embeds the canonical card + digest into a Forum
// ServiceListing, and signs the Forum listing with forumPriv.
func SignModelCard(card ModelCard, forumPriv ed25519.PrivateKey, comlinkSigner *circuit.Identity) (SignedModelCard, error) {
	norm := card.Normalize()
	if err := norm.Validate(); err != nil {
		return SignedModelCard{}, err
	}

	var comlinkSig string
	if norm.Identity.Credential != nil {
		if comlinkSigner == nil {
			return SignedModelCard{}, fmt.Errorf("%w: comlink signer required when credential is present", ErrInvalidComlinkBinding)
		}
		pub, err := comlinkSigner.Public()
		if err != nil {
			return SignedModelCard{}, fmt.Errorf("%w: invalid comlink signer: %v", ErrInvalidComlinkBinding, err)
		}
		if !bytes.Equal(pub.Signing, norm.Identity.Credential.Owner.Signing) {
			return SignedModelCard{}, fmt.Errorf("%w: comlink signer does not match credential owner", ErrInvalidComlinkBinding)
		}
		sig := ed25519.Sign(comlinkSigner.Signing, ComlinkBindingBytes(norm))
		comlinkSig = base64.StdEncoding.EncodeToString(sig)
	} else if comlinkSigner != nil {
		return SignedModelCard{}, fmt.Errorf("%w: comlink signer provided without credential", ErrInvalidComlinkBinding)
	}

	cardDigest := CardDigest(norm)
	cardJSON, err := json.Marshal(norm)
	if err != nil {
		return SignedModelCard{}, fmt.Errorf("%w: marshal model card: %v", ErrInvalidModelCard, err)
	}

	caps := make([]string, len(norm.Capabilities))
	for i, c := range norm.Capabilities {
		caps[i] = string(c)
	}
	meta := make(map[string]string, len(norm.Metadata)+9)
	for k, v := range norm.Metadata {
		meta[k] = v
	}
	meta[metaCardDigestKey] = cardDigest
	meta[metaCardJSONKey] = string(cardJSON)
	meta[metaProviderKey] = norm.Identity.Domain.Provider
	meta[metaEndpointKey] = norm.Identity.Domain.ServiceEndpoint
	meta[metaFamilyKey] = norm.Identity.Domain.ModelFamily
	meta[metaClusterKey] = norm.Identity.Domain.HostCluster
	if norm.Identity.Domain.Region != "" {
		meta[metaRegionKey] = norm.Identity.Domain.Region
	}
	if norm.Identity.Domain.Wrapper != "" {
		meta[metaWrapperKey] = norm.Identity.Domain.Wrapper
	}
	if comlinkSig != "" {
		meta[metaComlinkSigKey] = comlinkSig
	}

	listing := forum.ServiceListing{
		Schema:         forum.ListingSchemaV1,
		PeerID:         norm.Identity.ModelID,
		IssuerID:       norm.IssuerID,
		Revision:       norm.Revision,
		IssuedAt:       norm.IssuedAt,
		ExpiresAt:      norm.ExpiresAt,
		DisplayName:    norm.Identity.DisplayName,
		Endpoint:       norm.Identity.Domain.ServiceEndpoint,
		Capabilities:   caps,
		CostUnits:      norm.CostUnits,
		CostUnit:       norm.CostUnit,
		Availability:   norm.Availability,
		AvailableSlots: norm.AvailableSlots,
		Metadata:       meta,
	}
	signedListing, err := forum.SignListing(listing, forumPriv)
	if err != nil {
		return SignedModelCard{}, err
	}
	return SignedModelCard{
		Card:             norm,
		Listing:          signedListing,
		ComlinkSignature: comlinkSig,
	}, nil
}

// BuildForumDirectoryDocument packs signed model cards into a forum.DirectoryDocument.
func BuildForumDirectoryDocument(cards ...SignedModelCard) forum.DirectoryDocument {
	listings := make([]forum.SignedListing, len(cards))
	for i, c := range cards {
		listings[i] = forum.SignedListing{
			Listing:   c.Listing.Listing.Clone(),
			Signature: c.Listing.Signature,
		}
	}
	return forum.DirectoryDocument{
		Schema:   forum.DirectorySchemaV1,
		Listings: listings,
	}
}

func validateToken(field, val string) error {
	if val == "" {
		return fmt.Errorf("%s must be non-empty", field)
	}
	if strings.TrimSpace(val) != val {
		return fmt.Errorf("%s must not have leading or trailing whitespace", field)
	}
	if hasControlOrSpace(val) {
		return fmt.Errorf("%s must not contain whitespace or control characters", field)
	}
	return nil
}

func decodeStrictModelCardJSON(raw string) (ModelCard, error) {
	var card ModelCard
	if err := decodeStrictJSON(strings.NewReader(raw), &card); err != nil {
		return ModelCard{}, fmt.Errorf("%w: decode embedded card: %v", ErrInvalidModelCard, err)
	}
	return card, nil
}
