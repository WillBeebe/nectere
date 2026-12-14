package execagents

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nexum/v3/nex"
)

func computeOfflineThresholdPartial(
	secret *custodianSecretHandle,
	snap nex.TwoPhaseThresholdSnapshot,
	createdAt int64,
) (nex.TwoPhaseThresholdPartialDecryption, error) {
	if secret == nil || secret.wiped || secret.shareInt == nil || secret.pkView == nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, errors.New("threshold share unavailable or already wiped")
	}
	pk := secret.pkView.spec.ThresholdPublicKey
	n := new(big.Int).SetBytes(pk.N)
	n2 := new(big.Int).Mul(n, n)
	n2Len := len(n2.Bytes())
	v := new(big.Int).SetBytes(pk.V)
	delta := custodianFactorialBig(pk.Total)
	deltaS := new(big.Int).Mul(delta, secret.shareInt)
	defer wipeCustodianBigInt(deltaS)
	twoDeltaS := new(big.Int).Lsh(deltaS, 1)
	defer wipeCustodianBigInt(twoDeltaS)

	rBits := 2*n.BitLen() + delta.BitLen() + 256 + thresholdShareZKStatSecBits
	rLimit := new(big.Int).Lsh(big.NewInt(1), uint(rBits))
	vKey := pk.VerificationKeys[secret.index-1]

	type decryptSlot struct {
		ctBytes []byte
		c       *big.Int
		ctx     []byte
		res     wirePartialShare
	}

	var slots []decryptSlot
	for _, agg := range snap.Aggregates {
		slots = append(slots,
			decryptSlot{ctBytes: agg.ApproveCountCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, thresholdSlotApproveCountName)},
			decryptSlot{ctBytes: agg.ApproveWeightCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, thresholdSlotApproveWeightName)},
			decryptSlot{ctBytes: agg.DissentCountCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, thresholdSlotDissentCountName)},
			decryptSlot{ctBytes: agg.DissentWeightCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, thresholdSlotDissentWeightName)},
		)
		for _, ra := range agg.RoleAggregates {
			slots = append(slots,
				decryptSlot{ctBytes: ra.ApproveCountCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, "role:"+ra.Role+":count")},
				decryptSlot{ctBytes: ra.ApproveWeightCT, ctx: custodianContextDigest(snap.SpecDigest, secret.authorities, snap.AccordID, snap.FreezeCommitmentDigest, snap.AggregateDigest, agg.OptionID, "role:"+ra.Role+":weight")},
			)
		}
	}
	if len(slots) == 0 {
		return nex.TwoPhaseThresholdPartialDecryption{}, errors.New("snapshot contains zero aggregate slots")
	}

	one := big.NewInt(1)
	for i := range slots {
		ct := slots[i].ctBytes
		if len(ct) == 0 || ct[0] == 0 || len(ct) > n2Len {
			return nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("invalid aggregate ciphertext length at slot %d", i)
		}
		c := new(big.Int).SetBytes(ct)
		if c.Sign() <= 0 || c.Cmp(n2) >= 0 || new(big.Int).GCD(nil, nil, c, n2).Cmp(one) != 0 {
			return nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("aggregate ciphertext not in Z^*_{N^2} at slot %d", i)
		}
		slots[i].c = c
	}

	workers := min(max(1, runtime.GOMAXPROCS(0)), len(slots))
	var next atomic.Int64
	var failOnce sync.Once
	var failErr error
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(slots) {
					return
				}
				sh, err := computeSingleChaumPedersenSlot(
					secret.index, pk.N, pk.V, vKey, n2, v, deltaS, twoDeltaS, rLimit,
					slots[idx].c, slots[idx].ctBytes, slots[idx].ctx,
				)
				if err != nil {
					failOnce.Do(func() { failErr = err })
					return
				}
				slots[idx].res = sh
			}
		}()
	}
	wg.Wait()
	if failErr != nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, failErr
	}

	optShares := make([]wireOptionPartialShare, len(snap.Aggregates))
	pos := 0
	for i, agg := range snap.Aggregates {
		os := wireOptionPartialShare{
			OptionID:           agg.OptionID,
			ApproveCountShare:  slots[pos].res,
			ApproveWeightShare: slots[pos+1].res,
			DissentCountShare:  slots[pos+2].res,
			DissentWeightShare: slots[pos+3].res,
		}
		pos += 4
		if len(agg.RoleAggregates) > 0 {
			os.RoleShares = make([]wireRolePartialShare, len(agg.RoleAggregates))
			for j, ra := range agg.RoleAggregates {
				os.RoleShares[j] = wireRolePartialShare{
					Role:               ra.Role,
					ApproveCountShare:  slots[pos].res,
					ApproveWeightShare: slots[pos+1].res,
				}
				pos += 2
			}
		}
		optShares[i] = os
	}

	signBody := wirePartialDecryption{
		AccordID:               snap.AccordID,
		SpecDigest:             snap.SpecDigest,
		FreezeCommitmentDigest: snap.FreezeCommitmentDigest,
		AggregateDigest:        snap.AggregateDigest,
		AuthorityIndex:         secret.index,
		AuthorityActor:         secret.actor,
		CreatedAt:              createdAt,
		Options:                optShares,
	}
	rawPayload, err := json.Marshal(signBody)
	if err != nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, err
	}
	sum := sha256.Sum256(rawPayload)
	msg := make([]byte, 0, len(twoPhaseThresholdPartialSignDom)+len(sum))
	msg = append(msg, twoPhaseThresholdPartialSignDom...)
	msg = append(msg, sum[:]...)
	signBody.Signature = ed25519.Sign(secret.identity.Signing, msg)

	fullRaw, err := json.Marshal(signBody)
	if err != nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, err
	}
	var out nex.TwoPhaseThresholdPartialDecryption
	if err := json.Unmarshal(fullRaw, &out); err != nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("decode signed partial decryption: %w", err)
	}
	return out, nil
}

type wireChaumPedersenProof struct {
	A []byte `json:"a"`
	B []byte `json:"b"`
	Z []byte `json:"z"`
}

type wirePartialShare struct {
	Index             int                    `json:"index"`
	PartialCiphertext []byte                 `json:"partial_ciphertext"`
	Proof             wireChaumPedersenProof `json:"proof"`
}

type wireRolePartialShare struct {
	Role               string           `json:"role"`
	ApproveCountShare  wirePartialShare `json:"approve_count_share"`
	ApproveWeightShare wirePartialShare `json:"approve_weight_share"`
}

type wireOptionPartialShare struct {
	OptionID           string                 `json:"option_id"`
	ApproveCountShare  wirePartialShare       `json:"approve_count_share"`
	ApproveWeightShare wirePartialShare       `json:"approve_weight_share"`
	DissentCountShare  wirePartialShare       `json:"dissent_count_share"`
	DissentWeightShare wirePartialShare       `json:"dissent_weight_share"`
	RoleShares         []wireRolePartialShare `json:"role_shares,omitempty"`
}

type wirePartialDecryption struct {
	AccordID               string                   `json:"accord_id"`
	SpecDigest             string                   `json:"spec_digest"`
	FreezeCommitmentDigest string                   `json:"freeze_commitment_digest"`
	AggregateDigest        string                   `json:"aggregate_digest"`
	AuthorityIndex         int                      `json:"authority_index"`
	AuthorityActor         string                   `json:"authority_actor"`
	CreatedAt              int64                    `json:"created_at"`
	Options                []wireOptionPartialShare `json:"options"`
	Signature              []byte                   `json:"signature,omitempty"`
}

func computeSingleChaumPedersenSlot(
	index int,
	nBytes, vBytes, viBytes []byte,
	n2, v, deltaS, twoDeltaS, rLimit, c *big.Int,
	ctBytes, contextDigest []byte,
) (wirePartialShare, error) {
	var r *big.Int
	for {
		cand, err := rand.Int(rand.Reader, rLimit)
		if err != nil {
			return wirePartialShare{}, err
		}
		if cand.Sign() > 0 {
			r = cand
			break
		}
	}
	defer wipeCustodianBigInt(r)

	c2 := new(big.Int).Mul(c, c)
	c2.Mod(c2, n2)
	c4 := new(big.Int).Mul(c2, c2)
	c4.Mod(c4, n2)

	ciBytes := new(big.Int).Exp(c, twoDeltaS, n2).Bytes()
	aBytes := new(big.Int).Exp(c4, r, n2).Bytes()
	bBytes := new(big.Int).Exp(v, r, n2).Bytes()

	e := custodianShareChallenge(index, nBytes, vBytes, viBytes, ctBytes, ciBytes, aBytes, bBytes, contextDigest)
	z := new(big.Int).Mul(e, deltaS)
	z.Add(z, r)
	zBytes := z.Bytes()
	wipeCustodianBigInt(z)

	return wirePartialShare{
		Index:             index,
		PartialCiphertext: ciBytes,
		Proof: wireChaumPedersenProof{
			A: aBytes,
			B: bBytes,
			Z: zBytes,
		},
	}, nil
}

func custodianShareChallenge(index int, nBytes, vBytes, viBytes, cBytes, ciBytes, aBytes, bBytes, contextDigest []byte) *big.Int {
	h := sha256.New()
	h.Write([]byte(thresholdShareProofDomain))
	var idxBuf [4]byte
	binary.BigEndian.PutUint32(idxBuf[:], uint32(index))
	h.Write(idxBuf[:])
	writeCustodianLenField(h, nBytes)
	writeCustodianLenField(h, vBytes)
	writeCustodianLenField(h, viBytes)
	writeCustodianLenField(h, cBytes)
	writeCustodianLenField(h, ciBytes)
	writeCustodianLenField(h, aBytes)
	writeCustodianLenField(h, bBytes)
	writeCustodianLenField(h, contextDigest)
	e := new(big.Int).SetBytes(h.Sum(nil))
	if e.Sign() == 0 {
		e.SetInt64(1)
	}
	return e
}

func custodianContextDigest(specDigestHex string, roster []nex.ThresholdAuthority, accordID, freezeDigest, aggDigest, optionID, slot string) []byte {
	h := sha256.New()
	_, _ = h.Write([]byte(twoPhaseThresholdPartialCtxDom))
	writeCustodianLenField(h, []byte(specDigestHex))
	writeCustodianUint64(h, uint64(len(roster)))
	for _, a := range roster {
		writeCustodianUint64(h, uint64(a.Index))
		writeCustodianLenField(h, []byte(a.Actor))
		writeCustodianLenField(h, a.Public.Signing)
		writeCustodianLenField(h, a.Public.Encryption)
	}
	writeCustodianLenField(h, []byte(accordID))
	writeCustodianLenField(h, []byte(freezeDigest))
	writeCustodianLenField(h, []byte(aggDigest))
	writeCustodianLenField(h, []byte(optionID))
	writeCustodianLenField(h, []byte(slot))
	return h.Sum(nil)
}

func computeCustodianAggregateDigest(snap nex.TwoPhaseThresholdSnapshot) string {
	h := sha256.New()
	_, _ = h.Write([]byte(twoPhaseThresholdAggHashDom))
	writeCustodianLenField(h, []byte(snap.AccordID))
	writeCustodianLenField(h, []byte(snap.SpecDigest))
	writeCustodianLenField(h, []byte(snap.FreezeCommitmentDigest))
	var meta [24]byte
	binary.BigEndian.PutUint64(meta[0:8], snap.ParticipatingCount)
	binary.BigEndian.PutUint64(meta[8:16], snap.ParticipatingWeight)
	binary.BigEndian.PutUint64(meta[16:24], uint64(len(snap.Aggregates)))
	_, _ = h.Write(meta[:])
	for _, agg := range snap.Aggregates {
		writeCustodianLenField(h, []byte(agg.OptionID))
		writeCustodianLenField(h, agg.ApproveCountCT)
		writeCustodianLenField(h, agg.ApproveWeightCT)
		writeCustodianLenField(h, agg.DissentCountCT)
		writeCustodianLenField(h, agg.DissentWeightCT)
		var rLen [8]byte
		binary.BigEndian.PutUint64(rLen[:], uint64(len(agg.RoleAggregates)))
		_, _ = h.Write(rLen[:])
		for _, ra := range agg.RoleAggregates {
			writeCustodianLenField(h, []byte(ra.Role))
			writeCustodianLenField(h, ra.ApproveCountCT)
			writeCustodianLenField(h, ra.ApproveWeightCT)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeCustodianLenField(h io.Writer, b []byte) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(b)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(b)
}

func writeCustodianUint64(h io.Writer, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}

func custodianFactorialBig(n int) *big.Int {
	out := big.NewInt(1)
	for i := 2; i <= n; i++ {
		out.Mul(out, big.NewInt(int64(i)))
	}
	return out
}
