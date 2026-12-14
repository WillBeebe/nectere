package fides

import (
	"errors"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const publicationDomain = "fides/publication/v1"

// Publication is an optional subject endorsement. PublishedAt is publisher
// metadata in Unix seconds. It says nothing about the age of the evidence.
type Publication struct {
	Standing    Standing   `json:"standing"`
	PublishedAt int64      `json:"published_at"`
	Publisher   nex.Public `json:"publisher"`
	Signature   []byte     `json:"signature"`
}

func (p Publication) unsigned() Publication {
	p.Signature = nil
	return p
}

// SignStanding endorses an already computed standing using the subject's key.
// A signature alone is insufficient for verification.
func SignStanding(s Standing, subject nex.Identity, at time.Time) (Publication, error) {
	pub, err := subject.Public()
	if err != nil || pub.ID() != s.SubjectID || s.Schema != Schema || at.Unix() <= 0 {
		return Publication{}, errors.New("fides: invalid publisher, schema or publication time")
	}
	p := Publication{Standing: s, PublishedAt: at.Unix(), Publisher: pub}
	p.Signature = nex.Sign(subject, publicationDomain, p.unsigned())
	return p, nil
}

// VerifyPublication checks both the subject's signature and the underlying evidence.
func VerifyPublication(p Publication, pins Pins, receipts Receipts) error {
	if p.Publisher.ID() != pins.SubjectID || p.PublishedAt <= 0 ||
		nex.Verify(p.Publisher, publicationDomain, p.unsigned(), p.Signature) != nil {
		return errors.New("fides: invalid publication")
	}
	return VerifyStanding(p.Standing, pins, receipts)
}
