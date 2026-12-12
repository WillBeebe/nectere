// Package model defines transport-independent lsclient records.
package model

type AskQuestionOption struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

type AskQuestionEntry struct {
	Question          string              `json:"question"`
	Options           []AskQuestionOption `json:"options,omitempty"`
	IsMultiSelect     bool                `json:"isMultiSelect,omitempty"`
	SelectedOptionIDs []string            `json:"selectedOptionIds,omitempty"`
	WriteInResponse   string              `json:"writeInResponse,omitempty"`
	Skipped           bool                `json:"skipped,omitempty"`
}
