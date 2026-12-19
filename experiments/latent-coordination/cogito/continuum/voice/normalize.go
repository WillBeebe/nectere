package voice

import "strings"

var compounds = strings.NewReplacer(" back pack ", " backpack ", " suit case ", " suitcase ", " note book ", " notebook ", " lap top ", " laptop ", " pass port ", " passport ", " key chain ", " keychain ", " book shelf ", " bookshelf ", " head phones ", " headphones ")

// Normalize matches common split nouns in lowercase speech. The interface keeps
// the raw recognition for review. Do not approximate proper names.
func Normalize(text string) string {
	if strings.ToLower(text) != text {
		return text
	}
	return strings.TrimSpace(compounds.Replace(" " + text + " "))
}
