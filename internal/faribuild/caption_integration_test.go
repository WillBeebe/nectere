//go:build fari5_integration

package faribuild

import (
	"os"
	"testing"
)

func TestCheckedConversation(t *testing.T) {
	for _, name := range []string{"caption", "timing"} {
		t.Run(name, func(t *testing.T) {
			if err := CheckConversation("../..", os.Getenv("FARI_WIRE"), name); err != nil {
				t.Fatal(err)
			}
		})
	}
}
