package extdata

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}
func TestPipeline(t *testing.T) {
	root := t.TempDir()
	write(t, root, "main.yaml", "version: 1\nname: test\nnodes:\n  - id: child\n    uses: child.yaml\n")
	write(t, root, "child.yaml", "version: 1\nname: child\nnodes:\n  - id: work\n    prompt: hello\n")
	if err := ValidatePipeline(root, "main.yaml"); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"../outside.yaml", "/etc/passwd", "link.yaml", "main.yaml"} {
		if ref == "link.yaml" {
			if err := os.Symlink("child.yaml", filepath.Join(root, ref)); err != nil {
				t.Fatal(err)
			}
		}
		write(t, root, "main.yaml", "version: 1\nname: test\nnodes:\n  - id: child\n    uses: "+ref+"\n")
		if err := ValidatePipeline(root, "main.yaml"); err == nil {
			t.Errorf("accepted %s", ref)
		}
	}
	write(t, root, "main.yaml", "version: 1\nname: test\nnodes: []\n")
	if ValidatePipeline(root, "main.yaml") == nil {
		t.Fatal("accepted invalid pipeline")
	}
}
func TestSkill(t *testing.T) {
	root := t.TempDir()
	entry := "skills/sample/SKILL.md"
	for _, tc := range []struct {
		content string
		ok      bool
	}{{"---\nname: sample\ndescription: useful\n---\nbody\n", true}, {"---\nname: wrong\ndescription: useful\n---\nbody\n", false}, {"---\nname: sample\ndescription: ''\n---\nbody\n", false}, {"---\nname: sample\ndescription: useful\n---\n  \n", false}} {
		write(t, root, entry, tc.content)
		if (ValidateSkill(root, entry) == nil) != tc.ok {
			t.Errorf("unexpected result for %q", tc.content)
		}
	}
}

func TestSkillDescriptionWithIndentedSeparator(t *testing.T) {
	const entry = "skills/sample/SKILL.md"
	const frontmatter = "---\nname: sample\ndescription: |\n  First line\n  ---\n  Last line\n---\n"

	t.Run("empty body", func(t *testing.T) {
		root := t.TempDir()
		write(t, root, entry, frontmatter+"  \n")
		if err := ValidateSkill(root, entry); err == nil {
			t.Fatal("accepted a skill with no Markdown body")
		}
	})

	t.Run("valid body", func(t *testing.T) {
		root := t.TempDir()
		write(t, root, entry, frontmatter+"# Sample skill\n")
		if err := ValidateSkill(root, entry); err != nil {
			t.Fatal(err)
		}
	})
}
