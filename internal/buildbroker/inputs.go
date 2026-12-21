package buildbroker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
)

func canonicalRootKey(p string) string {
	clean := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	return clean
}

func discoverAndHashSiblingModules(
	ctx context.Context,
	wsDir string,
	goworkEnv string,
	explicitSiblings []string,
) (roots []InputRootDigest, ok bool, reason string, activeModDirs []string) {
	ok = true
	fail := func(r string) {
		ok = false
		if reason == "" {
			reason = r
		}
	}

	wsCanon := canonicalRootKey(wsDir)
	seenModules := map[string]bool{wsCanon: true}
	var queue []string

	enqueue := func(raw string, baseDir string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if strings.IndexByte(trimmed, 0) >= 0 {
			roots = append(roots, InputRootDigest{
				Kind:  "sibling_module",
				Path:  filepath.ToSlash(trimmed),
				Error: "NUL byte in sibling path",
			})
			fail("invalid sibling module path")
			return
		}
		abs := trimmed
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(baseDir, abs)
		}
		abs = filepath.Clean(abs)
		queue = append(queue, abs)
	}

	for _, sib := range explicitSiblings {
		enqueue(sib, wsDir)
	}

	// Discover go.work if GOWORK != "off".
	goworkTrimmed := strings.TrimSpace(goworkEnv)
	if goworkTrimmed != "off" {
		var goWorkPath string
		if goworkTrimmed != "" && goworkTrimmed != "auto" {
			p := goworkTrimmed
			if !filepath.IsAbs(p) {
				p = filepath.Join(wsDir, p)
			}
			goWorkPath = filepath.Clean(p)
		} else {
			goWorkPath = findGoWorkUpward(wsDir)
		}
		if goWorkPath != "" {
			gwDigest, useDirs, repDirs, gwOK, gwReason := inspectGoWorkFile(wsDir, goWorkPath)
			roots = append(roots, gwDigest)
			if !gwOK {
				fail(gwReason)
			} else {
				activeDir := filepath.Dir(goWorkPath)
				for _, u := range useDirs {
					enqueue(u, activeDir)
				}
				for _, r := range repDirs {
					enqueue(r, activeDir)
				}
			}
		}
	}

	// Inspect workspace go.mod for local replacements.
	if modReplaces, modOK, modReason := inspectGoModLocalReplaces(wsDir); !modOK {
		roots = append(roots, InputRootDigest{
			Kind:     "go_mod",
			Path:     "go.mod",
			Present:  true,
			Readable: false,
			Error:    modReason,
		})
		fail(modReason)
	} else {
		for _, r := range modReplaces {
			enqueue(r, wsDir)
		}
	}

	for i := 0; i < len(queue); i++ {
		cand := queue[i]
		candCanon := canonicalRootKey(cand)
		if seenModules[candCanon] {
			continue
		}
		seenModules[candCanon] = true

		info, statErr := os.Stat(cand)
		if statErr != nil || !info.IsDir() {
			errMsg := "not a directory"
			present := statErr == nil
			if statErr != nil {
				errMsg = statErr.Error()
				present = !errors.Is(statErr, os.ErrNotExist)
			}
			roots = append(roots, InputRootDigest{
				Kind:     "sibling_module",
				Path:     filepath.ToSlash(cand),
				Present:  present,
				Readable: false,
				Error:    errMsg,
			})
			fail("missing or unreadable sibling module root: " + cand)
			continue
		}

		_, sibTree, sibUnreadable, treeErr := ComputeWorkspaceTreeDigest(ctx, cand)
		if treeErr != nil || len(sibUnreadable) > 0 {
			errMsg := ""
			if treeErr != nil {
				errMsg = treeErr.Error()
			} else {
				errMsg = "unreadable file: " + sibUnreadable[0]
			}
			roots = append(roots, InputRootDigest{
				Kind:     "sibling_module",
				Path:     filepath.ToSlash(cand),
				SHA256:   sibTree,
				Present:  true,
				Readable: false,
				Error:    errMsg,
			})
			fail("unreadable sibling module input: " + errMsg)
			continue
		}

		roots = append(roots, InputRootDigest{
			Kind:     "sibling_module",
			Path:     filepath.ToSlash(cand),
			SHA256:   sibTree,
			Present:  true,
			Readable: true,
		})
		activeModDirs = append(activeModDirs, cand)

		if subReplaces, subOK, subReason := inspectGoModLocalReplaces(cand); !subOK {
			roots = append(roots, InputRootDigest{
				Kind:     "go_mod",
				Path:     filepath.ToSlash(filepath.Join(cand, "go.mod")),
				Present:  true,
				Readable: false,
				Error:    subReason,
			})
			fail(subReason)
		} else {
			for _, r := range subReplaces {
				enqueue(r, cand)
			}
		}
	}

	return roots, ok, reason, activeModDirs
}

func findGoWorkUpward(startDir string) string {
	cur := filepath.Clean(startDir)
	for {
		cand := filepath.Join(cur, "go.work")
		if info, err := os.Lstat(cand); err == nil && !info.IsDir() {
			return cand
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		cur = parent
	}
}

func inspectGoWorkFile(wsDir, goWorkPath string) (digest InputRootDigest, useDirs []string, replaceDirs []string, ok bool, reason string) {
	digest = InputRootDigest{
		Kind: "go_work",
		Path: filepath.ToSlash(goWorkPath),
	}
	if rel, err := filepath.Rel(wsDir, goWorkPath); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		if err := ensureInsideWorkspace(wsDir, goWorkPath); err != nil {
			digest.Present = true
			digest.Readable = false
			digest.Error = err.Error()
			return digest, nil, nil, false, "go.work symlink escapes workspace"
		}
	}
	raw, err := os.ReadFile(goWorkPath)
	if err != nil {
		digest.Present = !errors.Is(err, os.ErrNotExist)
		digest.Readable = false
		digest.Error = err.Error()
		return digest, nil, nil, false, fmt.Sprintf("read go.work %q: %v", goWorkPath, err)
	}
	sum := sha256.Sum256(raw)
	digest.SHA256 = hex.EncodeToString(sum[:])
	digest.Present = true
	digest.Readable = true

	useDirs, replaceDirs = parseGoWorkDirectives(string(raw))
	return digest, useDirs, replaceDirs, true, ""
}

func inspectGoModLocalReplaces(modDir string) (localReplaces []string, ok bool, reason string) {
	goModPath := filepath.Join(modDir, "go.mod")
	if _, err := os.Lstat(goModPath); errors.Is(err, os.ErrNotExist) {
		return nil, true, ""
	} else if err != nil {
		return nil, false, fmt.Sprintf("stat go.mod in %q: %v", modDir, err)
	}
	if err := ensureInsideWorkspace(modDir, goModPath); err != nil {
		return nil, false, fmt.Sprintf("go.mod in %q escapes module root: %v", modDir, err)
	}
	raw, err := os.ReadFile(goModPath)
	if err != nil {
		return nil, false, fmt.Sprintf("read go.mod in %q: %v", modDir, err)
	}
	return parseGoModLocalReplaces(string(raw)), true, ""
}

func stripGoModComment(line string) string {
	var quote byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			} else if quote == '"' && c == '\\' && i+1 < len(line) {
				i++
			}
			continue
		}
		if c == '"' || c == '`' {
			quote = c
			continue
		}
		if c == '/' && i+1 < len(line) && line[i+1] == '/' {
			return line[:i]
		}
	}
	return line
}

func scanGoModTokens(line string) []string {
	cleaned := strings.TrimSpace(stripGoModComment(line))
	if cleaned == "" {
		return nil
	}
	var toks []string
	var cur strings.Builder
	var quote byte
	inTok := false
	flush := func() {
		if inTok {
			toks = append(toks, cur.String())
			cur.Reset()
			inTok = false
		}
	}
	for i := 0; i < len(cleaned); i++ {
		c := cleaned[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(cleaned) {
				i++
				cur.WriteByte(cleaned[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case ' ', '\t', '\r', '\n':
			flush()
		case '(', ')':
			flush()
			toks = append(toks, string(c))
		case '"', '`':
			quote = c
			inTok = true
		default:
			inTok = true
			cur.WriteByte(c)
		}
	}
	flush()
	return toks
}

func parseReplaceLineTokens(toks []string) string {
	arrow := slices.Index(toks, "=>")
	if arrow < 0 {
		return ""
	}
	rhs := toks[arrow+1:]
	if len(rhs) == 1 {
		return rhs[0]
	}
	return ""
}

func parseGoModLocalReplaces(src string) []string {
	var out []string
	inReplaceBlock := false
	for _, line := range strings.Split(src, "\n") {
		toks := scanGoModTokens(line)
		if len(toks) == 0 {
			continue
		}
		if inReplaceBlock {
			if toks[0] == ")" {
				inReplaceBlock = false
				continue
			}
			if target := parseReplaceLineTokens(toks); target != "" {
				out = append(out, target)
			}
			continue
		}
		if toks[0] == "replace" {
			if len(toks) >= 2 && toks[1] == "(" {
				inReplaceBlock = true
				continue
			}
			if target := parseReplaceLineTokens(toks[1:]); target != "" {
				out = append(out, target)
			}
		}
	}
	return out
}

func parseGoWorkDirectives(src string) (useDirs []string, replaceDirs []string) {
	inBlock := ""
	for _, line := range strings.Split(src, "\n") {
		toks := scanGoModTokens(line)
		if len(toks) == 0 {
			continue
		}
		if inBlock != "" {
			if toks[0] == ")" {
				inBlock = ""
				continue
			}
			switch inBlock {
			case "use":
				useDirs = append(useDirs, toks[0])
			case "replace":
				if target := parseReplaceLineTokens(toks); target != "" {
					replaceDirs = append(replaceDirs, target)
				}
			}
			continue
		}
		switch toks[0] {
		case "use":
			if len(toks) >= 2 && toks[1] == "(" {
				inBlock = "use"
			} else if len(toks) >= 2 {
				useDirs = append(useDirs, toks[1])
			}
		case "replace":
			if len(toks) >= 2 && toks[1] == "(" {
				inBlock = "replace"
			} else if target := parseReplaceLineTokens(toks[1:]); target != "" {
				replaceDirs = append(replaceDirs, target)
			}
		}
	}
	return useDirs, replaceDirs
}

func collectExplicitInputs(
	wsDir string,
	siblingRoots []string,
	kind string,
	specs []string,
) (out []InputRootDigest, ok bool, reason string, err error) {
	ok = true
	fail := func(r string) {
		ok = false
		if reason == "" {
			reason = r
		}
	}
	allowedRoots := append([]string{wsDir}, siblingRoots...)

	resolveAllowedRoot := func(raw string) (string, string, error) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return "", "", fmt.Errorf("%w: empty %s input path", ErrPathTraversal, kind)
		}
		if strings.IndexByte(trimmed, 0) >= 0 {
			return "", "", fmt.Errorf("%w: NUL byte in %s input path", ErrPathTraversal, kind)
		}
		if hasDotDotSegment(trimmed) {
			return "", "", fmt.Errorf("%w: traversal segment '..' rejected in %s input %q", ErrPathTraversal, kind, raw)
		}
		cand := trimmed
		if !filepath.IsAbs(cand) {
			cand = filepath.Join(wsDir, cand)
		}
		cand = filepath.Clean(cand)
		for _, r := range allowedRoots {
			if ensureInsideWorkspace(r, cand) == nil {
				return r, cand, nil
			}
		}
		return "", "", fmt.Errorf("%w: %s input %q escapes workspace and sibling roots", ErrPathTraversal, kind, raw)
	}

	seen := make(map[string]struct{})
	for _, spec := range specs {
		root, absPattern, pathErr := resolveAllowedRoot(spec)
		if pathErr != nil {
			return nil, false, "", pathErr
		}
		isGlob := strings.ContainsAny(absPattern, "*?[")
		var targets []string
		if isGlob {
			matches, gErr := filepath.Glob(absPattern)
			if gErr != nil || len(matches) == 0 {
				out = append(out, InputRootDigest{
					Kind:     kind,
					Path:     filepath.ToSlash(spec),
					Present:  false,
					Readable: false,
					Error:    "missing or unmatched glob input",
				})
				fail("missing " + kind + " input: " + spec)
				continue
			}
			sort.Strings(matches)
			targets = matches
		} else {
			targets = []string{absPattern}
		}

		for _, target := range targets {
			if ensureInsideWorkspace(root, target) != nil {
				out = append(out, InputRootDigest{
					Kind:     kind,
					Path:     filepath.ToSlash(spec),
					Present:  true,
					Readable: false,
					Error:    "input symlink escapes root",
				})
				fail("escaping " + kind + " input: " + spec)
				continue
			}
			disp := filepath.ToSlash(target)
			if rel, rErr := filepath.Rel(wsDir, target); rErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				disp = filepath.ToSlash(rel)
			}
			if _, dup := seen[disp]; dup {
				continue
			}
			seen[disp] = struct{}{}

			dig := hashSingleInputTarget(kind, disp, target)
			out = append(out, dig)
			if !dig.Present || !dig.Readable {
				fail(fmt.Sprintf("unreadable or missing %s input %q: %s", kind, disp, dig.Error))
			}
		}
	}
	return out, ok, reason, nil
}

func hashSingleInputTarget(kind, dispPath, absPath string) InputRootDigest {
	info, err := os.Lstat(absPath)
	if err != nil {
		return InputRootDigest{
			Kind:     kind,
			Path:     dispPath,
			Present:  !errors.Is(err, os.ErrNotExist),
			Readable: false,
			Error:    err.Error(),
		}
	}
	if info.Mode()&os.ModeSymlink != 0 {
		resolved, rErr := filepath.EvalSymlinks(absPath)
		if rErr != nil {
			return InputRootDigest{
				Kind:     kind,
				Path:     dispPath,
				Present:  true,
				Readable: false,
				Error:    rErr.Error(),
			}
		}
		absPath = resolved
		info, err = os.Stat(absPath)
		if err != nil {
			return InputRootDigest{
				Kind:     kind,
				Path:     dispPath,
				Present:  !errors.Is(err, os.ErrNotExist),
				Readable: false,
				Error:    err.Error(),
			}
		}
	}
	if info.IsDir() {
		sha, unreadable, walkErr := hashDirectoryTree(absPath, false)
		if walkErr != nil || len(unreadable) > 0 {
			errMsg := ""
			if walkErr != nil {
				errMsg = walkErr.Error()
			} else {
				errMsg = unreadable[0]
			}
			return InputRootDigest{
				Kind:     kind,
				Path:     dispPath,
				SHA256:   sha,
				Present:  true,
				Readable: false,
				Error:    errMsg,
			}
		}
		return InputRootDigest{
			Kind:     kind,
			Path:     dispPath,
			SHA256:   sha,
			Present:  true,
			Readable: true,
		}
	}
	data, rErr := os.ReadFile(absPath)
	if rErr != nil {
		return InputRootDigest{
			Kind:     kind,
			Path:     dispPath,
			Present:  true,
			Readable: false,
			Error:    rErr.Error(),
		}
	}
	sum := sha256.Sum256(data)
	return InputRootDigest{
		Kind:     kind,
		Path:     dispPath,
		SHA256:   hex.EncodeToString(sum[:]),
		Present:  true,
		Readable: true,
	}
}

func discoverAndHashGoEmbedInputs(wsDir string, siblingRoots []string) (out []InputRootDigest, ok bool, reason string) {
	ok = true
	fail := func(r string) {
		ok = false
		if reason == "" {
			reason = r
		}
	}
	seenTargets := make(map[string]struct{})
	scanRoots := append([]string{wsDir}, siblingRoots...)

	for _, modRoot := range scanRoots {
		_ = filepath.WalkDir(modRoot, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				fail("walk error inspecting go:embed: " + walkErr.Error())
				if d != nil && d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				name := d.Name()
				if p != modRoot && (name == ".git" || name == "node_modules") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			if ensureInsideWorkspace(modRoot, p) != nil {
				fail("escaping .go symlink: " + p)
				return nil
			}
			src, rErr := os.ReadFile(p)
			if rErr != nil {
				fail("unreadable go source: " + p)
				return nil
			}
			if !bytes.Contains(src, []byte("//go:embed")) {
				return nil
			}
			patterns := parseGoEmbedPatterns(p, src)
			if len(patterns) == 0 {
				return nil
			}
			pkgDir := filepath.Dir(p)
			for _, rawPat := range patterns {
				allPrefix := strings.HasPrefix(rawPat, "all:")
				pat := strings.TrimPrefix(rawPat, "all:")
				if pat == "" || filepath.IsAbs(pat) || hasDotDotSegment(pat) {
					out = append(out, InputRootDigest{
						Kind:     "embedded",
						Path:     filepath.ToSlash(rawPat),
						Present:  false,
						Readable: false,
						Error:    "invalid go:embed pattern",
					})
					fail("invalid go:embed pattern: " + rawPat)
					continue
				}
				absPat := filepath.Join(pkgDir, filepath.FromSlash(pat))
				var matches []string
				if strings.ContainsAny(pat, "*?[") {
					m, gErr := filepath.Glob(absPat)
					if gErr == nil {
						matches = m
					}
				} else if _, stErr := os.Lstat(absPat); stErr == nil {
					matches = []string{absPat}
				}
				if len(matches) == 0 {
					disp := displayEmbedPath(wsDir, filepath.Join(pkgDir, filepath.FromSlash(pat)))
					out = append(out, InputRootDigest{
						Kind:     "embedded",
						Path:     disp,
						Present:  false,
						Readable: false,
						Error:    "missing go:embed target",
					})
					fail("missing go:embed target: " + disp)
					continue
				}
				sort.Strings(matches)
				matchedFiles := 0
				for _, mPath := range matches {
					if ensureInsideWorkspace(modRoot, mPath) != nil {
						disp := displayEmbedPath(wsDir, mPath)
						out = append(out, InputRootDigest{
							Kind:     "embedded",
							Path:     disp,
							Present:  true,
							Readable: false,
							Error:    "go:embed target escapes module root",
						})
						fail("escaping go:embed target: " + disp)
						continue
					}
					info, lErr := os.Lstat(mPath)
					if lErr != nil {
						disp := displayEmbedPath(wsDir, mPath)
						out = append(out, InputRootDigest{
							Kind:     "embedded",
							Path:     disp,
							Present:  false,
							Readable: false,
							Error:    lErr.Error(),
						})
						fail("missing go:embed target: " + disp)
						continue
					}
					if info.IsDir() {
						dirMatched := 0
						_ = filepath.WalkDir(mPath, func(sub string, sd fs.DirEntry, sErr error) error {
							if sErr != nil {
								disp := displayEmbedPath(wsDir, sub)
								out = append(out, InputRootDigest{
									Kind:     "embedded",
									Path:     disp,
									Present:  true,
									Readable: false,
									Error:    sErr.Error(),
								})
								fail("unreadable go:embed dir: " + disp)
								if sd != nil && sd.IsDir() {
									return filepath.SkipDir
								}
								return nil
							}
							if sub != mPath {
								base := sd.Name()
								if base == ".git" || base == "node_modules" || (!allPrefix && (strings.HasPrefix(base, ".") || strings.HasPrefix(base, "_"))) {
									if sd.IsDir() {
										return filepath.SkipDir
									}
									return nil
								}
							}
							if sd.IsDir() {
								return nil
							}
							dirMatched++
							matchedFiles++
							disp := displayEmbedPath(wsDir, sub)
							if _, dup := seenTargets[disp]; dup {
								return nil
							}
							seenTargets[disp] = struct{}{}
							dig := hashSingleInputTarget("embedded", disp, sub)
							out = append(out, dig)
							if !dig.Present || !dig.Readable {
								fail("unreadable go:embed input: " + disp)
							}
							return nil
						})
						if dirMatched == 0 {
							disp := displayEmbedPath(wsDir, mPath)
							out = append(out, InputRootDigest{
								Kind:     "embedded",
								Path:     disp,
								Present:  false,
								Readable: false,
								Error:    "go:embed directory contains no embeddable files",
							})
							fail("empty go:embed directory: " + disp)
						}
						continue
					}
					matchedFiles++
					disp := displayEmbedPath(wsDir, mPath)
					if _, dup := seenTargets[disp]; dup {
						continue
					}
					seenTargets[disp] = struct{}{}
					dig := hashSingleInputTarget("embedded", disp, mPath)
					out = append(out, dig)
					if !dig.Present || !dig.Readable {
						fail("unreadable go:embed input: " + disp)
					}
				}
				if matchedFiles == 0 {
					disp := displayEmbedPath(wsDir, absPat)
					fail("missing go:embed files for " + disp)
				}
			}
			return nil
		})
	}
	return out, ok, reason
}

func displayEmbedPath(wsDir, absPath string) string {
	if rel, err := filepath.Rel(wsDir, absPath); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return filepath.ToSlash(rel)
	}
	return filepath.ToSlash(absPath)
}

func parseGoEmbedPatterns(filename string, src []byte) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, parser.ParseComments)
	if err != nil {
		return nil
	}
	importsEmbed := false
	for _, imp := range file.Imports {
		if imp.Path != nil && imp.Path.Value == `"embed"` {
			importsEmbed = true
			break
		}
	}
	if !importsEmbed {
		return nil
	}

	var patterns []string
	collectFromCG := func(cg *ast.CommentGroup) {
		if cg == nil {
			return
		}
		for _, c := range cg.List {
			text := c.Text
			if !strings.HasPrefix(text, "//go:embed") {
				continue
			}
			rest := strings.TrimSpace(strings.TrimPrefix(text, "//go:embed"))
			if rest != "" {
				if toks, tErr := splitGoEmbedTokens(rest); tErr == nil {
					patterns = append(patterns, toks...)
				}
			}
		}
	}

	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		collectFromCG(gd.Doc)
		for _, spec := range gd.Specs {
			if vs, ok := spec.(*ast.ValueSpec); ok {
				collectFromCG(vs.Doc)
			}
		}
	}
	return patterns
}

func splitGoEmbedTokens(raw string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	var quote byte
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(raw) {
				i++
				cur.WriteByte(raw[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case ' ', '\t', '\r', '\n':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '"', '`':
			quote = c
			inToken = true
		default:
			inToken = true
			cur.WriteByte(c)
		}
	}
	if quote != 0 {
		return nil, errors.New("unclosed quote in go:embed")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}
