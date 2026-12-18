package decisions

import (
	"bytes"
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	maxFariCandidateFileBytes = 256 * 1024 // 256 KiB
	maxFariCandidateParams    = 12
	minFariCandidateBranches  = 4
	minFariCandidateScore     = 60
)

// ScanGoFileForFariCandidates statically analyzes Go source bytes using pure
// go/ast inspection (no disk I/O) and returns candidate pure decision functions
// suitable for migration to Fari 2 programs, sorted by Score descending.
//
// Files matching *_test.go or *_gen.go, files carrying a "Code generated"
// header, and files exceeding 256 KiB are skipped cleanly with an empty slice.
// Only candidates scoring >= 60 (on a 0..100 scale) are returned.
func ScanGoFileForFariCandidates(relPath string, src []byte) ([]FariCandidate, error) {
	out := []FariCandidate{}
	cleanPath := filepath.ToSlash(strings.TrimSpace(relPath))
	if len(src) == 0 || len(src) > maxFariCandidateFileBytes {
		return out, nil
	}
	lowerPath := strings.ToLower(cleanPath)
	if cleanPath != "" {
		if !strings.HasSuffix(lowerPath, ".go") ||
			strings.HasSuffix(lowerPath, "_test.go") ||
			strings.HasSuffix(lowerPath, "_gen.go") {
			return out, nil
		}
	}
	if hasGeneratedFileHeader(src) {
		return out, nil
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, cleanPath, src, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("decisions: parse %q for fari candidates: %w", cleanPath, err)
	}
	for _, cg := range file.Comments {
		if cg.Pos() < file.Package && strings.Contains(cg.Text(), "Code generated") {
			return out, nil
		}
	}

	impureAliases, timeAliases, fmtAliases, impureDotImport := collectFileImportInfo(file)
	if impureDotImport {
		return out, nil
	}

	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		cand, ok := analyzeFariCandidateFunc(fset, cleanPath, fn, impureAliases, timeAliases, fmtAliases)
		if ok && cand.Score >= minFariCandidateScore {
			out = append(out, cand)
		}
	}

	slices.SortFunc(out, func(a, b FariCandidate) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		if c := cmp.Compare(b.BranchCount, a.BranchCount); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Line, b.Line); c != 0 {
			return c
		}
		return cmp.Compare(a.FuncName, b.FuncName)
	})
	return out, nil
}

// hasGeneratedFileHeader inspects comment lines preceding the package clause
// for the standard Go "Code generated" marker without matching code literals.
func hasGeneratedFileHeader(src []byte) bool {
	head := src
	if len(head) > 4096 {
		head = head[:4096]
	}
	for _, rawLine := range bytes.Split(head, []byte{'\n'}) {
		line := strings.TrimSpace(string(rawLine))
		if strings.HasPrefix(line, "package ") {
			break
		}
		if (strings.HasPrefix(line, "//") || strings.HasPrefix(line, "/*") || strings.HasPrefix(line, "*")) &&
			strings.Contains(line, "Code generated") {
			return true
		}
	}
	return false
}

func collectFileImportInfo(file *ast.File) (impureAliases, timeAliases, fmtAliases map[string]bool, impureDot bool) {
	impureAliases = map[string]bool{}
	timeAliases = map[string]bool{}
	fmtAliases = map[string]bool{}
	for _, imp := range file.Imports {
		importPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		alias := defaultImportAlias(importPath)
		if imp.Name != nil {
			switch imp.Name.Name {
			case "_":
				continue
			case ".":
				if isImpureImportPath(importPath) {
					impureDot = true
				}
				continue
			default:
				alias = imp.Name.Name
			}
		}
		if isImpureImportPath(importPath) {
			impureAliases[alias] = true
		}
		if importPath == "time" {
			timeAliases[alias] = true
		}
		if importPath == "fmt" {
			fmtAliases[alias] = true
		}
	}
	return impureAliases, timeAliases, fmtAliases, impureDot
}

func defaultImportAlias(importPath string) string {
	base := path.Base(importPath)
	if len(base) >= 2 && base[0] == 'v' {
		allDigits := true
		for i := 1; i < len(base); i++ {
			if base[i] < '0' || base[i] > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			parent := path.Base(path.Dir(importPath))
			if parent != "." && parent != "/" && parent != "" {
				return parent
			}
		}
	}
	return base
}

func isImpureImportPath(p string) bool {
	p = strings.TrimSpace(p)
	switch p {
	case "context", "io", "os", "net", "database/sql", "sync", "syscall", "runtime", "plugin", "log":
		return true
	}
	for _, prefix := range []string{
		"io/", "os/", "net/", "database/sql/", "sync/", "syscall/", "runtime/", "log/",
	} {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func isImpureTimeSelector(sel string) bool {
	switch sel {
	case "Now", "Since", "Until", "Sleep", "After", "AfterFunc", "NewTimer", "NewTicker", "Tick":
		return true
	}
	return false
}

func isImpureFmtSelector(sel string) bool {
	switch sel {
	case "Print", "Printf", "Println", "Fprint", "Fprintf", "Fprintln",
		"Scan", "Scanf", "Scanln", "Fscan", "Fscanf", "Fscanln":
		return true
	}
	return false
}

func isImpureMethodName(sel string) bool {
	switch sel {
	case "Lock", "Unlock", "RLock", "RUnlock", "TryLock", "TryRLock",
		"Exec", "ExecContext", "Query", "QueryContext", "QueryRow", "QueryRowContext",
		"Begin", "BeginTx", "PrepareContext",
		"ReadFile", "WriteFile", "OpenFile", "MkdirAll", "RemoveAll", "ListenAndServe":
		return true
	}
	return false
}

func isScalarBuiltinType(name string) bool {
	switch name {
	case "bool", "string", "byte", "rune",
		"int", "int8", "int16", "int32", "int64",
		"uint", "uint8", "uint16", "uint32", "uint64", "uintptr",
		"float32", "float64":
		return true
	}
	return false
}

func isDisallowedTypeIdent(name string) bool {
	switch name {
	case "any", "error", "comparable", "Context", "Mutex", "RWMutex", "WaitGroup", "Once", "Pool", "Cond",
		"Reader", "Writer", "Closer", "ReadCloser", "WriteCloser", "ReadWriter", "ReadWriteCloser",
		"DB", "Tx", "Stmt", "Rows", "Row", "Conn", "File", "Client", "Request", "Response", "ResponseWriter",
		"Timer", "Ticker":
		return true
	}
	return false
}

func isAllowedFariParamType(expr ast.Expr, impureAliases, timeAliases map[string]bool) (ok, isScalar bool) {
	switch t := expr.(type) {
	case *ast.Ident:
		if isDisallowedTypeIdent(t.Name) {
			return false, false
		}
		return true, isScalarBuiltinType(t.Name)
	case *ast.SelectorExpr:
		pkgIdent, ok := t.X.(*ast.Ident)
		if !ok {
			return false, false
		}
		if impureAliases[pkgIdent.Name] || isDisallowedTypeIdent(t.Sel.Name) {
			return false, false
		}
		if timeAliases[pkgIdent.Name] && t.Sel.Name == "Duration" {
			return true, true
		}
		return true, false
	case *ast.ArrayType:
		elemOK, _ := isAllowedFariParamType(t.Elt, impureAliases, timeAliases)
		return elemOK, false
	case *ast.Ellipsis:
		elemOK, _ := isAllowedFariParamType(t.Elt, impureAliases, timeAliases)
		return elemOK, false
	case *ast.StructType:
		if t.Fields != nil {
			for _, f := range t.Fields.List {
				if fOK, _ := isAllowedFariParamType(f.Type, impureAliases, timeAliases); !fOK {
					return false, false
				}
			}
		}
		return true, false
	default:
		// Reject pointers (*T), maps, channels, funcs, interfaces.
		return false, false
	}
}

func isAllowedReturnType(expr ast.Expr, impureAliases, timeAliases map[string]bool) bool {
	switch t := expr.(type) {
	case *ast.Ident:
		if t.Name == "error" {
			return true
		}
		ok, _ := isAllowedFariParamType(t, impureAliases, timeAliases)
		return ok
	default:
		ok, _ := isAllowedFariParamType(expr, impureAliases, timeAliases)
		return ok
	}
}

func receiverTypeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return receiverTypeName(t.X)
	case *ast.IndexListExpr:
		return receiverTypeName(t.X)
	}
	return ""
}

func analyzeFariCandidateFunc(
	fset *token.FileSet,
	relPath string,
	fn *ast.FuncDecl,
	impureAliases, timeAliases, fmtAliases map[string]bool,
) (FariCandidate, bool) {
	if fn == nil || fn.Body == nil || fn.Name == nil || fn.Type == nil {
		return FariCandidate{}, false
	}
	name := fn.Name.Name
	if name == "" || name == "_" || name == "init" || name == "main" ||
		strings.HasPrefix(name, "fari_") || strings.HasPrefix(name, "DefaultDecide") ||
		strings.Contains(name, "Ruling") {
		return FariCandidate{}, false
	}

	localNames := map[string]bool{}
	paramCount := 0
	allScalar := true

	funcName := name
	if fn.Recv != nil && len(fn.Recv.List) > 0 {
		if len(fn.Recv.List) != 1 {
			return FariCandidate{}, false
		}
		recv := fn.Recv.List[0]
		if _, isPtr := recv.Type.(*ast.StarExpr); isPtr {
			return FariCandidate{}, false
		}
		ok, scalar := isAllowedFariParamType(recv.Type, impureAliases, timeAliases)
		if !ok {
			return FariCandidate{}, false
		}
		if !scalar {
			allScalar = false
		}
		paramCount++
		for _, id := range recv.Names {
			localNames[id.Name] = true
		}
		if rt := receiverTypeName(recv.Type); rt != "" {
			funcName = rt + "." + name
		}
	}

	if fn.Type.Params != nil {
		for _, f := range fn.Type.Params.List {
			ok, scalar := isAllowedFariParamType(f.Type, impureAliases, timeAliases)
			if !ok {
				return FariCandidate{}, false
			}
			if !scalar {
				allScalar = false
			}
			n := len(f.Names)
			if n == 0 {
				n = 1
			}
			paramCount += n
			for _, id := range f.Names {
				localNames[id.Name] = true
			}
		}
	}
	if paramCount < 1 || paramCount > maxFariCandidateParams {
		return FariCandidate{}, false
	}

	// Pure decision functions must return at least one non-impure value.
	if fn.Type.Results == nil || len(fn.Type.Results.List) == 0 {
		return FariCandidate{}, false
	}
	retCount := 0
	for _, f := range fn.Type.Results.List {
		if !isAllowedReturnType(f.Type, impureAliases, timeAliases) {
			return FariCandidate{}, false
		}
		n := len(f.Names)
		if n == 0 {
			n = 1
		}
		retCount += n
		for _, id := range f.Names {
			localNames[id.Name] = true
		}
	}
	if retCount == 0 || retCount > 4 {
		return FariCandidate{}, false
	}

	var (
		impure          bool
		usesFariRuling  bool
		switchCases     int
		switchCount     int
		ifBranches      int
		loopCount       int
		totalReturns    int
		decisionReturns int
		decisionAssigns int
	)

	// Record local variable declarations to avoid false positives when a local
	// identifier happens to share a name with an imported package.
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch stmt := n.(type) {
		case *ast.AssignStmt:
			if stmt.Tok == token.DEFINE {
				for _, lhs := range stmt.Lhs {
					if id, ok := lhs.(*ast.Ident); ok {
						localNames[id.Name] = true
					}
				}
			}
		case *ast.ValueSpec:
			for _, id := range stmt.Names {
				localNames[id.Name] = true
			}
		}
		return true
	})

	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if impure || usesFariRuling {
			return false
		}
		if n == nil {
			return true
		}
		switch node := n.(type) {
		case *ast.GoStmt, *ast.SelectStmt, *ast.SendStmt, *ast.ChanType, *ast.DeferStmt:
			impure = true
			return false
		case *ast.UnaryExpr:
			if node.Op == token.ARROW {
				impure = true
				return false
			}
		case *ast.SelectorExpr:
			selName := node.Sel.Name
			if selName == "Ruling" || selName == "SourceSHA256" || strings.Contains(selName, "Ruling") {
				usesFariRuling = true
				return false
			}
			if isImpureMethodName(selName) {
				impure = true
				return false
			}
			if xIdent, ok := node.X.(*ast.Ident); ok && !localNames[xIdent.Name] {
				if impureAliases[xIdent.Name] {
					impure = true
					return false
				}
				if timeAliases[xIdent.Name] && isImpureTimeSelector(selName) {
					impure = true
					return false
				}
				if fmtAliases[xIdent.Name] && isImpureFmtSelector(selName) {
					impure = true
					return false
				}
			}
		case *ast.CallExpr:
			switch fun := node.Fun.(type) {
			case *ast.Ident:
				if strings.HasPrefix(fun.Name, "fari_") || strings.Contains(fun.Name, "Ruling") {
					usesFariRuling = true
					return false
				}
			case *ast.SelectorExpr:
				if strings.HasPrefix(fun.Sel.Name, "fari_") || strings.Contains(fun.Sel.Name, "Ruling") {
					usesFariRuling = true
					return false
				}
			}
		case *ast.ForStmt, *ast.RangeStmt:
			loopCount++
		case *ast.SwitchStmt:
			switchCount++
			if node.Body != nil {
				for _, s := range node.Body.List {
					if cc, ok := s.(*ast.CaseClause); ok {
						switchCases++
						decisionAssigns += countDecisionAssigns(cc.Body)
					}
				}
			}
		case *ast.IfStmt:
			if !isErrorGuardIf(node) {
				ifBranches++
				if node.Body != nil {
					decisionAssigns += countDecisionAssigns(node.Body.List)
				}
				if elseBlk, ok := node.Else.(*ast.BlockStmt); ok {
					ifBranches++
					decisionAssigns += countDecisionAssigns(elseBlk.List)
				}
			}
		case *ast.ReturnStmt:
			totalReturns++
			if isDecisionReturnStmt(node) {
				decisionReturns++
			}
		}
		return true
	})

	if impure || usesFariRuling {
		return FariCandidate{}, false
	}

	fallbackBranch := 0
	if len(fn.Body.List) >= 2 {
		if lastRet, ok := fn.Body.List[len(fn.Body.List)-1].(*ast.ReturnStmt); ok && isDecisionReturnStmt(lastRet) {
			switch prev := fn.Body.List[len(fn.Body.List)-2].(type) {
			case *ast.IfStmt:
				if prev.Else == nil && !isErrorGuardIf(prev) {
					fallbackBranch = 1
				}
			case *ast.SwitchStmt:
				if !switchHasDefault(prev) {
					fallbackBranch = 1
				}
			}
		}
	}

	branchCount := switchCases + ifBranches + fallbackBranch
	if branchCount < minFariCandidateBranches {
		return FariCandidate{}, false
	}
	if decisionReturns < 2 && !(totalReturns >= 1 && decisionReturns >= 1 && (switchCases >= minFariCandidateBranches || decisionAssigns >= 3)) {
		return FariCandidate{}, false
	}

	score := 30
	reasons := []string{"pure_no_io_or_concurrency"}

	switch {
	case branchCount >= 12:
		score += 30
	case branchCount >= 8:
		score += 24
	case branchCount >= 6:
		score += 18
	default:
		score += 12
	}
	reasons = append(reasons, fmt.Sprintf("branches=%d", branchCount))

	if switchCases >= 3 {
		score += 12
		reasons = append(reasons, "switch_decision_table")
	} else if decisionReturns >= 3 || decisionAssigns >= 3 {
		score += 10
		reasons = append(reasons, "if_else_decision_tree")
	}

	if totalReturns > 0 {
		ratio := float64(decisionReturns) / float64(totalReturns)
		if ratio >= 0.75 {
			score += 14
			reasons = append(reasons, "literal_or_ident_returns")
		} else if ratio >= 0.50 {
			score += 7
			reasons = append(reasons, "partial_literal_returns")
		}
	}

	if allScalar && paramCount <= 6 {
		score += 10
		reasons = append(reasons, "compact_scalar_params")
	} else {
		score += 5
		reasons = append(reasons, "bounded_params")
	}

	if loopCount == 0 {
		score += 10
		reasons = append(reasons, "loop_free")
	} else if loopCount >= 2 {
		score -= 15
	}

	if score < 0 {
		score = 0
	} else if score > 100 {
		score = 100
	}

	return FariCandidate{
		Reasons:     reasons,
		FilePath:    relPath,
		FuncName:    funcName,
		Line:        fset.Position(fn.Pos()).Line,
		BranchCount: branchCount,
		ParamCount:  paramCount,
		Score:       score,
	}, true
}

func switchHasDefault(sw *ast.SwitchStmt) bool {
	if sw == nil || sw.Body == nil {
		return false
	}
	for _, s := range sw.Body.List {
		if cc, ok := s.(*ast.CaseClause); ok && cc.List == nil {
			return true
		}
	}
	return false
}

func isErrorGuardIf(ifStmt *ast.IfStmt) bool {
	if ifStmt == nil || ifStmt.Cond == nil {
		return false
	}
	bin, ok := ifStmt.Cond.(*ast.BinaryExpr)
	if !ok || bin.Op != token.NEQ {
		return false
	}
	return (isErrIdent(bin.X) && isNilIdent(bin.Y)) || (isErrIdent(bin.Y) && isNilIdent(bin.X))
}

func isErrIdent(expr ast.Expr) bool {
	id, ok := expr.(*ast.Ident)
	if !ok {
		return false
	}
	return id.Name == "err" || strings.HasSuffix(id.Name, "Err")
}

func isNilIdent(expr ast.Expr) bool {
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == "nil"
}

func isDecisionReturnStmt(ret *ast.ReturnStmt) bool {
	if ret == nil || len(ret.Results) == 0 || len(ret.Results) > 3 {
		return false
	}
	for _, r := range ret.Results {
		if isErrIdent(r) {
			return false
		}
		if !isSimpleDecisionExpr(r, 0) {
			return false
		}
	}
	return true
}

func countDecisionAssigns(stmts []ast.Stmt) int {
	n := 0
	for _, s := range stmts {
		as, ok := s.(*ast.AssignStmt)
		if !ok || (as.Tok != token.ASSIGN && as.Tok != token.DEFINE) || len(as.Rhs) == 0 || len(as.Rhs) > 3 {
			continue
		}
		allSimple := true
		for _, rhs := range as.Rhs {
			if !isSimpleDecisionExpr(rhs, 0) {
				allSimple = false
				break
			}
		}
		if allSimple {
			n++
		}
	}
	return n
}

func isSimpleDecisionExpr(expr ast.Expr, depth int) bool {
	if expr == nil || depth > 4 {
		return false
	}
	switch e := expr.(type) {
	case *ast.BasicLit, *ast.Ident:
		return true
	case *ast.SelectorExpr:
		return isSimpleDecisionExpr(e.X, depth+1)
	case *ast.UnaryExpr:
		if e.Op == token.ARROW {
			return false
		}
		return isSimpleDecisionExpr(e.X, depth+1)
	case *ast.BinaryExpr:
		return isSimpleDecisionExpr(e.X, depth+1) && isSimpleDecisionExpr(e.Y, depth+1)
	case *ast.ParenExpr:
		return isSimpleDecisionExpr(e.X, depth+1)
	case *ast.CompositeLit:
		if len(e.Elts) > 8 {
			return false
		}
		for _, elt := range e.Elts {
			if kv, ok := elt.(*ast.KeyValueExpr); ok {
				if !isSimpleDecisionExpr(kv.Value, depth+1) {
					return false
				}
			} else if !isSimpleDecisionExpr(elt, depth+1) {
				return false
			}
		}
		return true
	}
	return false
}
