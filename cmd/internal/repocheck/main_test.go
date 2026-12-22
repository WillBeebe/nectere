package main

import (
	"go/token"
	"go/types"
	"io"
	"testing"
)

func TestSignatureCompatibility(t *testing.T) {
	method := func(name string, variadic bool, result types.Type) map[string]string {
		arg := types.NewVar(token.NoPos, nil, name, types.NewSlice(types.Typ[types.String]))
		ret := types.NewVar(token.NoPos, nil, "", result)
		sig := types.NewSignatureType(nil, nil, nil, types.NewTuple(arg), types.NewTuple(ret), variadic)
		return map[string]string{"Call": signature(sig, nil)}
	}
	old := method("names", true, types.Typ[types.Int])
	next := method("args", true, types.Typ[types.Int])
	next["New"] = "func()"
	if !compare(io.Discard, old, next) {
		t.Fatal("renamed argument and addition should be compatible")
	}
	for _, bad := range []map[string]string{nil, method("names", false, types.Typ[types.Int]), method("names", true, types.Typ[types.Uint])} {
		if compare(io.Discard, old, bad) {
			t.Fatalf("accepted incompatible change %v", bad)
		}
	}
}

func TestMajorVersionComparison(t *testing.T) {
	const v1 = "example.org/project"
	const v2 = v1 + "/v2"
	first := types.NewPackage(v1+"/model", "model")
	second := types.NewPackage(v2+"/model", "model")
	old := qualifier(v1, map[string]bool{first.Path(): true})
	next := qualifier(v2, map[string]bool{second.Path(): true})
	if old(first) != next(second) || next(first) == next(second) {
		t.Fatal("only packages in each checkout's own module should compare by relative path")
	}
}
