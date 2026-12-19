// Adapted from Go's math/exp.go and math/exp_arm64.s.
// Copyright 2009, 2017 The Go Authors. All rights reserved.
// Use of this source code is governed by the BSD license in LICENSE.go-math.
//
// Copyright (C) 2004 by Sun Microsystems, Inc. All rights reserved.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.

package reconsider

import "math"

// modelExp preserves the rounding used to fit the archived gates on arm64.
// math.Exp uses different approximations across targets. A one-bit difference
// in a probability changes subsequent gradient steps and the saved weights.
func modelExp(x float64) float64 {
	switch {
	case math.IsNaN(x):
		return x
	case x > 709.782712893384:
		return math.Inf(1)
	case x < -745.1332191019411:
		return 0
	case math.Abs(x) < 0x1p-28:
		return 1 + x
	}

	// Reduce x to k*ln(2) + r, keeping both parts of the remainder.
	const (
		ln2Hi = 6.93147180369123816490e-01
		ln2Lo = 1.90821492927058770002e-10
	)
	k := int(math.FMA(x, math.Log2E, math.Copysign(0.5, x)))
	fk := float64(k)
	hi := math.FMA(-fk, ln2Hi, x)
	lo := float64(fk * ln2Lo)
	r := hi - lo
	t := float64(r * r)
	p := math.FMA(t, 4.13813679705723846039e-08, -1.65339022054652515390e-06)
	p = math.FMA(t, p, 6.61375632143793436117e-05)
	p = math.FMA(t, p, -2.77777777770155933842e-03)
	p = math.FMA(t, p, 1.66666666666666657415e-01)
	c := math.FMA(-t, p, r)
	return math.Ldexp(1-((lo-r*c/(2-c))-hi), k)
}
