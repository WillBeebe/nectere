/* BEGIN faric app -experimental-app -profile js -global __nectereGraphLayoutPolicy 04_graph_layout_policy.fari */
// Source SHA256: c23159c7cde6ef9228e2641f6db62f6267f831fba1b348430ce3b578f361c04f
(function (globalScope) {
'use strict';

const _FARI_BRAND = Symbol("fari.brand");
const _FARI_VARIANT = Symbol("fari.variant");
function _fariBrand(kind, obj) {
  Object.defineProperty(obj, _FARI_BRAND, { value: kind });
  return obj;
}
function _fariBrandOf(v) {
  return (v !== null && typeof v === "object") ? v[_FARI_BRAND] : undefined;
}
function _fariChoiceBrand(vname, obj) {
  Object.defineProperty(obj, _FARI_VARIANT, { value: vname });
  return _fariBrand("choice", obj);
}
function _fariChoiceVariant(v) {
  if (v === null || typeof v !== "object") return undefined;
  return typeof v[_FARI_VARIANT] === "string" ? v[_FARI_VARIANT] : v.tag;
}

class FariRuntimeError extends Error {
  constructor(code, message) {
    super(String(message));
    this.name = "FariRuntimeError";
    this.code = String(code);
  }
}

class _FariPropagate {
  constructor(error) {
    this.error = error;
  }
}

function _fariFail(code, message) {
  throw new FariRuntimeError(code, message);
}

// --- Pure ES2022 strict UTF-8 codec & Unicode scalar helpers ---
function _fariUtf8Encode(str) {
  if (typeof str !== "string") _fariFail("F5-TYPE", "expected string");
  const out = [];
  for (let i = 0; i < str.length; i++) {
    let cp = str.charCodeAt(i);
    if (cp >= 0xd800 && cp <= 0xdbff) {
      if (i + 1 >= str.length) _fariFail("F5-UTF8", "unpaired high surrogate in string");
      const lo = str.charCodeAt(i + 1);
      if (lo < 0xdc00 || lo > 0xdfff) _fariFail("F5-UTF8", "invalid surrogate pair in string");
      cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00);
      i++;
    } else if (cp >= 0xdc00 && cp <= 0xdfff) {
      _fariFail("F5-UTF8", "unpaired low surrogate in string");
    }
    if (cp <= 0x7f) {
      out.push(cp);
    } else if (cp <= 0x7ff) {
      out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f));
    } else if (cp <= 0xffff) {
      out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    } else {
      out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    }
  }
  return new Uint8Array(out);
}

function _fariUtf8DecodeStrict(bytes) {
  if (!(bytes instanceof Uint8Array)) return null;
  let out = "";
  let i = 0;
  while (i < bytes.length) {
    const b0 = bytes[i];
    if (b0 <= 0x7f) {
      out += String.fromCharCode(b0);
      i++;
    } else if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= bytes.length) return null;
      const b1 = bytes[i + 1];
      if ((b1 & 0xc0) !== 0x80) return null;
      out += String.fromCharCode(((b0 & 0x1f) << 6) | (b1 & 0x3f));
      i += 2;
    } else if (b0 >= 0xe0 && b0 <= 0xef) {
      if (i + 2 >= bytes.length) return null;
      const b1 = bytes[i + 1], b2 = bytes[i + 2];
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80) return null;
      if (b0 === 0xe0 && b1 < 0xa0) return null;
      if (b0 === 0xed && b1 >= 0xa0) return null;
      const cp = ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
      out += String.fromCharCode(cp);
      i += 3;
    } else if (b0 >= 0xf0 && b0 <= 0xf4) {
      if (i + 3 >= bytes.length) return null;
      const b1 = bytes[i + 1], b2 = bytes[i + 2], b3 = bytes[i + 3];
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) return null;
      if (b0 === 0xf0 && b1 < 0x90) return null;
      if (b0 === 0xf4 && b1 > 0x8f) return null;
      const cp = ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
      out += String.fromCodePoint(cp);
      i += 4;
    } else {
      return null;
    }
  }
  return out;
}

function _fariScalars(str) {
  const res = [];
  for (let i = 0; i < str.length; i++) {
    const cp = str.codePointAt(i);
    res.push(cp);
    if (cp > 0xffff) i++;
  }
  return res;
}

// --- Fixed-width integer arithmetic (checked / saturating / exact) ---
const _FARI_INT_LIMITS = {
  Int8:   { bits: 8n,  signed: true,  isBig: false, min: -128n, max: 127n },
  Int16:  { bits: 16n, signed: true,  isBig: false, min: -32768n, max: 32767n },
  Int32:  { bits: 32n, signed: true,  isBig: false, min: -2147483648n, max: 2147483647n },
  Int64:  { bits: 64n, signed: true,  isBig: true,  min: -9223372036854775808n, max: 9223372036854775807n },
  UInt8:  { bits: 8n,  signed: false, isBig: false, min: 0n, max: 255n },
  UInt16: { bits: 16n, signed: false, isBig: false, min: 0n, max: 65535n },
  UInt32: { bits: 32n, signed: false, isBig: false, min: 0n, max: 4294967295n },
  UInt64: { bits: 64n, signed: false, isBig: true,  min: 0n, max: 18446744073709551615n },
};

function _fariAsBigInt(kind, v) {
  if (typeof v === "bigint") return v;
  if (typeof v === "number") {
    if (!Number.isFinite(v) || !Number.isInteger(v)) _fariFail("F5-ARITH", "expected integer for " + kind);
    return BigInt(v);
  }
  _fariFail("F5-TYPE", "expected integer value for " + kind);
}

function _fariFitInt(kind, big, policy) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim) _fariFail("F5-TYPE", "unknown integer kind " + kind);
  if (big < lim.min || big > lim.max) {
    if (policy === "saturating") {
      big = big < lim.min ? lim.min : lim.max;
    } else {
      _fariFail("F5-ARITH-OVERFLOW", kind + " overflow: " + big.toString());
    }
  }
  return lim.isBig ? big : Number(big);
}

function _fariIntAdd(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) + _fariAsBigInt(kind, b), pol); }
function _fariIntSub(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) - _fariAsBigInt(kind, b), pol); }
function _fariIntMul(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) * _fariAsBigInt(kind, b), pol); }
function _fariIntDiv(kind, a, b, pol) {
  const ba = _fariAsBigInt(kind, a), bb = _fariAsBigInt(kind, b);
  if (bb === 0n) _fariFail("F5-DIV-ZERO", "division by zero");
  if (pol === "exact" && (ba % bb) !== 0n) {
    _fariFail("F5-ARITH-OVERFLOW", "inexact integer division under exact policy");
  }
  return _fariFitInt(kind, ba / bb, pol);
}
function _fariIntMod(kind, a, b, pol) {
  const ba = _fariAsBigInt(kind, a), bb = _fariAsBigInt(kind, b);
  if (bb === 0n) _fariFail("F5-DIV-ZERO", "modulo by zero");
  const lim = _FARI_INT_LIMITS[kind];
  if (lim && lim.signed && ba === lim.min && bb === -1n && pol !== "saturating") {
    return _fariFitInt(kind, 0n, pol);
  }
  return _fariFitInt(kind, ba % bb, pol);
}
function _fariIntNeg(kind, a, pol) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim || !lim.signed) _fariFail("F5-TYPE", "cannot negate unsigned " + kind);
  return _fariFitInt(kind, -_fariAsBigInt(kind, a), pol);
}
function _fariIntAbs(kind, a, pol) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim || !lim.signed) _fariFail("F5-TYPE", "abs requires signed int, got " + kind);
  const ba = _fariAsBigInt(kind, a);
  return _fariFitInt(kind, ba < 0n ? -ba : ba, pol);
}
function _fariBitWrap(kind, big) {
  const lim = _FARI_INT_LIMITS[kind];
  const wrapped = lim.signed ? BigInt.asIntN(Number(lim.bits), big) : BigInt.asUintN(Number(lim.bits), big);
  return lim.isBig ? wrapped : Number(wrapped);
}
function _fariBitAnd(kind, a, b) { return _fariBitWrap(kind, _fariAsBigInt(kind, a) & _fariAsBigInt(kind, b)); }
function _fariBitOr(kind, a, b)  { return _fariBitWrap(kind, _fariAsBigInt(kind, a) | _fariAsBigInt(kind, b)); }
function _fariBitXor(kind, a, b) { return _fariBitWrap(kind, _fariAsBigInt(kind, a) ^ _fariAsBigInt(kind, b)); }
function _fariBitNot(kind, a)    { return _fariBitWrap(kind, ~_fariAsBigInt(kind, a)); }
function _fariBitShl(kind, a, s) {
  const lim = _FARI_INT_LIMITS[kind];
  const bs = _fariAsBigInt(kind, s);
  if (bs < 0n || bs >= lim.bits) _fariFail("F5-ARITH-OVERFLOW", "shift out of range for " + kind);
  return _fariBitWrap(kind, _fariAsBigInt(kind, a) << bs);
}
function _fariBitShr(kind, a, s) {
  const lim = _FARI_INT_LIMITS[kind];
  const bs = _fariAsBigInt(kind, s);
  if (bs < 0n || bs >= lim.bits) _fariFail("F5-ARITH-OVERFLOW", "shift out of range for " + kind);
  const ba = lim.signed ? BigInt.asIntN(Number(lim.bits), _fariAsBigInt(kind, a)) : BigInt.asUintN(Number(lim.bits), _fariAsBigInt(kind, a));
  return _fariBitWrap(kind, ba >> bs);
}
function _fariFloatGuard(x, nanPol, infPol) {
  if (typeof x !== "number") _fariFail("F5-TYPE", "expected float64");
  if (Number.isNaN(x)) {
    if (nanPol === "reject") _fariFail("F5-FLOAT", "NaN rejected by Float64Policy");
    if (nanPol === "canonical") return Number.NaN;
    return x;
  }
  if (!Number.isFinite(x)) {
    if (infPol === "reject") _fariFail("F5-FLOAT", "Infinity rejected by Float64Policy");
    return x;
  }
  return x;
}
function _fariFloatDiv(a, b, nanPol, infPol) {
  const fa = _fariFloatGuard(a, nanPol, infPol);
  const fb = _fariFloatGuard(b, nanPol, infPol);
  if (fb === 0) {
    if (infPol === "reject" || (fa === 0 && nanPol === "reject")) {
      _fariFail("F5-DIV-ZERO", "Float64 division by zero rejected under policy");
    }
  }
  return _fariFloatGuard(fa / fb, nanPol, infPol);
}
function _fariFloatRel(op, a, b, nanPol) {
  if (typeof a !== "number" || typeof b !== "number") _fariFail("F5-TYPE", "expected float64");
  const aNaN = Number.isNaN(a), bNaN = Number.isNaN(b);
  if (aNaN || bNaN) {
    if (nanPol === "allow") return op === "!=";
    if (nanPol === "reject") _fariFail("F5-FLOAT", "NaN rejected in comparison under NaN=reject policy");
    const c = (aNaN && bNaN) ? 0 : (aNaN ? 1 : -1);
    return op === "==" ? c === 0 : op === "!=" ? c !== 0 : op === "<" ? c < 0 : op === "<=" ? c <= 0 : op === ">" ? c > 0 : c >= 0;
  }
  return op === "==" ? a === b : op === "!=" ? a !== b : op === "<" ? a < b : op === "<=" ? a <= b : op === ">" ? a > b : a >= b;
}

// --- Fixed-point exact decimal arithmetic ---
function _fariPow10(n) {
  let r = 1n;
  for (let i = 0; i < n; i++) r *= 10n;
  return r;
}
function _fariDivRound(num, den, rounding, pol) {
  if (den === 0n) _fariFail("F5-DIV-ZERO", "fixed division by zero");
  const neg = (num < 0n) !== (den < 0n);
  const anum = num < 0n ? -num : num;
  const aden = den < 0n ? -den : den;
  let q = anum / aden;
  const rem = anum % aden;
  if (rem === 0n) return neg ? -q : q;
  if (pol === "exact") {
    _fariFail("F5-ARITH-OVERFLOW", "inexact fixed/cast arithmetic under exact policy");
  }
  const twice = rem * 2n;
  let inc = false;
  if (rounding === "half_up") {
    inc = twice >= aden;
  } else if (rounding === "half_even") {
    inc = twice > aden || (twice === aden && (q & 1n) === 1n);
  } else if (rounding === "floor") {
    inc = neg;
  } else if (rounding === "ceil") {
    inc = !neg;
  }
  if (inc) q += 1n;
  return neg ? -q : q;
}
function _fariFixedMake(val, scale, precision, pol) {
  let minB = -9223372036854775808n;
  let maxB = 9223372036854775807n;
  if (precision > 0) {
    const pb = _fariPow10(precision) - 1n;
    if (-pb > minB) minB = -pb;
    if (pb < maxB) maxB = pb;
  }
  if (val < minB || val > maxB) {
    if (pol === "saturating") {
      val = val < minB ? minB : maxB;
    } else {
      _fariFail("F5-ARITH-OVERFLOW", "Fixed precision overflow");
    }
  }
  return _fariBrand("fixed", { kind: "fixed", value: val, scale, precision });
}
function _fariFixedToDecimal(f) {
  const neg = f.value < 0n;
  const av = (neg ? -f.value : f.value).toString();
  if (f.scale === 0) return (neg ? "-" : "") + av;
  const pad = av.padStart(f.scale + 1, "0");
  const split = pad.length - f.scale;
  return (neg ? "-" : "") + pad.slice(0, split) + "." + pad.slice(split);
}
function _fariFixedFromDecimalStr(lex, scale, precision, rounding, pol) {
  const m = /^(-?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/.exec(String(lex).trim());
  if (!m) _fariFail("F5-JSON", "invalid decimal number: " + lex);
  const neg = m[1] === "-";
  const digits = m[2] + (m[3] || "");
  let exp10 = -(m[3] ? m[3].length : 0) + (m[4] ? parseInt(m[4], 10) : 0) + scale;
  let num = BigInt(digits);
  if (neg) num = -num;
  let den = 1n;
  if (exp10 >= 0) {
    num *= _fariPow10(exp10);
  } else {
    den = _fariPow10(-exp10);
  }
  const q = _fariDivRound(num, den, rounding || "half_even", pol || "checked");
  return _fariFixedMake(q, scale, precision, pol || "checked");
}
const _FARI_F64_BUF = new ArrayBuffer(8);
const _FARI_F64_VIEW = new DataView(_FARI_F64_BUF);
function _fariFloatToRat(x) {
  if (typeof x !== "number" || !Number.isFinite(x)) {
    _fariFail("F5-FLOAT", "non-finite Float64 cannot be cast cleanly");
  }
  if (x === 0) return [0n, 1n];
  _FARI_F64_VIEW.setFloat64(0, x, false);
  const bits = _FARI_F64_VIEW.getBigUint64(0, false);
  const neg = (bits >> 63n) !== 0n;
  const expBits = Number((bits >> 52n) & 0x7ffn);
  const fracBits = bits & 0xfffffffffffffn;
  let mant, exp;
  if (expBits === 0) {
    mant = fracBits;
    exp = -1074;
  } else {
    mant = (1n << 52n) | fracBits;
    exp = expBits - 1075;
  }
  let num = neg ? -mant : mant;
  let den = 1n;
  if (exp >= 0) num <<= BigInt(exp);
  else den <<= BigInt(-exp);
  return [num, den];
}
function _fariCastNumeric(val, srcKind, dstKind, scale, precision, rounding, pol, nanPol, infPol) {
  let num, den;
  if (srcKind === "Float64" || (typeof val === "number" && (srcKind === "" || !_FARI_INT_LIMITS[srcKind]))) {
    if (dstKind === "Float64") return _fariFloatGuard(val, nanPol || "reject", infPol || "reject");
    [num, den] = _fariFloatToRat(val);
  } else if (srcKind === "Fixed" || (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed")) {
    num = val.value;
    den = _fariPow10(val.scale);
  } else if (typeof val === "bigint") {
    num = val;
    den = 1n;
  } else if (typeof val === "number") {
    if (!Number.isFinite(val) || !Number.isInteger(val)) _fariFail("F5-TYPE", "expected integer value in cast");
    num = BigInt(val);
    den = 1n;
  } else {
    _fariFail("F5-TYPE", "cannot cast non-numeric value to " + dstKind);
  }
  const rm = rounding || "half_even";
  const policy = pol || "checked";
  if (_FARI_INT_LIMITS[dstKind]) {
    const q = _fariDivRound(num, den, rm, policy);
    return _fariFitInt(dstKind, q, policy);
  }
  if (dstKind === "Fixed") {
    const q = _fariDivRound(num * _fariPow10(scale), den, rm, policy);
    return _fariFixedMake(q, scale, precision, policy);
  }
  if (dstKind === "Float64") {
    let f;
    if (den === 1n) {
      f = Number(num);
    } else if (srcKind === "Fixed" || (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed")) {
      f = Number(_fariFixedToDecimal(val));
    } else {
      f = Number(num) / Number(den);
    }
    return _fariFloatGuard(f, nanPol || "reject", infPol || "reject");
  }
  _fariFail("F5-TYPE", "unsupported numeric cast target " + dstKind);
}
function _fariFixedAdd(a, b, rounding, pol) {
  return _fariFixedMake(a.value + b.value, a.scale, a.precision, pol);
}
function _fariFixedSub(a, b, rounding, pol) {
  return _fariFixedMake(a.value - b.value, a.scale, a.precision, pol);
}
function _fariFixedMul(a, b, rounding, pol) {
  const scaled = _fariDivRound(a.value * b.value, _fariPow10(a.scale), rounding, pol);
  return _fariFixedMake(scaled, a.scale, a.precision, pol);
}
function _fariFixedDiv(a, b, rounding, pol) {
  if (b.value === 0n) _fariFail("F5-DIV-ZERO", "Fixed division by zero");
  const scaled = _fariDivRound(a.value * _fariPow10(a.scale), b.value, rounding, pol);
  return _fariFixedMake(scaled, a.scale, a.precision, pol);
}
function _fariFixedMod(a, b, pol) {
  if (b.value === 0n) _fariFail("F5-DIV-ZERO", "Fixed modulo by zero");
  return _fariFixedMake(a.value % b.value, a.scale, a.precision, pol);
}
function _fariFixedNeg(a, pol) { return _fariFixedMake(-a.value, a.scale, a.precision, pol); }
function _fariFixedAbs(a, pol) { return _fariFixedMake(a.value < 0n ? -a.value : a.value, a.scale, a.precision, pol); }

// --- Option, Result, JsonPresence constructors ---
const _FARI_NONE = Object.freeze(_fariBrand("option", { tag: "none" }));
function _fariSome(v) { return _fariBrand("option", { tag: "some", value: v }); }
function _fariNone() { return _FARI_NONE; }
function _fariOk(v) { return _fariBrand("result", { ok: true, value: v }); }
function _fariErr(e) { return _fariBrand("result", { ok: false, error: e }); }
function _fariProp(res) {
  const b = _fariBrandOf(res);
  if (res && (b === "result" || b === undefined) && res.ok === true) return res.value;
  if (res && (b === "result" || b === undefined) && res.ok === false) throw new _FariPropagate(res.error);
  _fariFail("F5-TYPE", "propagate requires Result value");
}

// --- Explicit-unit Timestamp & Duration helpers ---
const _FARI_TIME_NS = { ns: 1n, us: 1000n, ms: 1000000n, s: 1000000000n };
function _fariScaleUnit(val, fromUnit, toUnit) {
  if (fromUnit === toUnit) return val;
  const f = _FARI_TIME_NS[fromUnit], t = _FARI_TIME_NS[toUnit];
  if (!f || !t) _fariFail("F5-UNIT", "invalid time unit");
  if (f >= t) {
    return _fariFitInt("Int64", val * (f / t), "checked");
  }
  return _fariFitInt("Int64", val / (t / f), "checked");
}
function _fariTimeMake(kind, value, unit) {
  return _fariBrand(kind, { kind, value: _fariFitInt("Int64", _fariAsBigInt("Int64", value), "checked"), unit });
}
function _fariTimeAdd(ts, dur) {
  const delta = _fariScaleUnit(dur.value, dur.unit, ts.unit);
  return _fariTimeMake("timestamp", ts.value + delta, ts.unit);
}
function _fariTimeSub(ts, dur) {
  if (dur && dur.kind === "timestamp") {
    return _fariTimeDiff(ts, dur, ts.unit);
  }
  const delta = _fariScaleUnit(dur.value, dur.unit, ts.unit);
  return _fariTimeMake("timestamp", ts.value - delta, ts.unit);
}
function _fariTimeDiff(a, b, outUnit) {
  const u = outUnit || a.unit;
  const va = _fariScaleUnit(a.value, a.unit, u);
  const vb = _fariScaleUnit(b.value, b.unit, u);
  return _fariTimeMake("duration", va - vb, u);
}
function _fariTimeCompare(a, b) {
  const na = _fariAsBigInt("Int64", a.value) * _FARI_TIME_NS[a.unit];
  const nb = _fariAsBigInt("Int64", b.value) * _FARI_TIME_NS[b.unit];
  return na < nb ? -1 : na > nb ? 1 : 0;
}
function _fariTimeUnixMillis(ts) {
  return _fariScaleUnit(ts.value, ts.unit, "ms");
}
function _fariTimeFromUnixMillis(ms, unit) {
  const v = _fariScaleUnit(_fariAsBigInt("Int64", ms), "ms", unit || "ms");
  return _fariTimeMake("timestamp", v, unit || "ms");
}
function _fariDurationAdd(a, b) {
  const vb = _fariScaleUnit(b.value, b.unit, a.unit);
  return _fariTimeMake("duration", a.value + vb, a.unit);
}
function _fariDurationSub(a, b) {
  const vb = _fariScaleUnit(b.value, b.unit, a.unit);
  return _fariTimeMake("duration", a.value - vb, a.unit);
}
function _fariDurationMul(d, k) {
  return _fariTimeMake("duration", d.value * _fariAsBigInt("Int64", k), d.unit);
}
function _fariDurationNeg(d, pol) {
  return _fariTimeMake("duration", _fariIntNeg("Int64", d.value, pol), d.unit);
}
function _fariDurationAbs(d, pol) {
  return _fariTimeMake("duration", _fariIntAbs("Int64", d.value, pol), d.unit);
}
function _fariDurationDiv(d, k) {
  if (k !== null && typeof k === "object" && k.kind === "duration") {
    if (k.value === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
    const rhs = _fariScaleUnit(k.value, k.unit, d.unit);
    if (rhs === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
    return _fariFitInt("Int64", d.value / rhs, "checked");
  }
  const bk = _fariAsBigInt("Int64", k);
  if (bk === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
  return _fariTimeMake("duration", d.value / bk, d.unit);
}

// --- Canonical total order & structural equality ---
function _fariCmpStr(a, b) {
  if (a === b) return 0;
  let ia = 0, ib = 0;
  while (ia < a.length && ib < b.length) {
    const ca = a.codePointAt(ia), cb = b.codePointAt(ib);
    if (ca !== cb) return ca < cb ? -1 : 1;
    ia += ca > 0xffff ? 2 : 1;
    ib += cb > 0xffff ? 2 : 1;
  }
  return ia < a.length ? 1 : ib < b.length ? -1 : 0;
}
function _fariCmp(a, b) {
  if (a === b) return 0;
  if (a === null || a === undefined) return (b === null || b === undefined) ? 0 : -1;
  if (b === null || b === undefined) return 1;
  const ta = typeof a, tb = typeof b;
  if (ta === "boolean" && tb === "boolean") return a === b ? 0 : (a ? 1 : -1);
  if (ta === "number" && tb === "number") {
    if (Number.isNaN(a) && Number.isNaN(b)) return 0;
    if (Number.isNaN(a)) return 1;
    if (Number.isNaN(b)) return -1;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (ta === "bigint" && tb === "bigint") return a < b ? -1 : a > b ? 1 : 0;
  if (ta === "string" && tb === "string") return _fariCmpStr(a, b);
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i] ? -1 : 1;
    }
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      const c = _fariCmp(a[i], b[i]);
      if (c !== 0) return c;
    }
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
  }
  if (ta === "object" && tb === "object") {
    const ba = _fariBrandOf(a), bb = _fariBrandOf(b);
    if (ba === "fixed" && bb === "fixed") return a.value < b.value ? -1 : a.value > b.value ? 1 : 0;
    if ((ba === "timestamp" && bb === "timestamp") || (ba === "duration" && bb === "duration")) {
      return _fariTimeCompare(a, b);
    }
    if (ba === "ref" && bb === "ref") {
      const c = _fariCmpStr(a.arena, b.arena);
      return c !== 0 ? c : (a.index < b.index ? -1 : a.index > b.index ? 1 : 0);
    }
    if (ba === "option" && bb === "option") {
      if (a.tag === "none") return b.tag === "none" ? 0 : -1;
      if (b.tag === "none") return 1;
      return _fariCmp(a.value, b.value);
    }
    if (ba === "result" && bb === "result") {
      if (a.ok !== b.ok) return a.ok ? -1 : 1;
      return a.ok ? _fariCmp(a.value, b.value) : _fariCmp(a.error, b.error);
    }
    if (ba === "map" && bb === "map") return _fariCmp(a.entries, b.entries);
    if ((ba === "set" && bb === "set") || (ba === "queue" && bb === "queue") || (ba === "arena" && bb === "arena")) {
      return _fariCmp(a.items, b.items);
    }
    if (ba === "pqueue" && bb === "pqueue") {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmp([a.items[i].elem, a.items[i].prio], [b.items[i].elem, b.items[i].prio]);
        if (c !== 0) return c;
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    if (ba === "presence" && bb === "presence") {
      const rank = { missing: 0, null: 1, value: 2 };
      if (rank[a.state] !== rank[b.state]) return rank[a.state] < rank[b.state] ? -1 : 1;
      return a.state === "value" ? _fariCmp(a.value, b.value) : 0;
    }
    if (ba === "json" && bb === "json") {
      if (a.kind !== b.kind) return _fariCmpStr(a.kind, b.kind);
      if (a.kind === "object") return _fariCmp(a.entries, b.entries);
      if (a.kind === "number") {
        const ra = typeof a.raw === "string" ? a.raw : String(a.value);
        const rb = typeof b.raw === "string" ? b.raw : String(b.value);
        if (/^-?[0-9]+$/.test(ra) && /^-?[0-9]+$/.test(rb)) {
          const ia = BigInt(ra), ib = BigInt(rb);
          return ia < ib ? -1 : ia > ib ? 1 : 0;
        }
        const c = _fariCmp(a.value, b.value);
        return c !== 0 ? c : _fariCmpStr(ra, rb);
      }
      return _fariCmp(a.value, b.value);
    }
    if (ba === "choice" && bb === "choice") {
      if (a.__tag !== b.__tag) return a.__tag < b.__tag ? -1 : 1;
      const ka = Object.keys(a).filter((k) => k !== "__tag" && k !== "tag").sort();
      const kb = Object.keys(b).filter((k) => k !== "__tag" && k !== "tag").sort();
      const nk = Math.min(ka.length, kb.length);
      for (let i = 0; i < nk; i++) {
        const kc = _fariCmpStr(ka[i], kb[i]);
        if (kc !== 0) return kc;
        const vc = _fariCmp(a[ka[i]], b[kb[i]]);
        if (vc !== 0) return vc;
      }
      return ka.length < kb.length ? -1 : ka.length > kb.length ? 1 : 0;
    }
    if (ba !== undefined && bb !== undefined && ba !== bb) {
      return _fariCmpStr(ba, bb);
    }
    const ka = Object.keys(a).sort();
    const kb = Object.keys(b).sort();
    const nk = Math.min(ka.length, kb.length);
    for (let i = 0; i < nk; i++) {
      const kc = _fariCmpStr(ka[i], kb[i]);
      if (kc !== 0) return kc;
      const vc = _fariCmp(a[ka[i]], b[kb[i]]);
      if (vc !== 0) return vc;
    }
    return ka.length < kb.length ? -1 : ka.length > kb.length ? 1 : 0;
  }
  return _fariCmpStr(String(a), String(b));
}
function _fariEq(a, b) {
  return _fariCmp(a, b) === 0;
}
function _fariCmpTyped(schema, a, b) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (!s) return _fariCmp(a, b);
  switch (s.kind) {
    case "Unit": case "Never":
      return 0;
    case "Bool": case "Int8": case "Int16": case "Int32": case "Int64":
    case "UInt8": case "UInt16": case "UInt32": case "UInt64":
    case "Float64": case "Utf8": case "Bytes":
      return _fariCmp(a, b);
    case "Fixed": {
      const va = _fariAsBigInt("Int64", a.value), vb = _fariAsBigInt("Int64", b.value);
      return va < vb ? -1 : va > vb ? 1 : 0;
    }
    case "Timestamp": case "Duration":
      return _fariTimeCompare(a, b);
    case "Ref": {
      const c = _fariCmpStr(a.arena, b.arena);
      return c !== 0 ? c : (a.index < b.index ? -1 : a.index > b.index ? 1 : 0);
    }
    case "Option":
      if (a.tag === "none") return b.tag === "none" ? 0 : -1;
      if (b.tag === "none") return 1;
      return _fariCmpTyped(s.elem, a.value, b.value);
    case "Result":
      if (Boolean(a.ok) !== Boolean(b.ok)) return a.ok ? -1 : 1;
      return a.ok ? _fariCmpTyped(s.elem, a.value, b.value) : _fariCmpTyped(s.err, a.error, b.error);
    case "Tuple":
      for (let i = 0; i < s.elems.length; i++) {
        const c = _fariCmpTyped(s.elems[i], a[i], b[i]);
        if (c !== 0) return c;
      }
      return 0;
    case "Seq": {
      const n = Math.min(a.length, b.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmpTyped(s.elem, a[i], b[i]);
        if (c !== 0) return c;
      }
      return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
    }
    case "Map": {
      const n = Math.min(a.entries.length, b.entries.length);
      for (let i = 0; i < n; i++) {
        const kc = _fariCmpTyped(s.key, a.entries[i][0], b.entries[i][0]);
        if (kc !== 0) return kc;
        const vc = _fariCmpTyped(s.elem, a.entries[i][1], b.entries[i][1]);
        if (vc !== 0) return vc;
      }
      return a.entries.length < b.entries.length ? -1 : a.entries.length > b.entries.length ? 1 : 0;
    }
    case "Set": case "Queue": case "Arena": {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmpTyped(s.elem, a.items[i], b.items[i]);
        if (c !== 0) return c;
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    case "PQueue": {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        let c = _fariCmpTyped(s.elem, a.items[i].elem, b.items[i].elem);
        if (c !== 0) return c;
        if (s.priority) {
          c = _fariCmpTyped(s.priority, a.items[i].prio, b.items[i].prio);
          if (c !== 0) return c;
        }
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    case "Record": {
      const fs = s.fields.slice().sort((x, y) => _fariCmpStr(x.name, y.name));
      for (const f of fs) {
        const c = _fariCmpTyped(f.type, a[f.name], b[f.name]);
        if (c !== 0) return c;
      }
      return 0;
    }
    case "Choice": {
      const na = _fariChoiceVariant(a), nb = _fariChoiceVariant(b);
      const va = s.variants.find((v) => v.name === na);
      const vb = s.variants.find((v) => v.name === nb);
      const ta = va ? va.tag : (typeof a.__tag === "number" ? a.__tag : 0);
      const tb = vb ? vb.tag : (typeof b.__tag === "number" ? b.__tag : 0);
      if (ta !== tb) return ta < tb ? -1 : 1;
      if (va) {
        const fs = va.fields.slice().sort((x, y) => _fariCmpStr(x.name, y.name));
        for (const f of fs) {
          const c = _fariCmpTyped(f.type, a[f.name], b[f.name]);
          if (c !== 0) return c;
        }
      }
      return 0;
    }
    case "JsonPresence": {
      const rank = { missing: 0, null: 1, value: 2 };
      if (rank[a.state] !== rank[b.state]) return rank[a.state] < rank[b.state] ? -1 : 1;
      return a.state === "value" ? _fariCmpTyped(s.elem, a.value, b.value) : 0;
    }
    default:
      return _fariCmp(a, b);
  }
}
function _fariEqTyped(schema, a, b) {
  return _fariCmpTyped(schema, a, b) === 0;
}

// --- Immutable bounded collections (Seq, Map, Set, Queue, PQueue, Arena/Ref) ---
function _fariIdx(idx, kind) {
  if (typeof idx === "bigint") {
    if (idx < 0n || idx > BigInt(Number.MAX_SAFE_INTEGER)) return -1;
    return Number(idx);
  }
  if (typeof idx === "number") {
    if (!Number.isInteger(idx) || idx < 0) return -1;
    return idx;
  }
  _fariFail("F5-TYPE", "invalid index for " + kind);
}
function _fariSeqGet(seq, idx, mode, errVal) {
  const i = _fariIdx(idx, "seq_get");
  const ok = i >= 0 && i < seq.length;
  if (mode === "option") return ok ? _fariSome(seq[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(seq[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "seq_get index out of bounds: " + i);
  return seq[i];
}
// A broken bound is Err for a Result output and an F5-BOUND trap for a plain one.
function _fariOutOfBounds(mode, errVal, msg) {
  if (mode === "result") return _fariErr(errVal);
  _fariFail("F5-BOUND", msg);
}
function _fariBounded(out, len, outMin, outMax, mode, errVal, op) {
  if (len < outMin || (outMax > 0 && len > outMax)) {
    return _fariOutOfBounds(mode, errVal, op + " length " + len + " outside " + outMin + ".." + outMax);
  }
  return mode === "result" ? _fariOk(out) : out;
}
// Clamps slice indices to len; null means the range is inverted.
function _fariRange(sIdx, eIdx, len, op) {
  // _fariIdx reports a UInt64 above 2^53 as -1, but for a slice it only means "past the end".
  const clamp = (idx) => {
    const i = _fariIdx(idx, op);
    return idx > len ? len : i;
  };
  const lo = clamp(sIdx), hi = clamp(eIdx);
  return lo < 0 || hi < 0 || sIdx > eIdx ? null : [lo, hi];
}
function _fariInverted(sIdx, eIdx, mode, errVal, op) {
  return _fariOutOfBounds(mode, errVal, op + " inverted range [" + sIdx + ":" + eIdx + "]");
}
function _fariSeqSlice(seq, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const r = _fariRange(sIdx, eIdx, seq.length, "seq_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "seq_slice");
  return _fariBounded(seq.slice(r[0], r[1]), r[1] - r[0], outMin, outMax, mode, errVal, "seq_slice");
}
function _fariSeqAppend(seq, elem, outMin, outMax, mode, errVal) {
  return _fariBounded(seq.concat([elem]), seq.length + 1, outMin, outMax, mode, errVal, "seq_append");
}
function _fariSeqConcat(a, b, outMin, outMax, mode, errVal) {
  return _fariBounded(a.concat(b), a.length + b.length, outMin, outMax, mode, errVal, "seq_concat");
}
function _fariSeqReverse(seq) { return seq.slice().reverse(); }
function _fariSeqDistinct(seq, elemSchema) {
  const out = [];
  for (const item of seq) {
    let seen = false;
    for (const prev of out) {
      if (_fariEqTyped(elemSchema, prev, item)) { seen = true; break; }
    }
    if (!seen) out.push(item);
  }
  return out;
}
function _fariSeqSort(seq, order, cmpOrKey, kind, keyOrElemSchema) {
  const dec = seq.map((v, i) => ({ v, i, k: kind === "key" ? cmpOrKey(v) : v }));
  dec.sort((a, b) => {
    let c;
    if (kind === "cmp") {
      const r = cmpOrKey(a.v, b.v);
      c = typeof r === "boolean" ? (r ? -1 : (_fariEqTyped(keyOrElemSchema, a.v, b.v) ? 0 : 1)) : (typeof r === "bigint" ? (r < 0n ? -1 : r > 0n ? 1 : 0) : (r < 0 ? -1 : r > 0 ? 1 : 0));
    } else {
      c = _fariCmpTyped(keyOrElemSchema, a.k, b.k);
    }
    if (order === "desc" && kind !== "cmp") c = -c;
    return c !== 0 ? c : (a.i - b.i);
  });
  return dec.map((d) => d.v);
}
function _fariSeqMap(seq, fn) { return seq.map((v) => fn(v)); }
function _fariSeqFilter(seq, fn) { return seq.filter((v) => Boolean(fn(v))); }
function _fariSeqPartition(seq, fn) {
  const t = [], f = [];
  for (const v of seq) {
    if (fn(v)) t.push(v); else f.push(v);
  }
  return [t, f];
}
function _fariSeqZip(a, b, outMax, mode, errVal) {
  const n = Math.min(a.length, b.length);
  if (outMax > 0 && n > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "seq_zip exceeds max capacity " + outMax);
  }
  const out = [];
  for (let i = 0; i < n; i++) out.push([a[i], b[i]]);
  return mode === "result" ? _fariOk(out) : out;
}

// Deterministic Map (sorted by _fariCmpTyped)
const _FARI_SCHEMA = Symbol("fari.schema");
function _fariAttachSchema(obj, sch) {
  if (sch) Object.defineProperty(obj, _FARI_SCHEMA, { value: sch });
  return obj;
}
function _fariMapNew(max, keySchema) { return _fariAttachSchema(_fariBrand("map", { kind: "map", max, entries: [] }), keySchema); }
function _fariMapSearch(entries, k, keySchema) {
  let lo = 0, hi = entries.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = _fariCmpTyped(keySchema, entries[mid][0], k);
    if (c === 0) return [true, mid];
    if (c < 0) lo = mid + 1; else hi = mid - 1;
  }
  return [false, lo];
}
function _fariMapGet(m, k, keySchema) {
  const [found, idx] = _fariMapSearch(m.entries, k, keySchema || m[_FARI_SCHEMA]);
  return found ? _fariSome(m.entries[idx][1]) : _fariNone();
}
function _fariMapHas(m, k, keySchema) { return _fariMapSearch(m.entries, k, keySchema || m[_FARI_SCHEMA])[0]; }
function _fariMapPut(m, k, v, outMax, mode, errVal, keySchema) {
  const cap = outMax > 0 ? outMax : m.max;
  const ks = keySchema || m[_FARI_SCHEMA];
  const [found, idx] = _fariMapSearch(m.entries, k, ks);
  if (!found && cap > 0 && m.entries.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "map_put exceeds max capacity " + cap);
  }
  const next = m.entries.slice();
  if (found) next[idx] = [k, v]; else next.splice(idx, 0, [k, v]);
  const res = _fariAttachSchema(_fariBrand("map", { kind: "map", max: cap, entries: next }), ks);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariMapDelete(m, k, keySchema) {
  const ks = keySchema || m[_FARI_SCHEMA];
  const [found, idx] = _fariMapSearch(m.entries, k, ks);
  if (!found) return m;
  const next = m.entries.slice();
  next.splice(idx, 1);
  return _fariAttachSchema(_fariBrand("map", { kind: "map", max: m.max, entries: next }), ks);
}
function _fariMapKeys(m) { return m.entries.map((e) => e[0]); }
function _fariMapEntries(m) { return m.entries.map((e) => [e[0], e[1]]); }
function _fariMapLen(m) { return BigInt(m.entries.length); }

// Deterministic Set (sorted by _fariCmpTyped)
function _fariSetNew(max, elemSchema) { return _fariAttachSchema(_fariBrand("set", { kind: "set", max, items: [] }), elemSchema); }
function _fariSetSearch(items, v, elemSchema) {
  let lo = 0, hi = items.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = _fariCmpTyped(elemSchema, items[mid], v);
    if (c === 0) return [true, mid];
    if (c < 0) lo = mid + 1; else hi = mid - 1;
  }
  return [false, lo];
}
function _fariSetHas(s, v, elemSchema) { return _fariSetSearch(s.items, v, elemSchema || s[_FARI_SCHEMA])[0]; }
function _fariSetAdd(s, v, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : s.max;
  const es = elemSchema || s[_FARI_SCHEMA];
  const [found, idx] = _fariSetSearch(s.items, v, es);
  if (!found && cap > 0 && s.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "set_add exceeds max capacity " + cap);
  }
  if (found) {
    const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: s.items.slice() }), es);
    return mode === "result" ? _fariOk(res) : res;
  }
  const next = s.items.slice();
  next.splice(idx, 0, v);
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariSetRemove(s, v, elemSchema) {
  const es = elemSchema || s[_FARI_SCHEMA];
  const [found, idx] = _fariSetSearch(s.items, v, es);
  if (!found) return s;
  const next = s.items.slice();
  next.splice(idx, 1);
  return _fariAttachSchema(_fariBrand("set", { kind: "set", max: s.max, items: next }), es);
}
function _fariSetUnion(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : Math.max(a.max, b.max);
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length || j < b.items.length) {
    if (j >= b.items.length) { next.push(a.items[i++]); }
    else if (i >= a.items.length) { next.push(b.items[j++]); }
    else {
      const c = _fariCmpTyped(es, a.items[i], b.items[j]);
      if (c < 0) next.push(a.items[i++]);
      else if (c > 0) next.push(b.items[j++]);
      else { next.push(a.items[i++]); j++; }
    }
    if (cap > 0 && next.length > cap) {
      if (mode === "result") return _fariErr(errVal);
      _fariFail("F5-BOUND", "set_union exceeds max capacity " + cap);
    }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariSetIntersect(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : Math.min(a.max, b.max);
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length && j < b.items.length) {
    const c = _fariCmpTyped(es, a.items[i], b.items[j]);
    if (c < 0) i++;
    else if (c > 0) j++;
    else { next.push(a.items[i++]); j++; }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return _fariBounded(res, next.length, 0, cap, mode, errVal, "set_intersect");
}
function _fariSetDiff(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : a.max;
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length) {
    if (j >= b.items.length) { next.push(a.items[i++]); continue; }
    const c = _fariCmpTyped(es, a.items[i], b.items[j]);
    if (c < 0) next.push(a.items[i++]);
    else if (c > 0) j++;
    else { i++; j++; }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return _fariBounded(res, next.length, 0, cap, mode, errVal, "set_diff");
}
function _fariSetItems(s) { return s.items.slice(); }
function _fariSetLen(s) { return BigInt(s.items.length); }

// Deterministic FIFO Queue & Priority Queue
function _fariQueueNew(max) { return _fariBrand("queue", { kind: "queue", max, items: [] }); }
function _fariQueuePush(q, v, outMax, mode, errVal) {
  const cap = outMax > 0 ? outMax : q.max;
  if (cap > 0 && q.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "queue_push exceeds max capacity " + cap);
  }
  const res = _fariBrand("queue", { kind: "queue", max: cap, items: q.items.concat([v]) });
  return mode === "result" ? _fariOk(res) : res;
}
function _fariQueuePop(q, shape) {
  if (q.items.length === 0) {
    if (shape === "option_pair" || shape === "option") return _fariNone();
    return [_fariNone(), q];
  }
  const elem = q.items[0];
  const rest = _fariBrand("queue", { kind: "queue", max: q.max, items: q.items.slice(1) });
  if (shape === "option_pair") return _fariSome([elem, rest]);
  if (shape === "option") return _fariSome(elem);
  return [_fariSome(elem), rest];
}
function _fariQueuePeek(q) { return q.items.length === 0 ? _fariNone() : _fariSome(q.items[0]); }
function _fariQueueLen(q) { return BigInt(q.items.length); }

function _fariPQueueNew(max, order, cmpSchema) { return _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max, order: order || "asc", nextSeq: 0, items: [] }), cmpSchema); }
function _fariPQueuePush(pq, elem, prio, hasPrio, outMax, mode, errVal, cmpSchema) {
  const cap = outMax > 0 ? outMax : pq.max;
  const cs = cmpSchema || pq[_FARI_SCHEMA];
  if (cap > 0 && pq.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "pqueue_push exceeds max capacity " + cap);
  }
  const entry = { elem, prio, seq: pq.nextSeq };
  const next = pq.items.slice();
  let insertAt = next.length;
  for (let i = 0; i < next.length; i++) {
    let c = hasPrio ? _fariCmpTyped(cs, entry.prio, next[i].prio) : _fariCmpTyped(cs, entry.elem, next[i].elem);
    if (pq.order === "desc") c = -c;
    if (c < 0 || (c === 0 && entry.seq < next[i].seq)) { insertAt = i; break; }
  }
  next.splice(insertAt, 0, entry);
  const res = _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max: cap, order: pq.order, nextSeq: pq.nextSeq + 1, items: next }), cs);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariPQueuePop(pq, withPrio, shape) {
  if (pq.items.length === 0) {
    if (shape === "option_pair" || shape === "option") return _fariNone();
    return [_fariNone(), pq];
  }
  const head = pq.items[0];
  const payload = withPrio ? [head.elem, head.prio] : head.elem;
  const rest = _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max: pq.max, order: pq.order, nextSeq: pq.nextSeq, items: pq.items.slice(1) }), pq[_FARI_SCHEMA]);
  if (shape === "option_pair") return _fariSome([payload, rest]);
  if (shape === "option") return _fariSome(payload);
  return [_fariSome(payload), rest];
}
function _fariPQueuePeek(pq, withPrio) {
  if (pq.items.length === 0) return _fariNone();
  const head = pq.items[0];
  return _fariSome(withPrio ? [head.elem, head.prio] : head.elem);
}
function _fariPQueueLen(pq) { return BigInt(pq.items.length); }

// Bounded Arena & Ref
function _fariArenaNew(name, max) { return _fariBrand("arena", { kind: "arena", name, max, items: [] }); }
function _fariArenaAlloc(ar, elem, shape, errVal) {
  if (ar.max > 0 && ar.items.length >= ar.max) {
    if (shape === "pair_result") return [ar, _fariErr(errVal)];
    return _fariErr(errVal);
  }
  const ref = _fariBrand("ref", { kind: "ref", arena: ar.name, index: ar.items.length });
  const next = _fariBrand("arena", { kind: "arena", name: ar.name, max: ar.max, items: ar.items.concat([elem]) });
  if (shape === "pair_result") return [next, _fariOk(ref)];
  if (shape === "result_pair") return _fariOk([next, ref]);
  return _fariOk(ref);
}
function _fariArenaGet(ar, ref) {
  if (!ref || ref.kind !== "ref" || ref.arena !== ar.name || ref.index < 0 || ref.index >= ar.items.length) {
    return _fariNone();
  }
  return _fariSome(ar.items[ref.index]);
}
function _fariArenaSet(ar, ref, elem, isResult, errVal) {
  const valid = ref && ref.kind === "ref" && ref.arena === ar.name && ref.index >= 0 && ref.index < ar.items.length;
  if (!valid) {
    if (isResult) return _fariErr(errVal);
    _fariFail("F5-BOUND", "arena_set invalid ref");
  }
  const items = ar.items.slice();
  items[ref.index] = elem;
  const next = _fariBrand("arena", { kind: "arena", name: ar.name, max: ar.max, items });
  return isResult ? _fariOk(next) : next;
}
function _fariArenaLen(ar) { return BigInt(ar.items.length); }

// --- String & Bytes operations ---
function _fariStrByteLen(s) { return BigInt(_fariUtf8Encode(s).length); }
function _fariStrScalarLen(s) { return BigInt(_fariScalars(s).length); }
function _fariStrByteAt(s, idx, mode, errVal) {
  const b = _fariUtf8Encode(s);
  const i = _fariIdx(idx, "byte_at");
  const ok = i >= 0 && i < b.length;
  if (mode === "option") return ok ? _fariSome(b[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(b[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "byte_at out of bounds: " + i);
  return b[i];
}
function _fariStrScalarAt(s, idx, mode, errVal) {
  const sc = _fariScalars(s);
  const i = _fariIdx(idx, "scalar_at");
  const ok = i >= 0 && i < sc.length;
  if (mode === "option") return ok ? _fariSome(sc[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(sc[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "scalar_at out of bounds: " + i);
  return sc[i];
}
function _fariStrByteSlice(s, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const b = _fariUtf8Encode(s);
  const r = _fariRange(sIdx, eIdx, b.length, "byte_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "byte_slice");
  const dec = _fariUtf8DecodeStrict(b.slice(r[0], r[1]));
  if (dec === null) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-UTF8", "byte_slice does not fall on valid UTF-8 boundary");
  }
  return _fariBounded(dec, r[1] - r[0], outMin, outMax, mode, errVal, "byte_slice");
}
function _fariStrScalarSlice(s, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const sc = _fariScalars(s);
  const r = _fariRange(sIdx, eIdx, sc.length, "scalar_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "scalar_slice");
  const sub = String.fromCodePoint(...sc.slice(r[0], r[1]));
  return _fariBounded(sub, _fariUtf8Encode(sub).length, outMin, outMax, mode, errVal, "scalar_slice");
}
function _fariIsTrimSpace(c) {
  return (c >= 0x09 && c <= 0x0d) || c === 0x20 || c === 0x85 || c === 0xa0 ||
    c === 0x1680 || (c >= 0x2000 && c <= 0x200a) || c === 0x2028 || c === 0x2029 ||
    c === 0x202f || c === 0x205f || c === 0x3000;
}
function _fariStrTrim(s, outMax, mode, errVal) {
  _fariUtf8Encode(s);
  let lo = 0, hi = s.length;
  while (lo < hi && _fariIsTrimSpace(s.charCodeAt(lo))) lo++;
  while (hi > lo && _fariIsTrimSpace(s.charCodeAt(hi - 1))) hi--;
  const res = s.slice(lo, hi);
  if (outMax > 0 && _fariUtf8Encode(res).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_trim exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(res) : res;
}
function _fariStrSplit(s, sep, maxSeq, maxElemBytes, mode, errVal) {
  const parts = sep === "" ? _fariScalars(s).map((cp) => String.fromCodePoint(cp)) : s.split(sep);
  if (maxSeq > 0 && parts.length > maxSeq) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_split exceeds max elements");
  }
  if (maxElemBytes > 0) {
    for (const p of parts) {
      if (_fariUtf8Encode(p).length > maxElemBytes) {
        if (mode === "result") return _fariErr(errVal);
        _fariFail("F5-BOUND", "str_split element exceeds max bytes");
      }
    }
  }
  return mode === "result" ? _fariOk(parts) : parts;
}
function _fariStrJoin(seq, sep, outMin, outMax, mode, errVal) {
  const joined = seq.join(sep);
  return _fariBounded(joined, _fariUtf8Encode(joined).length, outMin, outMax, mode, errVal, "str_join");
}
function _fariStrConcat(a, b, outMin, outMax, mode, errVal) {
  const cat = a + b;
  return _fariBounded(cat, _fariUtf8Encode(cat).length, outMin, outMax, mode, errVal, "str_concat");
}
function _fariStrFromBytes(bytes, outMin, outMax, errVal) {
  const s = _fariUtf8DecodeStrict(bytes);
  if (s === null) return _fariErr(errVal);
  return _fariBounded(s, bytes.length, outMin, outMax, "result", errVal, "str_from_bytes");
}
function _fariBytesAt(b, idx, mode, errVal) {
  const i = _fariIdx(idx, "bytes_at");
  const ok = i >= 0 && i < b.length;
  if (mode === "option") return ok ? _fariSome(b[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(b[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "bytes_at out of bounds: " + i);
  return b[i];
}
function _fariBytesSlice(b, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const r = _fariRange(sIdx, eIdx, b.length, "bytes_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "bytes_slice");
  return _fariBounded(b.slice(r[0], r[1]), r[1] - r[0], outMin, outMax, mode, errVal, "bytes_slice");
}
function _fariBytesConcat(a, b, outMin, outMax, mode, errVal) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return _fariBounded(out, out.length, outMin, outMax, mode, errVal, "bytes_concat");
}
function _fariBytesHexEncode(b, outMin, outMax, mode, errVal) {
  let hex = "";
  for (let i = 0; i < b.length; i++) hex += b[i].toString(16).padStart(2, "0");
  return _fariBounded(hex, hex.length, outMin, outMax, mode, errVal, "bytes_hex_encode");
}
function _fariBytesHexDecode(s, outMin, outMax, errVal) {
  if (typeof s !== "string" || s.length % 2 !== 0) return _fariErr(errVal);
  const out = new Uint8Array(s.length / 2);
  for (let i = 0; i < out.length; i++) {
    const chunk = s.slice(i * 2, i * 2 + 2);
    if (!/^[0-9a-fA-F]{2}$/.test(chunk)) return _fariErr(errVal);
    out[i] = parseInt(chunk, 16);
  }
  return _fariBounded(out, out.length, outMin, outMax, "result", errVal, "bytes_hex_decode");
}

// --- Bounded Regex helpers ---
function _fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal) {
  const bl = _fariUtf8Encode(s).length;
  if (maxInput > 0 && bl > maxInput) {
    if (mode === "result") return false;
    _fariFail("F5-BOUND", "regex input exceeds max_input_bytes " + maxInput);
  }
  if (maxSteps > 0 && (bl + 1) > maxSteps) {
    if (mode === "result") return false;
    _fariFail("F5-BOUND", "regex steps exceed max_steps " + maxSteps);
  }
  return true;
}
function _fariRegexMatch(pat, s, maxInput, maxSteps) {
  _fariCheckRegexInput(s, maxInput, maxSteps, "plain", null);
  return new RegExp(pat, "u").test(s);
}
function _fariRegexFind(pat, s, maxInput, maxSteps, outMax, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  const m = new RegExp(pat, "u").exec(s);
  if (!m) return mode === "result" ? _fariOk(_fariNone()) : _fariNone();
  if (outMax > 0 && _fariUtf8Encode(m[0]).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_find match exceeds max bytes " + outMax);
  }
  const opt = _fariSome(m[0]);
  return mode === "result" ? _fariOk(opt) : opt;
}
function _fariRegexCapture(pat, s, maxInput, maxSteps, seqMax, elemMax, wantOption, elemIsOpt, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  const m = new RegExp(pat, "u").exec(s);
  if (!m) {
    const empty = wantOption ? _fariNone() : [];
    return mode === "result" ? _fariOk(empty) : empty;
  }
  const rawGroups = Array.from(m);
  if (seqMax > 0 && rawGroups.length > seqMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_capture groups exceed Seq max " + seqMax);
  }
  const groups = [];
  for (const g of rawGroups) {
    if (g === undefined) {
      groups.push(elemIsOpt ? _fariNone() : "");
      continue;
    }
    if (elemMax > 0 && _fariUtf8Encode(g).length > elemMax) {
      if (mode === "result") return _fariErr(errVal);
      _fariFail("F5-BOUND", "regex_capture group exceeds Utf8 max " + elemMax);
    }
    groups.push(elemIsOpt ? _fariSome(g) : g);
  }
  const out = wantOption ? _fariSome(groups) : groups;
  return mode === "result" ? _fariOk(out) : out;
}
function _fariRegexReplace(pat, s, repl, maxInput, maxSteps, outMax, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  _fariUtf8Encode(repl);
  const isNameChar = /[\p{L}\p{N}_]/u;
  const res = s.replace(new RegExp(pat, "gu"), (...args) => {
    const whole = args[0];
    const groups = args.slice(1, args.length - 2);
    let named = null;
    if (args.length > 3 && typeof args[args.length - 1] === "object" && args[args.length - 1] !== null) {
      named = args[args.length - 1];
      groups.pop();
    }
    const resolveGroup = (name) => {
      if (named && Object.prototype.hasOwnProperty.call(named, name)) {
        return named[name] || "";
      }
      if (/^[0-9]+$/.test(name)) {
        const idx = parseInt(name, 10);
        return idx === 0 ? whole : (groups[idx - 1] || "");
      }
      return "";
    };
    let out = "";
    for (let i = 0; i < repl.length; i++) {
      if (repl[i] !== "$" || i + 1 >= repl.length) {
        out += repl[i];
        continue;
      }
      const nx = repl[i + 1];
      if (nx === "$") { out += "$"; i++; continue; }
      if (nx === "{") {
        const end = repl.indexOf("}", i + 2);
        if (end > i + 2) {
          out += resolveGroup(repl.slice(i + 2, end));
          i = end;
          continue;
        }
        out += "$";
        continue;
      }
      let j = i + 1;
      while (j < repl.length) {
        const cp = repl.codePointAt(j);
        const ch = String.fromCodePoint(cp);
        if (!isNameChar.test(ch)) break;
        j += cp > 0xffff ? 2 : 1;
      }
      if (j > i + 1) {
        out += resolveGroup(repl.slice(i + 1, j));
        i = j - 1;
        continue;
      }
      out += "$";
    }
    return out;
  });
  if (outMax > 0 && _fariUtf8Encode(res).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_replace exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(res) : res;
}

// --- Strict RFC-8259 JSONValue parser, codec & recursive boundary validator ---
const _FARI_JSON_MISSING = Object.freeze(_fariBrand("json", { kind: "missing" }));
const _FARI_JSON_NULL = Object.freeze(_fariBrand("json", { kind: "null" }));

function _fariJsonLitNum(val) {
  if (typeof val === "bigint") {
    return _fariBrand("json", { kind: "number", value: Number(val), raw: val.toString() });
  }
  if (typeof val === "string") {
    if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/.test(val)) {
      _fariFail("F5-JSON", "invalid JSON number literal: " + val);
    }
    return _fariBrand("json", { kind: "number", value: Number(val), raw: val });
  }
  if (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed") {
    const raw = _fariFixedToDecimal(val);
    return _fariBrand("json", { kind: "number", value: Number(raw), raw });
  }
  if (typeof val === "number") {
    if (!Number.isFinite(val)) _fariFail("F5-JSON", "non-finite Float64 cannot be represented in JSON");
    const n = Object.is(val, -0) ? 0 : val;
    return _fariBrand("json", { kind: "number", value: n, raw: String(n) });
  }
  _fariFail("F5-TYPE", "invalid JSON number value");
}

function _fariJsonLit(kind, val) {
  if (kind === "missing") return _FARI_JSON_MISSING;
  if (kind === "null") return _FARI_JSON_NULL;
  if (kind === "number") return _fariJsonLitNum(val);
  if (kind === "object") {
    const sorted = val.slice().sort((a, b) => _fariCmpStr(a[0], b[0]));
    return _fariBrand("json", { kind: "object", entries: sorted });
  }
  return _fariBrand("json", { kind, value: val });
}

function _fariJsonPresenceVal(val) {
  return _fariBrand("presence", { state: "value", value: val });
}
function _fariJsonPresenceNum(val) {
  if (typeof val === "number" && !Number.isFinite(val)) {
    _fariFail("F5-JSON", "non-finite Float64 cannot be represented in JSON");
  }
  return _fariJsonPresenceVal(val);
}
function _fariJsonPresenceStr(val) {
  _fariUtf8Encode(val);
  return _fariJsonPresenceVal(val);
}
function _fariPlainToJsonAst(node) {
  if (node === null || node === undefined) return _FARI_JSON_NULL;
  if (typeof node === "boolean") return _fariBrand("json", { kind: "bool", value: node });
  if (typeof node === "number") return _fariJsonLitNum(node);
  if (typeof node === "string") {
    _fariUtf8Encode(node);
    return _fariBrand("json", { kind: "string", value: node });
  }
  if (Array.isArray(node)) {
    return _fariBrand("json", { kind: "array", value: node.map(_fariPlainToJsonAst) });
  }
  if (typeof node === "object") {
    if (typeof node.__fariRawNum === "string") return _fariJsonLitNum(node.__fariRawNum);
    const keys = Object.keys(node).sort(_fariCmpStr);
    const entries = [];
    for (const k of keys) {
      const v = node[k];
      if (v === undefined) continue;
      _fariUtf8Encode(k);
      entries.push([k, _fariPlainToJsonAst(v)]);
    }
    return _fariBrand("json", { kind: "object", entries });
  }
  _fariFail("F5-JSON", "unsupported JSON value");
}
function _fariToJsonVal(val, schema) {
  if (_fariBrandOf(val) === "json") {
    if (val.kind === "missing") return _FARI_JSON_NULL;
    return val;
  }
  return _fariPlainToJsonAst(_fariToJsonPlain(val, schema));
}

function _fariParseJsonAst(txt, maxDepth, maxNodes) {
  if (typeof txt !== "string") throw "expected JSON string";
  _fariUtf8Encode(txt);
  let i = 0;
  const n = txt.length;
  let nodes = 0;

  function bumpNode(depth) {
    nodes++;
    if (maxDepth > 0 && depth > maxDepth) throw "json max depth exceeded";
    if (maxNodes > 0 && nodes > maxNodes) throw "json max nodes exceeded";
  }

  function skipWs() {
    while (i < n) {
      const c = txt.charCodeAt(i);
      if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d) {
        i++;
      } else {
        break;
      }
    }
  }

  function hexVal(ch) {
    if (ch >= 0x30 && ch <= 0x39) return ch - 0x30;
    if (ch >= 0x41 && ch <= 0x46) return ch - 0x41 + 10;
    if (ch >= 0x61 && ch <= 0x66) return ch - 0x61 + 10;
    return -1;
  }

  function readHex4() {
    if (i + 4 > n) throw "incomplete unicode escape";
    let v = 0;
    for (let k = 0; k < 4; k++) {
      const d = hexVal(txt.charCodeAt(i + k));
      if (d < 0) throw "invalid unicode escape";
      v = (v << 4) | d;
    }
    i += 4;
    return v;
  }

  function parseStr() {
    if (txt.charCodeAt(i) !== 0x22) throw "expected JSON string";
    i++;
    let out = "";
    while (i < n) {
      const c = txt.charCodeAt(i);
      if (c === 0x22) {
        i++;
        return out;
      }
      if (c < 0x20) throw "unescaped control character in JSON string";
      if (c === 0x5c) {
        i++;
        if (i >= n) throw "unterminated JSON escape";
        const esc = txt.charCodeAt(i++);
        switch (esc) {
          case 0x22: out += '"'; break;
          case 0x5c: out += '\\'; break;
          case 0x2f: out += '/'; break;
          case 0x62: out += '\b'; break;
          case 0x66: out += '\f'; break;
          case 0x6e: out += '\n'; break;
          case 0x72: out += '\r'; break;
          case 0x74: out += '\t'; break;
          case 0x75: {
            const cp = readHex4();
            if (cp >= 0xd800 && cp <= 0xdbff) {
              if (i + 2 > n || txt.charCodeAt(i) !== 0x5c || txt.charCodeAt(i + 1) !== 0x75) {
                throw "unpaired high surrogate in JSON string";
              }
              i += 2;
              const lo = readHex4();
              if (lo < 0xdc00 || lo > 0xdfff) throw "invalid low surrogate in JSON string";
              out += String.fromCodePoint(0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00));
            } else if (cp >= 0xdc00 && cp <= 0xdfff) {
              throw "unpaired low surrogate in JSON string";
            } else {
              out += String.fromCharCode(cp);
            }
            break;
          }
          default:
            throw "invalid JSON escape";
        }
      } else if (c >= 0xd800 && c <= 0xdbff) {
        if (i + 1 >= n) throw "unpaired high surrogate";
        const lo = txt.charCodeAt(i + 1);
        if (lo < 0xdc00 || lo > 0xdfff) throw "invalid surrogate pair";
        out += txt.slice(i, i + 2);
        i += 2;
      } else if (c >= 0xdc00 && c <= 0xdfff) {
        throw "unpaired low surrogate";
      } else {
        out += txt[i++];
      }
    }
    throw "unterminated JSON string";
  }

  function parseNum() {
    const start = i;
    if (txt.charCodeAt(i) === 0x2d) i++;
    if (i >= n) throw "invalid JSON number";
    if (txt.charCodeAt(i) === 0x30) {
      i++;
      if (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) {
        throw "leading zero in JSON number";
      }
    } else if (txt.charCodeAt(i) >= 0x31 && txt.charCodeAt(i) <= 0x39) {
      i++;
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    } else {
      throw "invalid JSON number";
    }
    if (i < n && txt.charCodeAt(i) === 0x2e) {
      i++;
      if (i >= n || txt.charCodeAt(i) < 0x30 || txt.charCodeAt(i) > 0x39) throw "invalid fraction in JSON number";
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    }
    if (i < n && (txt.charCodeAt(i) === 0x65 || txt.charCodeAt(i) === 0x45)) {
      i++;
      if (i < n && (txt.charCodeAt(i) === 0x2b || txt.charCodeAt(i) === 0x2d)) i++;
      if (i >= n || txt.charCodeAt(i) < 0x30 || txt.charCodeAt(i) > 0x39) throw "invalid exponent in JSON number";
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    }
    const raw = txt.slice(start, i);
    return _fariBrand("json", { kind: "number", value: Number(raw), raw });
  }

  function parseVal(depth) {
    skipWs();
    if (i >= n) throw "unexpected end of JSON";
    const c = txt.charCodeAt(i);
    if (c === 0x6e && txt.startsWith("null", i)) {
      bumpNode(depth);
      i += 4;
      return _FARI_JSON_NULL;
    }
    if (c === 0x74 && txt.startsWith("true", i)) {
      bumpNode(depth);
      i += 4;
      return _fariBrand("json", { kind: "bool", value: true });
    }
    if (c === 0x66 && txt.startsWith("false", i)) {
      bumpNode(depth);
      i += 5;
      return _fariBrand("json", { kind: "bool", value: false });
    }
    if (c === 0x22) {
      bumpNode(depth);
      return _fariBrand("json", { kind: "string", value: parseStr() });
    }
    if (c === 0x2d || (c >= 0x30 && c <= 0x39)) {
      bumpNode(depth);
      return parseNum();
    }
    if (c === 0x5b) {
      bumpNode(depth);
      i++;
      skipWs();
      const arr = [];
      if (i < n && txt.charCodeAt(i) === 0x5d) {
        i++;
        return _fariBrand("json", { kind: "array", value: arr });
      }
      while (true) {
        arr.push(parseVal(depth + 1));
        skipWs();
        if (i >= n) throw "unclosed JSON array";
        const sep = txt.charCodeAt(i);
        if (sep === 0x2c) {
          i++;
          continue;
        }
        if (sep === 0x5d) {
          i++;
          return _fariBrand("json", { kind: "array", value: arr });
        }
        throw "expected ',' or ']' in JSON array";
      }
    }
    if (c === 0x7b) {
      bumpNode(depth);
      i++;
      skipWs();
      const entries = [];
      const seen = new Set();
      if (i < n && txt.charCodeAt(i) === 0x7d) {
        i++;
        return _fariBrand("json", { kind: "object", entries });
      }
      while (true) {
        skipWs();
        if (i >= n || txt.charCodeAt(i) !== 0x22) throw "expected JSON object key";
        const key = parseStr();
        if (seen.has(key)) throw "duplicate JSON object key: " + key;
        seen.add(key);
        skipWs();
        if (i >= n || txt.charCodeAt(i) !== 0x3a) throw "expected ':' after JSON object key";
        i++;
        const v = parseVal(depth + 1);
        entries.push([key, v]);
        skipWs();
        if (i >= n) throw "unclosed JSON object";
        const sep = txt.charCodeAt(i);
        if (sep === 0x2c) {
          i++;
          continue;
        }
        if (sep === 0x7d) {
          i++;
          entries.sort((a, b) => _fariCmpStr(a[0], b[0]));
          return _fariBrand("json", { kind: "object", entries });
        }
        throw "expected ',' or '}' in JSON object";
      }
    }
    throw "unexpected JSON token";
  }

  const root = parseVal(1);
  skipWs();
  if (i !== n) throw "trailing characters after JSON value";
  return root;
}

function _fariResolveSchema(sch) {
  let cur = sch;
  const seen = new Set();
  while (cur && cur.kind === "Named") {
    if (seen.has(cur.name)) _fariFail("F5-TYPE", "cyclic type schema " + cur.name);
    seen.add(cur.name);
    cur = _FARI_TYPES[cur.name];
  }
  return cur;
}

function _fariJsonRawToken(raw) {
  return { __fariRawNum: raw };
}

function _fariJsonSerialize(node) {
  if (node === null || node === undefined) return "null";
  if (typeof node === "boolean") return node ? "true" : "false";
  if (typeof node === "number") {
    if (!Number.isFinite(node)) throw "non-finite JSON number";
    return Object.is(node, -0) ? "0" : JSON.stringify(node);
  }
  if (typeof node === "string") {
    _fariUtf8Encode(node);
    return JSON.stringify(node);
  }
  if (Array.isArray(node)) {
    return "[" + node.map(_fariJsonSerialize).join(",") + "]";
  }
  if (typeof node === "object") {
    if (typeof node.__fariRawNum === "string") return node.__fariRawNum;
    const keys = Object.keys(node).sort(_fariCmpStr);
    const parts = [];
    for (const k of keys) {
      const v = node[k];
      if (v === undefined) continue;
      _fariUtf8Encode(k);
      parts.push(JSON.stringify(k) + ":" + _fariJsonSerialize(v));
    }
    return "{" + parts.join(",") + "}";
  }
  throw "unsupported JSON encode value";
}

function _fariToJsonPlain(val, schema) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (_fariBrandOf(val) === "json") {
    if (val.kind === "missing" || val.kind === "null") return null;
    if (val.kind === "bool" || val.kind === "string") return val.value;
    if (val.kind === "number") {
      if (typeof val.raw === "string" && val.raw !== "") return _fariJsonRawToken(val.raw);
      return val.value;
    }
    if (val.kind === "array") return val.value.map((el) => _fariToJsonPlain(el, null));
    if (val.kind === "object") {
      const obj = Object.create(null);
      for (const [k, v] of val.entries) {
        obj[k] = _fariToJsonPlain(v, null);
      }
      return obj;
    }
  }
  if (_fariBrandOf(val) === "presence") {
    if (val.state === "missing" || val.state === "null") return null;
    return _fariToJsonPlain(val.value, s && s.kind === "JsonPresence" ? s.elem : null);
  }
  if (!s) {
    if (val === null || val === undefined) return null;
    if (typeof val === "bigint") return _fariJsonRawToken(val.toString());
    if (val instanceof Uint8Array) return Array.from(val);
    if (Array.isArray(val)) return val.map((x) => _fariToJsonPlain(x, null));
    return val;
  }
  switch (s.kind) {
    case "Unit": return null;
    case "Bool": case "Int8": case "Int16": case "Int32": case "UInt8": case "UInt16": case "UInt32": case "Float64": case "Utf8":
      return val;
    case "Int64": case "UInt64":
      return _fariJsonRawToken(typeof val === "bigint" ? val.toString() : String(val));
    case "Fixed":
      return _fariJsonRawToken(_fariFixedToDecimal(val));
    case "Timestamp": case "Duration":
      return _fariJsonRawToken(val.value.toString());
    case "Bytes":
      return _fariBytesHexEncode(val, 0, 0, "plain", null);
    case "Seq":
      return val.map((x) => _fariToJsonPlain(x, s.elem));
    case "Set": case "Queue":
      return val.items.map((x) => _fariToJsonPlain(x, s.elem));
    case "PQueue":
      return val.items.map((x) => [_fariToJsonPlain(x.elem, s.elem), _fariToJsonPlain(x.prio, s.priority)]);
    case "Map": {
      const obj = Object.create(null);
      for (const [k, v] of val.entries) {
        const ks = typeof k === "string" ? k : (typeof k === "bigint" ? k.toString() : String(k));
        obj[ks] = _fariToJsonPlain(v, s.elem);
      }
      return obj;
    }
    case "Option":
      return val.tag === "some" ? _fariToJsonPlain(val.value, s.elem) : null;
    case "Result":
      return val.ok ? { ok: _fariToJsonPlain(val.value, s.elem) } : { err: _fariToJsonPlain(val.error, s.err) };
    case "JsonPresence":
      if (val.state === "missing" || val.state === "null") return null;
      return _fariToJsonPlain(val.value, s.elem);
    case "Tuple":
      return s.elems.map((elS, i) => _fariToJsonPlain(val[i], elS));
    case "Record": {
      const obj = Object.create(null);
      const sorted = s.fields.slice().sort((a, b) => _fariCmpStr(a.jsonName, b.jsonName));
      for (const f of sorted) {
        const fv = val[f.name];
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence" && fv && fv.state === "missing") {
          continue;
        }
        if (f.omitIfMissing && fs && fs.kind === "Option" && (!fv || fv.tag !== "some")) {
          continue;
        }
        const enc = _fariToJsonPlain(fv, f.type);
        if (enc !== undefined) obj[f.jsonName] = enc;
      }
      return obj;
    }
    case "Choice": {
      const vname = _fariChoiceVariant(val);
      const vdef = s.variants.find((vd) => vd.name === vname);
      const obj = Object.create(null);
      obj["variant"] = vname;
      if (vdef) {
        for (const f of vdef.fields) {
          const fv = val[f.name];
          const fs = _fariResolveSchema(f.type);
          if (fs && fs.kind === "JsonPresence" && fv && fv.state === "missing") continue;
          if (f.omitIfMissing && fs && fs.kind === "Option" && (!fv || fv.tag !== "some")) continue;
          const enc = _fariToJsonPlain(fv, f.type);
          if (enc !== undefined) obj[f.jsonName] = enc;
        }
      }
      return obj;
    }
    default:
      return _fariToJsonPlain(val, null);
  }
}

function _fariJsonEncode(val, valSchema, targetKind, outMax, errVal) {
  try {
    const plain = _fariToJsonPlain(val, valSchema);
    const txt = _fariJsonSerialize(plain);
    const bytes = _fariUtf8Encode(txt);
    if (outMax > 0 && bytes.length > outMax) return _fariErr(errVal);
    return targetKind === "Bytes" ? _fariOk(bytes) : _fariOk(txt);
  } catch (_) {
    return _fariErr(errVal);
  }
}

function _fariDecodeJsonAst(ast, schema) {
  const s = _fariResolveSchema(schema);
  if (!s) throw "unresolved target schema";
  if (s.kind === "JsonValue") {
    if (!ast || ast.kind === "missing") throw "JsonValue cannot hold Missing";
    _fariValidateJsonVal(ast, 1, s.maxDepth || 0, { count: 0 }, s.max || 0, "json_decode");
    return ast;
  }
  if (s.kind === "JsonPresence") {
    if (!ast || ast.kind === "missing") return _fariBrand("presence", { state: "missing" });
    if (ast.kind === "null") return _fariBrand("presence", { state: "null" });
    return _fariBrand("presence", { state: "value", value: _fariDecodeJsonAst(ast, s.elem) });
  }
  if (!ast || ast.kind === "missing") throw "missing required value";
  switch (s.kind) {
    case "Unit":
      if (ast.kind !== "null") throw "expected null for Unit";
      return null;
    case "Bool":
      if (ast.kind !== "bool") throw "expected bool";
      return ast.value;
    case "Int8": case "Int16": case "Int32": case "Int64":
    case "UInt8": case "UInt16": case "UInt32": case "UInt64": {
      if (ast.kind !== "number") throw "expected JSON number for " + s.kind;
      let big;
      if (typeof ast.raw === "string" && ast.raw !== "") {
        if (!/^-?[0-9]+$/.test(ast.raw)) throw "expected integer JSON number";
        big = BigInt(ast.raw);
      } else {
        if (!Number.isInteger(ast.value) || !Number.isSafeInteger(ast.value)) throw "expected safe integer number";
        big = BigInt(ast.value);
      }
      return _fariFitInt(s.kind, big, "checked");
    }
    case "Float64":
      if (ast.kind !== "number") throw "expected number";
      return _fariFloatGuard(ast.value, s.nan, s.inf);
    case "Utf8": {
      if (ast.kind !== "string") throw "expected string";
      const bl = _fariUtf8Encode(ast.value).length;
      if (bl < s.min || (s.max > 0 && bl > s.max)) throw "string byte length out of bounds";
      return ast.value;
    }
    case "Bytes": {
      if (ast.kind !== "string") throw "expected JSON hex string for Bytes";
      const res = _fariBytesHexDecode(ast.value, s.min, s.max, "hex");
      if (!res.ok) throw "invalid hex bytes";
      return res.value;
    }
    case "Fixed": {
      if (ast.kind !== "number") throw "expected JSON number for Fixed";
      const lex = (typeof ast.raw === "string" && ast.raw !== "") ? ast.raw : String(ast.value);
      return _fariFixedFromDecimalStr(lex, s.scale, s.precision, s.rounding || "half_even", "checked");
    }
    case "Timestamp": case "Duration": {
      if (ast.kind !== "number") throw "expected JSON integer for " + s.kind;
      const lex = (typeof ast.raw === "string" && ast.raw !== "") ? ast.raw : String(ast.value);
      if (!/^-?[0-9]+$/.test(lex)) throw "expected integer time value";
      return _fariTimeMake(s.kind === "Timestamp" ? "timestamp" : "duration", BigInt(lex), s.unit);
    }
    case "Option":
      if (ast.kind === "null") return _fariNone();
      return _fariSome(_fariDecodeJsonAst(ast, s.elem));
    case "Result": {
      if (ast.kind !== "object" || ast.entries.length !== 1) throw "expected single-key Result object";
      const [k, v] = ast.entries[0];
      if (k === "ok") return _fariOk(_fariDecodeJsonAst(v, s.elem));
      if (k === "err") return _fariErr(_fariDecodeJsonAst(v, s.err));
      throw "expected Result key ok or err";
    }
    case "Seq": {
      if (ast.kind !== "array") throw "expected JSON array for Seq";
      if (ast.value.length < s.min || (s.max > 0 && ast.value.length > s.max)) throw "Seq length out of bounds";
      return ast.value.map((el) => _fariDecodeJsonAst(el, s.elem));
    }
    case "Map": {
      if (ast.kind !== "object") throw "expected JSON object for Map";
      if (s.max > 0 && ast.entries.length > s.max) throw "Map length exceeds max";
      let m = _fariMapNew(s.max, s.key);
      for (const [k, v] of ast.entries) {
        const kv = _fariDecodeJsonAst(_fariBrand("json", { kind: "string", value: k }), s.key);
        m = _fariMapPut(m, kv, _fariDecodeJsonAst(v, s.elem), s.max, "plain", null, s.key);
      }
      return m;
    }
    case "Set": {
      if (ast.kind !== "array") throw "expected JSON array for Set";
      let st = _fariSetNew(s.max, s.elem);
      for (const item of ast.value) st = _fariSetAdd(st, _fariDecodeJsonAst(item, s.elem), s.max, "plain", null, s.elem);
      return st;
    }
    case "Queue": {
      if (ast.kind !== "array") throw "expected JSON array for Queue";
      let q = _fariQueueNew(s.max);
      for (const item of ast.value) q = _fariQueuePush(q, _fariDecodeJsonAst(item, s.elem), s.max, "plain", null);
      return q;
    }
    case "PQueue": {
      if (ast.kind !== "array") throw "expected JSON array for PQueue";
      const cmpSch = s.priority || s.elem;
      let pq = _fariPQueueNew(s.max, s.order || "asc", cmpSch);
      const hasPrio = Boolean(s.priority);
      for (const item of ast.value) {
        if (hasPrio) {
          if (item.kind !== "array" || item.value.length !== 2) throw "expected [elem, prio] item";
          pq = _fariPQueuePush(pq, _fariDecodeJsonAst(item.value[0], s.elem), _fariDecodeJsonAst(item.value[1], s.priority), true, s.max, "plain", null, cmpSch);
        } else {
          pq = _fariPQueuePush(pq, _fariDecodeJsonAst(item, s.elem), null, false, s.max, "plain", null, cmpSch);
        }
      }
      return pq;
    }
    case "Tuple": {
      if (ast.kind !== "array" || ast.value.length !== s.elems.length) throw "expected Tuple array";
      return s.elems.map((es, i) => _fariDecodeJsonAst(ast.value[i], es));
    }
    case "Record": {
      if (ast.kind !== "object") throw "expected JSON object for Record";
      const map = new Map(ast.entries);
      const out = {};
      for (const f of s.fields) {
        const rawF = map.get(f.jsonName) || _FARI_JSON_MISSING;
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence") {
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        } else if (f.omitIfMissing && fs && fs.kind === "Option" && rawF.kind === "missing") {
          out[f.name] = _fariNone();
        } else {
          if (rawF.kind === "missing") throw "missing field " + f.jsonName;
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        }
      }
      return _fariBrand("record", out);
    }
    case "Choice": {
      if (ast.kind !== "object") throw "expected JSON object for Choice";
      const map = new Map(ast.entries);
      const varN = map.get("variant");
      if (!varN || varN.kind !== "string") throw "missing Choice.variant";
      const vdef = s.variants.find((vd) => vd.name === varN.value);
      if (!vdef) throw "unknown Choice variant " + varN.value;
      const hasTagJsonField = vdef.fields.some((f) => f.jsonName === "tag");
      if (map.has("tag") && !hasTagJsonField) throw "undeclared Choice alias tag";
      const hasTagField = vdef.fields.some((f) => f.name === "tag");
      const out = hasTagField ? { __tag: vdef.tag } : { tag: vdef.name, __tag: vdef.tag };
      for (const f of vdef.fields) {
        const rawF = map.get(f.jsonName) || _FARI_JSON_MISSING;
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence") {
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        } else if (f.omitIfMissing && fs && fs.kind === "Option" && rawF.kind === "missing") {
          out[f.name] = _fariNone();
        } else {
          if (rawF.kind === "missing") throw "missing variant field " + f.jsonName;
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        }
      }
      return _fariChoiceBrand(vdef.name, out);
    }
    default:
      throw "unsupported decode schema " + s.kind;
  }
}

function _fariJsonDecode(input, targetSchema, errVal) {
  try {
    let ast;
    if (_fariBrandOf(input) === "json") {
      ast = input;
    } else {
      let txt = input;
      if (input instanceof Uint8Array) {
        txt = _fariUtf8DecodeStrict(input);
        if (txt === null) return _fariErr(errVal);
      }
      const s = _fariResolveSchema(targetSchema);
      const maxD = s && s.kind === "JsonValue" ? (s.maxDepth || 0) : 0;
      const maxN = s && s.kind === "JsonValue" ? (s.max || 0) : 0;
      ast = _fariParseJsonAst(txt, maxD, maxN);
    }
    return _fariOk(_fariDecodeJsonAst(ast, targetSchema));
  } catch (_) {
    return _fariErr(errVal);
  }
}

function _fariJsonLookupField(val, field) {
  if (_fariBrandOf(val) !== "json") _fariFail("F5-JSON", "expected JsonValue");
  if (val.kind !== "object") return _FARI_JSON_MISSING;
  for (const [k, v] of val.entries) {
    if (k === field) return v;
  }
  return _FARI_JSON_MISSING;
}

function _fariJsonPresenceOf(val, field, hasField, elemSchema) {
  const target = hasField ? _fariJsonLookupField(val, field) : val;
  if (_fariBrandOf(target) !== "json") _fariFail("F5-JSON", "expected JsonValue");
  if (target.kind === "missing") return _fariBrand("presence", { state: "missing" });
  if (target.kind === "null") return _fariBrand("presence", { state: "null" });
  try {
    const decoded = elemSchema ? _fariDecodeJsonAst(target, elemSchema) : target;
    return _fariBrand("presence", { state: "value", value: decoded });
  } catch (e) {
    _fariFail("F5-JSON", String(e));
  }
}

function _fariJsonGetField(val, field, outKind, elemSchema) {
  const f = _fariJsonLookupField(val, field);
  if (outKind === "JsonPresence") return _fariJsonPresenceOf(f, "", false, elemSchema);
  if (outKind === "Option") {
    if (f.kind === "missing" || f.kind === "null") return _fariNone();
    try {
      return _fariSome(elemSchema ? _fariDecodeJsonAst(f, elemSchema) : f);
    } catch (_) {
      return _fariNone();
    }
  }
  if (f.kind === "missing" || f.kind === "null") return _FARI_JSON_NULL;
  return f;
}

function _fariValidateJsonVal(val, depth, maxDepth, nodesRef, maxNodes, path) {
  if (!val || typeof val !== "object" || _fariBrandOf(val) !== "json") {
    _fariFail("F5-TYPE", path + ": expected JsonValue");
  }
  if (val.kind === "missing") {
    _fariFail("F5-TYPE", path + ": JsonValue cannot hold Missing (use JsonPresence)");
  }
  nodesRef.count++;
  if (maxDepth > 0 && depth > maxDepth) _fariFail("F5-BOUND", path + ": json maxDepth exceeded");
  if (maxNodes > 0 && nodesRef.count > maxNodes) _fariFail("F5-BOUND", path + ": json maxNodes exceeded");
  switch (val.kind) {
    case "null":
      return;
    case "bool":
      if (typeof val.value !== "boolean") _fariFail("F5-TYPE", path + ": invalid JsonBool");
      return;
    case "number":
      if (typeof val.raw === "string" && val.raw !== "") {
        if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/.test(val.raw)) {
          _fariFail("F5-JSON", path + ": invalid JsonNumber");
        }
      } else if (typeof val.value !== "number" || !Number.isFinite(val.value)) {
        _fariFail("F5-JSON", path + ": non-finite JsonNumber");
      }
      return;
    case "string":
      _fariUtf8Encode(val.value);
      return;
    case "array":
      if (!Array.isArray(val.value)) _fariFail("F5-TYPE", path + ": expected array");
      for (let i = 0; i < val.value.length; i++) {
        _fariValidateJsonVal(val.value[i], depth + 1, maxDepth, nodesRef, maxNodes, path + "[" + i + "]");
      }
      return;
    case "object":
      if (!Array.isArray(val.entries)) _fariFail("F5-TYPE", path + ": expected object entries");
      for (let i = 0; i < val.entries.length; i++) {
        const pair = val.entries[i];
        if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== "string") {
          _fariFail("F5-TYPE", path + ": invalid object entry");
        }
        _fariUtf8Encode(pair[0]);
        _fariValidateJsonVal(pair[1], depth + 1, maxDepth, nodesRef, maxNodes, path + "." + pair[0]);
      }
      return;
    default:
      _fariFail("F5-TYPE", path + ": invalid JsonKind " + val.kind);
  }
}

function _fariValidate(schema, val, path) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (!s) return val;
  switch (s.kind) {
    case "Unit":
      if (val !== null && val !== undefined) _fariFail("F5-TYPE", path + ": expected Unit (null)");
      return null;
    case "Never":
      _fariFail("F5-TYPE", path + ": cannot inhabit Never");
    case "Bool":
      if (typeof val !== "boolean") _fariFail("F5-TYPE", path + ": expected boolean");
      return val;
    case "Int8": case "Int16": case "Int32": case "UInt8": case "UInt16": case "UInt32": {
      if (typeof val !== "number" || !Number.isFinite(val) || !Number.isInteger(val)) {
        _fariFail("F5-TYPE", path + ": expected " + s.kind + " integer number");
      }
      const lim = _FARI_INT_LIMITS[s.kind];
      const big = BigInt(val);
      if (big < lim.min || big > lim.max) _fariFail("F5-ARITH-OVERFLOW", path + ": " + s.kind + " out of range");
      return val;
    }
    case "Int64": case "UInt64": {
      if (typeof val !== "bigint") _fariFail("F5-TYPE", path + ": expected BigInt for " + s.kind);
      const lim = _FARI_INT_LIMITS[s.kind];
      if (val < lim.min || val > lim.max) _fariFail("F5-ARITH-OVERFLOW", path + ": " + s.kind + " out of range");
      return val;
    }
    case "Fixed": {
      if (!val || typeof val !== "object" || typeof val.value !== "bigint") {
        _fariFail("F5-TYPE", path + ": expected Fixed");
      }
      if (val.scale !== s.scale) _fariFail("F5-TYPE", path + ": Fixed scale mismatch");
      _fariFixedMake(val.value, s.scale, s.precision, "checked");
      return val;
    }
    case "Float64":
      return _fariFloatGuard(val, s.nan, s.inf);
    case "Timestamp": case "Duration": {
      const wantK = s.kind === "Timestamp" ? "timestamp" : "duration";
      if (!val || typeof val !== "object" || val.kind !== wantK || typeof val.value !== "bigint" || !_FARI_TIME_NS[val.unit]) {
        _fariFail("F5-TYPE", path + ": expected " + s.kind);
      }
      if (s.unit && val.unit !== s.unit) _fariFail("F5-UNIT", path + ": unit mismatch " + val.unit + " vs " + s.unit);
      _fariFitInt("Int64", val.value, "checked");
      return val;
    }
    case "Utf8": {
      if (typeof val !== "string") _fariFail("F5-TYPE", path + ": expected string");
      const bl = _fariUtf8Encode(val).length;
      if (bl < s.min || (s.max > 0 && bl > s.max)) {
        _fariFail("F5-BOUND", path + ": utf8 byte length " + bl + " outside [" + s.min + ", " + s.max + "]");
      }
      return val;
    }
    case "Bytes":
      if (!(val instanceof Uint8Array)) _fariFail("F5-TYPE", path + ": expected Uint8Array");
      if (val.length < s.min || (s.max > 0 && val.length > s.max)) {
        _fariFail("F5-BOUND", path + ": bytes length " + val.length + " outside [" + s.min + ", " + s.max + "]");
      }
      return val;
    case "Seq":
      if (!Array.isArray(val)) _fariFail("F5-TYPE", path + ": expected Array for Seq");
      if (val.length < s.min || (s.max > 0 && val.length > s.max)) {
        _fariFail("F5-BOUND", path + ": seq length " + val.length + " outside [" + s.min + ", " + s.max + "]");
      }
      for (let i = 0; i < val.length; i++) _fariValidate(s.elem, val[i], path + "[" + i + "]");
      return val;
    case "Map":
      if (!val || typeof val !== "object" || val.kind !== "map" || !Array.isArray(val.entries)) {
        _fariFail("F5-TYPE", path + ": expected Map");
      }
      if (s.max > 0 && val.entries.length > s.max) _fariFail("F5-BOUND", path + ": map length exceeds max " + s.max);
      for (let i = 0; i < val.entries.length; i++) {
        const p = val.entries[i];
        if (!Array.isArray(p) || p.length !== 2) _fariFail("F5-TYPE", path + ": invalid Map entry");
        _fariValidate(s.key, p[0], path + ".key[" + i + "]");
        _fariValidate(s.elem, p[1], path + ".val[" + i + "]");
      }
      return val;
    case "Set":
      if (!val || typeof val !== "object" || val.kind !== "set" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Set");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": set length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "Queue":
      if (!val || typeof val !== "object" || val.kind !== "queue" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Queue");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": queue length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "PQueue":
      if (!val || typeof val !== "object" || val.kind !== "pqueue" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected PQueue");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": pqueue length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) {
        const it = val.items[i];
        _fariValidate(s.elem, it && it.elem, path + "[" + i + "].elem");
        if (s.priority) _fariValidate(s.priority, it && it.prio, path + "[" + i + "].prio");
      }
      return val;
    case "Arena":
      if (!val || typeof val !== "object" || val.kind !== "arena" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Arena");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": arena length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "Ref":
      if (!val || typeof val !== "object" || val.kind !== "ref" || typeof val.arena !== "string" || typeof val.index !== "number" || !Number.isInteger(val.index) || val.index < 0) {
        _fariFail("F5-TYPE", path + ": expected Ref");
      }
      return val;
    case "Option":
      if (!val || typeof val !== "object" || (val.tag !== "none" && val.tag !== "some")) {
        _fariFail("F5-TYPE", path + ": expected Option");
      }
      if (val.tag === "some") _fariValidate(s.elem, val.value, path + ".some");
      return val;
    case "Result":
      if (!val || typeof val !== "object" || typeof val.ok !== "boolean") {
        _fariFail("F5-TYPE", path + ": expected Result");
      }
      if (val.ok) _fariValidate(s.elem, val.value, path + ".ok");
      else _fariValidate(s.err, val.error, path + ".err");
      return val;
    case "JsonPresence":
      if (!val || typeof val !== "object" || (val.state !== "missing" && val.state !== "null" && val.state !== "value")) {
        _fariFail("F5-TYPE", path + ": expected JsonPresence");
      }
      if (val.state === "value") _fariValidate(s.elem, val.value, path + ".value");
      return val;
    case "JsonValue":
      _fariValidateJsonVal(val, 1, s.maxDepth || 0, { count: 0 }, s.max || 0, path);
      return val;
    case "Tuple":
      if (!Array.isArray(val) || val.length !== s.elems.length) {
        _fariFail("F5-TYPE", path + ": expected Tuple of length " + s.elems.length);
      }
      for (let i = 0; i < s.elems.length; i++) _fariValidate(s.elems[i], val[i], path + "[" + i + "]");
      return val;
    case "Record":
      if (!val || typeof val !== "object" || Array.isArray(val)) {
        _fariFail("F5-TYPE", path + ": expected Record object");
      }
      for (const f of s.fields) {
        if (!Object.prototype.hasOwnProperty.call(val, f.name)) {
          _fariFail("F5-TYPE", path + ": missing record field " + f.name);
        }
        _fariValidate(f.type, val[f.name], path + "." + f.name);
      }
      return val;
    case "Choice": {
      const vname = _fariChoiceVariant(val);
      if (!val || typeof val !== "object" || Array.isArray(val) || typeof vname !== "string") {
        _fariFail("F5-TYPE", path + ": expected Choice object");
      }
      const vdef = s.variants.find((vd) => vd.name === vname);
      if (!vdef) _fariFail("F5-TYPE", path + ": unknown Choice variant " + vname);
      for (const f of vdef.fields) {
        if (!Object.prototype.hasOwnProperty.call(val, f.name)) {
          _fariFail("F5-TYPE", path + ": missing variant field " + f.name);
        }
        _fariValidate(f.type, val[f.name], path + "." + vname + "." + f.name);
      }
      return val;
    }
    case "Closure":
      if (!val || typeof val !== "object" || val.__closure !== true) {
        _fariFail("F5-TYPE", path + ": expected Closure");
      }
      return val;
    default:
      return val;
  }
}

const _FARI_MAX_LOOP_STEPS = 65536n;
const _FARI_MAX_ALLOC_BYTES = 16777216n;

const _FARI_SCH_0 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_3 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":256};
const _FARI_SCH_5 = {"kind":"UInt64"};
const _FARI_SCH_6 = {"kind":"Int32"};
const _FARI_SCH_7 = {"kind":"Bool"};
const _FARI_SCH_8 = {"kind":"Seq","min":0,"max":2048,"elem":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["ScaleMetrics"] = {"kind":"Record","name":"ScaleMetrics","fields":[{"name":"uiScale","jsonName":"uiScale","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"containerW","jsonName":"containerW","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"viewH","jsonName":"viewH","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"t","jsonName":"t","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cardWMin","jsonName":"cardWMin","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cardWMax","jsonName":"cardWMax","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cardH","jsonName":"cardH","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"baseWMin","jsonName":"baseWMin","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"baseWMax","jsonName":"baseWMax","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"singleCapW","jsonName":"singleCapW","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"denseLrMin","jsonName":"denseLrMin","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"baseLrMin","jsonName":"baseLrMin","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"baseLrMax","jsonName":"baseLrMax","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"gapX","jsonName":"gapX","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"gapY","jsonName":"gapY","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"subRowGap","jsonName":"subRowGap","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"lrGapX","jsonName":"lrGapX","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"lrGapXBranch","jsonName":"lrGapXBranch","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"lrGapY","jsonName":"lrGapY","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"wideInfo","jsonName":"wideInfo","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"maxAutoK","jsonName":"maxAutoK","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};
_FARI_TYPES["DockConstants"] = {"kind":"Record","name":"DockConstants","fields":[{"name":"stem_h","jsonName":"stem_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"gap","jsonName":"gap","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"stack_pad","jsonName":"stack_pad","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"single_w","jsonName":"single_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"single_h","jsonName":"single_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"task_w","jsonName":"task_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"task_h","jsonName":"task_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"task_gap_x","jsonName":"task_gap_x","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"task_gap_y","jsonName":"task_gap_y","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"drawer_pad","jsonName":"drawer_pad","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"drawer_hdr","jsonName":"drawer_hdr","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"drawer_prog_h","jsonName":"drawer_prog_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"pager_h","jsonName":"pager_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"folded_hdr","jsonName":"folded_hdr","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"folded_row_h","jsonName":"folded_row_h","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"folded_row_gap","jsonName":"folded_row_gap","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["DockBranchPageInfo"] = {"kind":"Record","name":"DockBranchPageInfo","fields":[{"name":"page_count","jsonName":"page_count","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"page","jsonName":"page","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"page_start","jsonName":"page_start","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"page_end","jsonName":"page_end","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"pager_h","jsonName":"pager_h","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["Size2D"] = {"kind":"Record","name":"Size2D","fields":[{"name":"w","jsonName":"w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"h","jsonName":"h","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["LayoutSlotWidths"] = {"kind":"Record","name":"LayoutSlotWidths","fields":[{"name":"base_w","jsonName":"base_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"dense_w","jsonName":"dense_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cluster_w","jsonName":"cluster_w","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["EdgeGeometryValues"] = {"kind":"Record","name":"EdgeGeometryValues","fields":[{"name":"is_lr","jsonName":"is_lr","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"is_sibling","jsonName":"is_sibling","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"x1","jsonName":"x1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y1","jsonName":"y1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"x2","jsonName":"x2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y2","jsonName":"y2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"dx_or_dy","jsonName":"dx_or_dy","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"right_side","jsonName":"right_side","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"lane","jsonName":"lane","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"sx","jsonName":"sx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"sy","jsonName":"sy","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"tx","jsonName":"tx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"ty","jsonName":"ty","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"lx","jsonName":"lx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"ly","jsonName":"ly","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};
_FARI_TYPES["SpatialBounds"] = {"kind":"Record","name":"SpatialBounds","fields":[{"name":"cx0","jsonName":"cx0","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cy0","jsonName":"cy0","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cx1","jsonName":"cx1","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"cy1","jsonName":"cy1","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"overflow","jsonName":"overflow","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["FanClusterDecision"] = {"kind":"Record","name":"FanClusterDecision","fields":[{"name":"cluster","jsonName":"cluster","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"use_cool","jsonName":"use_cool","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"fixed_bucket","jsonName":"fixed_bucket","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function clamp_f64(lo, v, hi) {
  lo = _fariValidate(_FARI_SCH_0, lo, "lo");
  v = _fariValidate(_FARI_SCH_0, v, "v");
  hi = _fariValidate(_FARI_SCH_0, hi, "hi");
  const _fari_op_1 = v;
  let _fari_if_2;
  if (_fariFloatRel("<", _fari_op_1, lo, "canonical")) {
    _fari_if_2 = lo;
  } else {
    const _fari_op_3 = v;
    let _fari_if_4;
    if (_fariFloatRel(">", _fari_op_3, hi, "canonical")) {
      _fari_if_4 = hi;
    } else {
      _fari_if_4 = v;
    }
    _fari_if_2 = _fari_if_4;
  }
  return _fari_if_2;
}

function lerp_f64(a, b, f) {
  a = _fariValidate(_FARI_SCH_0, a, "a");
  b = _fariValidate(_FARI_SCH_0, b, "b");
  f = _fariValidate(_FARI_SCH_0, f, "f");
  const _fari_op_5 = a;
  const _fari_op_6 = b;
  const _fari_op_7 = _fariFloatGuard((_fari_op_6) - (a), "canonical", "reject");
  return _fariFloatGuard((_fari_op_5) + (_fariFloatGuard((_fari_op_7) * (f), "canonical", "reject")), "canonical", "reject");
}

function round_pos_i32(x) {
  x = _fariValidate(_FARI_SCH_0, x, "x");
  const _fari_op_8 = x;
  if (_fariFloatRel("<=", _fari_op_8, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    return 0;
  }
  const _fari_op_9 = x;
  const _fari_call_10 = floor_i32(_fariFloatGuard((_fari_op_9) + (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject"));
  return _fari_call_10;
}

function floor_i32(x) {
  x = _fariValidate(_FARI_SCH_0, x, "x");
  const t = _fariCastNumeric(x, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_11 = _fariCastNumeric(t, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  let _fari_if_12;
  if (_fariFloatRel(">", _fari_op_11, x, "canonical")) {
    const _fari_op_13 = t;
    _fari_if_12 = _fariIntSub("Int32", _fari_op_13, 1, "checked");
  } else {
    _fari_if_12 = t;
  }
  return _fari_if_12;
}

function ceil_i32(x) {
  x = _fariValidate(_FARI_SCH_0, x, "x");
  const t = _fariCastNumeric(x, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_14 = _fariCastNumeric(t, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  let _fari_if_15;
  if (_fariFloatRel("<", _fari_op_14, x, "canonical")) {
    const _fari_op_16 = t;
    _fari_if_15 = _fariIntAdd("Int32", _fari_op_16, 1, "checked");
  } else {
    _fari_if_15 = t;
  }
  return _fari_if_15;
}

function normalize_ui_scale(raw_lower_clean) {
  raw_lower_clean = _fariValidate(_FARI_SCH_1, raw_lower_clean, "raw_lower_clean");
  const _fari_op_17 = raw_lower_clean;
  let _fari_or_18 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_17, "100"))) {
    const _fari_op_19 = raw_lower_clean;
    _fari_or_18 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_19, "125"));
  }
  let _fari_or_20 = true;
  if (!(_fari_or_18)) {
    const _fari_op_21 = raw_lower_clean;
    _fari_or_20 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_21, "150"));
  }
  if (_fari_or_20) {
    const _fari_op_22 = raw_lower_clean;
    return _fariStrByteSlice(_fari_op_22, 0n, 16n, 0, 16, "plain", null);
  }
  return "auto";
}

function normalize_progress_style(raw_lower) {
  raw_lower = _fariValidate(_FARI_SCH_1, raw_lower, "raw_lower");
  const _fari_ms_23 = raw_lower;
  let _fari_mr_24 = undefined;
  let _fari_mmatched_25 = false;
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "breakout")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "studio")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "studio";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "pulse")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "pulse";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "equalizer")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "equalizer";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "hatch")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "hatch";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_23, "charge")) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "charge";
      }
    }
  }
  if (!_fari_mmatched_25) {
    if (true) {
      if (true) {
        _fari_mmatched_25 = true;
        _fari_mr_24 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_25) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_24;
}

function normalize_dock_prog_bucket(raw_lower) {
  raw_lower = _fariValidate(_FARI_SCH_1, raw_lower, "raw_lower");
  const _fari_ms_26 = raw_lower;
  let _fari_mr_27 = undefined;
  let _fari_mmatched_28 = false;
  if (!_fari_mmatched_28) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_26, "ok")) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "ok";
      }
    }
  }
  if (!_fari_mmatched_28) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_26, "running")) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "running";
      }
    }
  }
  if (!_fari_mmatched_28) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_26, "waiting")) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "running";
      }
    }
  }
  if (!_fari_mmatched_28) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_26, "blocked")) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "blocked";
      }
    }
  }
  if (!_fari_mmatched_28) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_26, "failed")) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "failed";
      }
    }
  }
  if (!_fari_mmatched_28) {
    if (true) {
      if (true) {
        _fari_mmatched_28 = true;
        _fari_mr_27 = "pending";
      }
    }
  }
  if (!_fari_mmatched_28) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_27;
}

function dock_prog_rank(b) {
  b = _fariValidate(_FARI_SCH_2, b, "b");
  const _fari_ms_29 = b;
  let _fari_mr_30 = undefined;
  let _fari_mmatched_31 = false;
  if (!_fari_mmatched_31) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_29, "failed")) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 5;
      }
    }
  }
  if (!_fari_mmatched_31) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_29, "blocked")) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 4;
      }
    }
  }
  if (!_fari_mmatched_31) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_29, "running")) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 3;
      }
    }
  }
  if (!_fari_mmatched_31) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_29, "pending")) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 2;
      }
    }
  }
  if (!_fari_mmatched_31) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_29, "ok")) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 1;
      }
    }
  }
  if (!_fari_mmatched_31) {
    if (true) {
      if (true) {
        _fari_mmatched_31 = true;
        _fari_mr_30 = 0;
      }
    }
  }
  if (!_fari_mmatched_31) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_30;
}

function dock_prog_color(b) {
  b = _fariValidate(_FARI_SCH_2, b, "b");
  const _fari_ms_32 = b;
  let _fari_mr_33 = undefined;
  let _fari_mmatched_34 = false;
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "ok")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--ok-fg, #42ffc0)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "running")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--active-fg, #c097ff)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "review")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--review-fg, #ffcf4b)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "waiting")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--waiting-fg, #a3afc7)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "waiting_hold")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--hold-fg, #aab8d6)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "needs_input")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--input-fg, #ff9551)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "recovering")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--recover-fg, #31f6e1)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "blocked")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--warn-fg, #ff9c42)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_32, "failed")) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "var(--stripe-err, #ff536d)";
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (true) {
      if (true) {
        _fari_mmatched_34 = true;
        _fari_mr_33 = "color-mix(in srgb, var(--ink-muted, #a0a4bd) 24%, transparent)";
      }
    }
  }
  if (!_fari_mmatched_34) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_33;
}

function dock_constants() {
  const _fari_rec_35 = _fariBrand("record", { stem_h: 16, gap: 10, stack_pad: 8, single_w: 228, single_h: 56, task_w: 186, task_h: 64, task_gap_x: 20, task_gap_y: 10, drawer_pad: 10, drawer_hdr: 28, drawer_prog_h: 10, pager_h: 26, folded_hdr: 32, folded_row_h: 28, folded_row_gap: 5 });
  return _fari_rec_35;
}

function is_dock_acronym(lo) {
  lo = _fariValidate(_FARI_SCH_1, lo, "lo");
  const _fari_ms_36 = lo;
  let _fari_mr_37 = undefined;
  let _fari_mmatched_38 = false;
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "ui")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "sse")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "mcp")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "api")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "db")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "wal")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "sql")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "sha")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "json")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "html")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "css")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "js")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "id")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "url")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "uri")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "bft")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "sod")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "wtu")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "rtt")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "ls")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "dag")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "v2")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "v3")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "pr")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "cl")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "vfs")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "rpc")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "cpu")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "gpu")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "io")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "e2e")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "qa")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_36, "cli")) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = true;
      }
    }
  }
  if (!_fari_mmatched_38) {
    if (true) {
      if (true) {
        _fari_mmatched_38 = true;
        _fari_mr_37 = false;
      }
    }
  }
  if (!_fari_mmatched_38) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_37;
}

function special_dock_word(lo) {
  lo = _fariValidate(_FARI_SCH_3, lo, "lo");
  const _fari_op_39 = lo;
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_39, "sqlite")) {
    return "SQLite";
  }
  const _fari_op_40 = lo;
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_40, "lsclient")) {
    return "LSClient";
  }
  return "";
}

function strip_task_title_prefix(s) {
  s = _fariValidate(_FARI_SCH_4, s, "s");
  if (_fariRegexMatch("^[Vv][2-3][\\u{9}-\\u{a}\\u{c}-\\u{d} \\-_]+", s, 256, 512)) {
    return s;
  }
  const _fari_op_41 = s;
  const out = _fariRegexReplace("^[A-Za-z][0-9]+[A-Za-z]?[\\u{9}-\\u{a}\\u{c}-\\u{d} \\-_]+", _fari_op_41, "", 256, 512, 513, "plain", null);
  const _fari_op_42 = out;
  const stripped = _fariStrByteSlice(_fari_op_42, 0n, 256n, 0, 256, "plain", null);
  const _fari_op_43 = _fariStrScalarLen(stripped);
  let _fari_if_44;
  if ((_fariCmpTyped(_FARI_SCH_5, _fari_op_43, 2n) >= 0)) {
    _fari_if_44 = stripped;
  } else {
    _fari_if_44 = s;
  }
  return _fari_if_44;
}

function expanded_branch_page_info(total_tasks, raw_page) {
  total_tasks = _fariValidate(_FARI_SCH_6, total_tasks, "total_tasks");
  raw_page = _fariValidate(_FARI_SCH_6, raw_page, "raw_page");
  const win = 24;
  const _fari_op_45 = total_tasks;
  const _fari_op_46 = _fariIntAdd("Int32", _fari_op_45, win, "checked");
  const _fari_op_47 = _fariIntSub("Int32", _fari_op_46, 1, "checked");
  const page_count_raw = _fariIntDiv("Int32", _fari_op_47, win, "checked");
  const _fari_op_48 = page_count_raw;
  let _fari_if_49;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_48, 1) < 0)) {
    _fari_if_49 = 1;
  } else {
    _fari_if_49 = page_count_raw;
  }
  const page_count = _fari_if_49;
  const _fari_op_50 = raw_page;
  let _fari_if_51;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_50, 0) < 0)) {
    _fari_if_51 = 0;
  } else {
    _fari_if_51 = raw_page;
  }
  const p0 = _fari_if_51;
  const _fari_op_52 = p0;
  let _fari_if_53;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_52, page_count) >= 0)) {
    const _fari_op_54 = page_count;
    _fari_if_53 = _fariIntSub("Int32", _fari_op_54, 1, "checked");
  } else {
    _fari_if_53 = p0;
  }
  const page = _fari_if_53;
  const _fari_op_55 = page;
  const page_start = _fariIntMul("Int32", _fari_op_55, win, "checked");
  const _fari_op_56 = page_start;
  const p_end_raw = _fariIntAdd("Int32", _fari_op_56, win, "checked");
  const _fari_op_57 = p_end_raw;
  let _fari_if_58;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_57, total_tasks) > 0)) {
    _fari_if_58 = total_tasks;
  } else {
    _fari_if_58 = p_end_raw;
  }
  const page_end = _fari_if_58;
  const _fari_op_59 = page_count;
  let _fari_if_60;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_59, 1) > 0)) {
    _fari_if_60 = 32;
  } else {
    _fari_if_60 = 0;
  }
  const pager_h = _fari_if_60;
  const _fari_op_61 = page_count;
  const _fari_op_62 = page;
  const _fari_op_63 = page_start;
  const _fari_op_64 = page_end;
  const _fari_rec_65 = _fariBrand("record", { page_count: _fari_op_61, page: _fari_op_62, page_start: _fari_op_63, page_end: _fari_op_64, pager_h: pager_h });
  return _fari_rec_65;
}

function folded_dock_dimensions(count, open, max_w) {
  count = _fariValidate(_FARI_SCH_6, count, "count");
  open = _fariValidate(_FARI_SCH_7, open, "open");
  max_w = _fariValidate(_FARI_SCH_6, max_w, "max_w");
  const _fari_op_66 = max_w;
  let _fari_if_67;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_66, 264) > 0)) {
    _fari_if_67 = max_w;
  } else {
    _fari_if_67 = 264;
  }
  const fw = _fari_if_67;
  let _fari_if_68;
  if (open) {
    const _fari_op_69 = count;
    let _fari_if_70;
    if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_69, 1) > 0)) {
      const _fari_op_71 = count;
      const _fari_op_72 = _fariIntSub("Int32", _fari_op_71, 1, "checked");
      _fari_if_70 = _fariIntMul("Int32", _fari_op_72, 5, "checked");
    } else {
      _fari_if_70 = 0;
    }
    const gaps = _fari_if_70;
    const _fari_op_73 = count;
    const _fari_op_74 = _fariIntAdd("Int32", 6, _fariIntMul("Int32", _fari_op_73, 28, "checked"), "checked");
    _fari_if_68 = _fariIntAdd("Int32", _fari_op_74, gaps, "checked");
  } else {
    _fari_if_68 = 8;
  }
  const extra_open = _fari_if_68;
  const _fari_op_75 = fw;
  const _fari_rec_76 = _fariBrand("record", { w: _fari_op_75, h: _fariIntAdd("Int32", 32, extra_open, "checked") });
  return _fari_rec_76;
}

function expanded_branch_size(min_w, max_row_w, prog_h, body_h) {
  min_w = _fariValidate(_FARI_SCH_6, min_w, "min_w");
  max_row_w = _fariValidate(_FARI_SCH_6, max_row_w, "max_row_w");
  prog_h = _fariValidate(_FARI_SCH_6, prog_h, "prog_h");
  body_h = _fariValidate(_FARI_SCH_6, body_h, "body_h");
  const pad2 = 20;
  const hdr = 28;
  const _fari_op_77 = max_row_w;
  const raw_w = _fariIntAdd("Int32", _fari_op_77, pad2, "checked");
  const _fari_op_78 = raw_w;
  let _fari_if_79;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_78, min_w) > 0)) {
    _fari_if_79 = raw_w;
  } else {
    _fari_if_79 = min_w;
  }
  const _fari_op_80 = _fari_if_79;
  const _fari_op_81 = pad2;
  const _fari_op_82 = _fariIntAdd("Int32", _fari_op_81, hdr, "checked");
  const _fari_op_83 = _fariIntAdd("Int32", _fari_op_82, prog_h, "checked");
  const _fari_rec_84 = _fariBrand("record", { w: _fari_op_80, h: _fariIntAdd("Int32", _fari_op_83, body_h, "checked") });
  return _fari_rec_84;
}

function option_c_scale_metrics(container_w, view_h, ui_scale) {
  container_w = _fariValidate(_FARI_SCH_0, container_w, "container_w");
  view_h = _fariValidate(_FARI_SCH_0, view_h, "view_h");
  ui_scale = _fariValidate(_FARI_SCH_2, ui_scale, "ui_scale");
  const _fari_op_85 = container_w;
  let _fari_if_86;
  if (_fariFloatRel(">", _fari_op_85, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_86 = container_w;
  } else {
    _fari_if_86 = _fariFloatGuard(0, "canonical", "reject");
  }
  const w = _fari_if_86;
  const _fari_op_87 = view_h;
  let _fari_if_88;
  if (_fariFloatRel(">", _fari_op_87, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_88 = view_h;
  } else {
    _fari_if_88 = _fariFloatGuard(0, "canonical", "reject");
  }
  const h = _fari_if_88;
  const _fari_op_89 = w;
  let _fari_and_90 = false;
  if (_fariFloatRel("<=", _fari_op_89, _fariFloatGuard(520, "canonical", "reject"), "canonical")) {
    const _fari_op_91 = ui_scale;
    _fari_and_90 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_91, "auto"));
  }
  if (_fari_and_90) {
    const _fari_op_92 = ui_scale;
    const _fari_op_93 = w;
    const _fari_op_94 = h;
    const _fari_op_95 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_rec_96 = _fariBrand("record", { uiScale: _fari_op_92, containerW: _fari_op_93, viewH: _fari_op_94, t: _fari_op_95, cardWMin: 212, cardWMax: 256, cardH: 114, baseWMin: 166, baseWMax: 220, singleCapW: 296, denseLrMin: 216, baseLrMin: 172, baseLrMax: 212, gapX: 14, gapY: 34, subRowGap: 14, lrGapX: 44, lrGapXBranch: 82, lrGapY: 16, wideInfo: false, maxAutoK: _fariFloatGuard(1, "canonical", "reject") });
    return _fari_rec_96;
  }
  const _fari_op_97 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_98 = w;
  const _fari_op_99 = _fariFloatGuard((_fari_op_98) - (_fariFloatGuard(1100, "canonical", "reject")), "canonical", "reject");
  const _fari_op_100 = _fariFloatDiv(_fari_op_99, _fariFloatGuard(1700, "canonical", "reject"), "canonical", "reject");
  const _fari_call_101 = clamp_f64(_fari_op_97, _fari_op_100, _fariFloatGuard(1, "canonical", "reject"));
  const base_t = _fari_call_101;
  const _fari_op_102 = base_t;
  let _fari_if_103;
  if (_fariFloatRel(">", _fari_op_102, _fariFloatGuard(0.55, "canonical", "reject"), "canonical")) {
    _fari_if_103 = base_t;
  } else {
    _fari_if_103 = _fariFloatGuard(0.55, "canonical", "reject");
  }
  const t_125 = _fari_if_103;
  const _fari_op_104 = ui_scale;
  let _fari_if_105;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_104, "100")) {
    _fari_if_105 = _fariFloatGuard(0, "canonical", "reject");
  } else {
    const _fari_op_106 = ui_scale;
    let _fari_if_107;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_106, "125")) {
      _fari_if_107 = t_125;
    } else {
      const _fari_op_108 = ui_scale;
      let _fari_if_109;
      if (_fariEqTyped(_FARI_SCH_2, _fari_op_108, "150")) {
        _fari_if_109 = _fariFloatGuard(1, "canonical", "reject");
      } else {
        _fari_if_109 = base_t;
      }
      _fari_if_107 = _fari_if_109;
    }
    _fari_if_105 = _fari_if_107;
  }
  const t = _fari_if_105;
  const _fari_op_110 = _fariFloatGuard(1, "canonical", "reject");
  const _fari_op_111 = t;
  const c_auto = _fariFloatGuard((_fari_op_110) + (_fariFloatGuard((_fari_op_111) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_112 = c_auto;
  let _fari_if_113;
  if (_fariFloatRel("<", _fari_op_112, _fariFloatGuard(1.5, "canonical", "reject"), "canonical")) {
    _fari_if_113 = c_auto;
  } else {
    _fari_if_113 = _fariFloatGuard(1.5, "canonical", "reject");
  }
  const k_auto = _fari_if_113;
  const _fari_op_114 = ui_scale;
  let _fari_if_115;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_114, "100")) {
    _fari_if_115 = _fariFloatGuard(1, "canonical", "reject");
  } else {
    const _fari_op_116 = ui_scale;
    let _fari_if_117;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_116, "125")) {
      _fari_if_117 = _fariFloatGuard(1.35, "canonical", "reject");
    } else {
      const _fari_op_118 = ui_scale;
      let _fari_if_119;
      if (_fariEqTyped(_FARI_SCH_2, _fari_op_118, "150")) {
        _fari_if_119 = _fariFloatGuard(1.58, "canonical", "reject");
      } else {
        _fari_if_119 = k_auto;
      }
      _fari_if_117 = _fari_if_119;
    }
    _fari_if_115 = _fari_if_117;
  }
  const max_auto_raw = _fari_if_115;
  const _fari_op_120 = t;
  const _fari_call_121 = round_pos_i32(_fariFloatGuard((_fari_op_120) * (_fariFloatGuard(10000, "canonical", "reject")), "canonical", "reject"));
  const t_q = _fari_call_121;
  const _fari_op_122 = _fariCastNumeric(t_q, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const t_rounded = _fariFloatDiv(_fari_op_122, _fariFloatGuard(10000, "canonical", "reject"), "canonical", "reject");
  const _fari_op_123 = max_auto_raw;
  const _fari_call_124 = round_pos_i32(_fariFloatGuard((_fari_op_123) * (_fariFloatGuard(1000, "canonical", "reject")), "canonical", "reject"));
  const k_q = _fari_call_124;
  const _fari_op_125 = _fariCastNumeric(k_q, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const k_rounded = _fariFloatDiv(_fari_op_125, _fariFloatGuard(1000, "canonical", "reject"), "canonical", "reject");
  const _fari_op_126 = ui_scale;
  const _fari_op_127 = w;
  const _fari_op_128 = h;
  const _fari_op_129 = t_rounded;
  const _fari_op_130 = _fariFloatGuard(212, "canonical", "reject");
  const _fari_op_131 = _fariFloatGuard(256, "canonical", "reject");
  const _fari_call_132 = lerp_f64(_fari_op_130, _fari_op_131, t);
  const _fari_call_133 = round_pos_i32(_fari_call_132);
  const _fari_op_134 = _fari_call_133;
  const _fari_op_135 = _fariFloatGuard(256, "canonical", "reject");
  const _fari_op_136 = _fariFloatGuard(320, "canonical", "reject");
  const _fari_call_137 = lerp_f64(_fari_op_135, _fari_op_136, t);
  const _fari_call_138 = round_pos_i32(_fari_call_137);
  const _fari_op_139 = _fari_call_138;
  const _fari_op_140 = _fariFloatGuard(114, "canonical", "reject");
  const _fari_op_141 = _fariFloatGuard(138, "canonical", "reject");
  const _fari_call_142 = lerp_f64(_fari_op_140, _fari_op_141, t);
  const _fari_call_143 = round_pos_i32(_fari_call_142);
  const _fari_op_144 = _fari_call_143;
  const _fari_op_145 = _fariFloatGuard(166, "canonical", "reject");
  const _fari_op_146 = _fariFloatGuard(190, "canonical", "reject");
  const _fari_call_147 = lerp_f64(_fari_op_145, _fari_op_146, t);
  const _fari_call_148 = round_pos_i32(_fari_call_147);
  const _fari_op_149 = _fari_call_148;
  const _fari_op_150 = _fariFloatGuard(220, "canonical", "reject");
  const _fari_op_151 = _fariFloatGuard(252, "canonical", "reject");
  const _fari_call_152 = lerp_f64(_fari_op_150, _fari_op_151, t);
  const _fari_call_153 = round_pos_i32(_fari_call_152);
  const _fari_op_154 = _fari_call_153;
  const _fari_op_155 = _fariFloatGuard(296, "canonical", "reject");
  const _fari_op_156 = _fariFloatGuard(320, "canonical", "reject");
  const _fari_call_157 = lerp_f64(_fari_op_155, _fari_op_156, t);
  const _fari_call_158 = round_pos_i32(_fari_call_157);
  const _fari_op_159 = _fari_call_158;
  const _fari_op_160 = _fariFloatGuard(216, "canonical", "reject");
  const _fari_op_161 = _fariFloatGuard(256, "canonical", "reject");
  const _fari_call_162 = lerp_f64(_fari_op_160, _fari_op_161, t);
  const _fari_call_163 = round_pos_i32(_fari_call_162);
  const _fari_op_164 = _fari_call_163;
  const _fari_op_165 = _fariFloatGuard(172, "canonical", "reject");
  const _fari_op_166 = _fariFloatGuard(196, "canonical", "reject");
  const _fari_call_167 = lerp_f64(_fari_op_165, _fari_op_166, t);
  const _fari_call_168 = round_pos_i32(_fari_call_167);
  const _fari_op_169 = _fari_call_168;
  const _fari_op_170 = _fariFloatGuard(212, "canonical", "reject");
  const _fari_op_171 = _fariFloatGuard(244, "canonical", "reject");
  const _fari_call_172 = lerp_f64(_fari_op_170, _fari_op_171, t);
  const _fari_call_173 = round_pos_i32(_fari_call_172);
  const _fari_op_174 = _fari_call_173;
  const _fari_op_175 = _fariFloatGuard(14, "canonical", "reject");
  const _fari_op_176 = _fariFloatGuard(20, "canonical", "reject");
  const _fari_call_177 = lerp_f64(_fari_op_175, _fari_op_176, t);
  const _fari_call_178 = round_pos_i32(_fari_call_177);
  const _fari_op_179 = _fari_call_178;
  const _fari_op_180 = _fariFloatGuard(34, "canonical", "reject");
  const _fari_op_181 = _fariFloatGuard(42, "canonical", "reject");
  const _fari_call_182 = lerp_f64(_fari_op_180, _fari_op_181, t);
  const _fari_call_183 = round_pos_i32(_fari_call_182);
  const _fari_op_184 = _fari_call_183;
  const _fari_op_185 = _fariFloatGuard(14, "canonical", "reject");
  const _fari_op_186 = _fariFloatGuard(18, "canonical", "reject");
  const _fari_call_187 = lerp_f64(_fari_op_185, _fari_op_186, t);
  const _fari_call_188 = round_pos_i32(_fari_call_187);
  const _fari_op_189 = _fari_call_188;
  const _fari_op_190 = _fariFloatGuard(44, "canonical", "reject");
  const _fari_op_191 = _fariFloatGuard(56, "canonical", "reject");
  const _fari_call_192 = lerp_f64(_fari_op_190, _fari_op_191, t);
  const _fari_call_193 = round_pos_i32(_fari_call_192);
  const _fari_op_194 = _fari_call_193;
  const _fari_op_195 = _fariFloatGuard(82, "canonical", "reject");
  const _fari_op_196 = _fariFloatGuard(96, "canonical", "reject");
  const _fari_call_197 = lerp_f64(_fari_op_195, _fari_op_196, t);
  const _fari_call_198 = round_pos_i32(_fari_call_197);
  const _fari_op_199 = _fari_call_198;
  const _fari_op_200 = _fariFloatGuard(16, "canonical", "reject");
  const _fari_op_201 = _fariFloatGuard(20, "canonical", "reject");
  const _fari_call_202 = lerp_f64(_fari_op_200, _fari_op_201, t);
  const _fari_call_203 = round_pos_i32(_fari_call_202);
  const _fari_op_204 = _fari_call_203;
  const _fari_op_205 = t;
  const _fari_op_206 = _fariFloatRel(">=", _fari_op_205, _fariFloatGuard(0.25, "canonical", "reject"), "canonical");
  const _fari_rec_207 = _fariBrand("record", { uiScale: _fari_op_126, containerW: _fari_op_127, viewH: _fari_op_128, t: _fari_op_129, cardWMin: _fari_op_134, cardWMax: _fari_op_139, cardH: _fari_op_144, baseWMin: _fari_op_149, baseWMax: _fari_op_154, singleCapW: _fari_op_159, denseLrMin: _fari_op_164, baseLrMin: _fari_op_169, baseLrMax: _fari_op_174, gapX: _fari_op_179, gapY: _fari_op_184, subRowGap: _fari_op_189, lrGapX: _fari_op_194, lrGapXBranch: _fari_op_199, lrGapY: _fari_op_204, wideInfo: _fari_op_206, maxAutoK: k_rounded });
  return _fari_rec_207;
}

function compute_max_per_row(w, has_dense, pad, metrics_t, card_w_min, gap) {
  w = _fariValidate(_FARI_SCH_0, w, "w");
  has_dense = _fariValidate(_FARI_SCH_7, has_dense, "has_dense");
  pad = _fariValidate(_FARI_SCH_6, pad, "pad");
  metrics_t = _fariValidate(_FARI_SCH_0, metrics_t, "metrics_t");
  card_w_min = _fariValidate(_FARI_SCH_6, card_w_min, "card_w_min");
  gap = _fariValidate(_FARI_SCH_6, gap, "gap");
  const _fari_op_208 = pad;
  const p2 = _fariCastNumeric(_fariIntMul("Int32", _fari_op_208, 2, "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const g = _fariCastNumeric(gap, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_209 = w;
  const usable_raw = _fariFloatGuard((_fari_op_209) - (p2), "canonical", "reject");
  const _fari_op_210 = usable_raw;
  let _fari_if_211;
  if (_fariFloatRel(">", _fari_op_210, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_211 = usable_raw;
  } else {
    _fari_if_211 = _fariFloatGuard(0, "canonical", "reject");
  }
  const usable = _fari_if_211;
  if (has_dense) {
    const _fari_op_212 = _fariFloatGuard(236, "canonical", "reject");
    const _fari_op_213 = _fariFloatGuard(300, "canonical", "reject");
    const _fari_call_214 = lerp_f64(_fari_op_212, _fari_op_213, metrics_t);
    const _fari_call_215 = round_pos_i32(_fari_call_214);
    const target_w = _fariCastNumeric(_fari_call_215, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
    const min_w = _fariCastNumeric(card_w_min, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
    const _fari_op_216 = metrics_t;
    let _fari_if_217;
    if (_fariFloatRel("==", _fari_op_216, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_217 = _fariFloatGuard(452, "canonical", "reject");
    } else {
      const _fari_op_218 = min_w;
      const _fari_op_219 = _fariFloatGuard((_fari_op_218) * (_fariFloatGuard(2, "canonical", "reject")), "canonical", "reject");
      const _fari_op_220 = _fariFloatGuard((_fari_op_219) + (g), "canonical", "reject");
      _fari_if_217 = _fariFloatGuard((_fari_op_220) + (p2), "canonical", "reject");
    }
    const c1 = _fari_if_217;
    const _fari_op_221 = metrics_t;
    let _fari_if_222;
    if (_fariFloatRel("==", _fari_op_221, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_222 = _fariFloatGuard(690, "canonical", "reject");
    } else {
      const _fari_op_223 = min_w;
      const _fari_op_224 = _fariFloatGuard((_fari_op_223) * (_fariFloatGuard(3, "canonical", "reject")), "canonical", "reject");
      const _fari_op_225 = g;
      const _fari_op_226 = _fariFloatGuard((_fari_op_224) + (_fariFloatGuard((_fari_op_225) * (_fariFloatGuard(2, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
      _fari_if_222 = _fariFloatGuard((_fari_op_226) + (p2), "canonical", "reject");
    }
    const c2 = _fari_if_222;
    const _fari_op_227 = metrics_t;
    let _fari_if_228;
    if (_fariFloatRel("==", _fari_op_227, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_228 = _fariFloatGuard(940, "canonical", "reject");
    } else {
      const _fari_op_229 = target_w;
      const _fari_op_230 = _fariFloatGuard((_fari_op_229) * (_fariFloatGuard(4, "canonical", "reject")), "canonical", "reject");
      const _fari_op_231 = g;
      const _fari_op_232 = _fariFloatGuard((_fari_op_230) + (_fariFloatGuard((_fari_op_231) * (_fariFloatGuard(3, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
      _fari_if_228 = _fariFloatGuard((_fari_op_232) + (p2), "canonical", "reject");
    }
    const c3 = _fari_if_228;
    const _fari_op_233 = w;
    if (_fariFloatRel("<", _fari_op_233, c1, "canonical")) {
      return 1;
    }
    const _fari_op_234 = w;
    if (_fariFloatRel("<", _fari_op_234, c2, "canonical")) {
      return 2;
    }
    const _fari_op_235 = w;
    if (_fariFloatRel("<", _fari_op_235, c3, "canonical")) {
      return 3;
    }
    const _fari_op_236 = usable;
    const _fari_op_237 = _fariFloatGuard((_fari_op_236) + (g), "canonical", "reject");
    const _fari_op_238 = target_w;
    const _fari_call_239 = floor_i32(_fariFloatDiv(_fari_op_237, _fariFloatGuard((_fari_op_238) + (g), "canonical", "reject"), "canonical", "reject"));
    const cols = _fari_call_239;
    const _fari_op_240 = cols;
    let _fari_if_241;
    if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_240, 4) > 0)) {
      _fari_if_241 = cols;
    } else {
      _fari_if_241 = 4;
    }
    const at_least4 = _fari_if_241;
    const _fari_op_242 = at_least4;
    let _fari_if_243;
    if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_242, 5) < 0)) {
      _fari_if_243 = at_least4;
    } else {
      _fari_if_243 = 5;
    }
    return _fari_if_243;
  }
  const _fari_op_244 = _fariFloatGuard(196, "canonical", "reject");
  const _fari_op_245 = _fariFloatGuard(232, "canonical", "reject");
  const _fari_call_246 = lerp_f64(_fari_op_244, _fari_op_245, metrics_t);
  const _fari_call_247 = round_pos_i32(_fari_call_246);
  const target_w_2 = _fariCastNumeric(_fari_call_247, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_248 = w;
  if (_fariFloatRel("<", _fari_op_248, _fariFloatGuard(368, "canonical", "reject"), "canonical")) {
    return 1;
  }
  const _fari_op_249 = w;
  if (_fariFloatRel("<", _fari_op_249, _fariFloatGuard(590, "canonical", "reject"), "canonical")) {
    return 2;
  }
  const _fari_op_250 = w;
  if (_fariFloatRel("<", _fari_op_250, _fariFloatGuard(860, "canonical", "reject"), "canonical")) {
    return 3;
  }
  const _fari_op_251 = usable;
  const _fari_op_252 = _fariFloatGuard((_fari_op_251) + (g), "canonical", "reject");
  const _fari_op_253 = target_w_2;
  const _fari_call_254 = floor_i32(_fariFloatDiv(_fari_op_252, _fariFloatGuard((_fari_op_253) + (g), "canonical", "reject"), "canonical", "reject"));
  const cols_2 = _fari_call_254;
  const _fari_op_255 = cols_2;
  let _fari_if_256;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_255, 4) > 0)) {
    _fari_if_256 = cols_2;
  } else {
    _fari_if_256 = 4;
  }
  const at_least4_2 = _fari_if_256;
  const _fari_op_257 = at_least4_2;
  let _fari_if_258;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_257, 5) < 0)) {
    _fari_if_258 = at_least4_2;
  } else {
    _fari_if_258 = 5;
  }
  return _fari_if_258;
}

function cluster_node_height(metrics_t) {
  metrics_t = _fariValidate(_FARI_SCH_0, metrics_t, "metrics_t");
  const _fari_op_259 = _fariFloatGuard(56, "canonical", "reject");
  const _fari_op_260 = _fariFloatGuard(62, "canonical", "reject");
  const _fari_call_261 = lerp_f64(_fari_op_259, _fari_op_260, metrics_t);
  const _fari_call_262 = round_pos_i32(_fari_call_261);
  return _fari_call_262;
}

function lr_slot_widths(container_w, cols, pad, gap_x, base_lr_min, base_lr_max, dense_lr_min, card_w_max, metrics_t) {
  container_w = _fariValidate(_FARI_SCH_0, container_w, "container_w");
  cols = _fariValidate(_FARI_SCH_6, cols, "cols");
  pad = _fariValidate(_FARI_SCH_6, pad, "pad");
  gap_x = _fariValidate(_FARI_SCH_6, gap_x, "gap_x");
  base_lr_min = _fariValidate(_FARI_SCH_6, base_lr_min, "base_lr_min");
  base_lr_max = _fariValidate(_FARI_SCH_6, base_lr_max, "base_lr_max");
  dense_lr_min = _fariValidate(_FARI_SCH_6, dense_lr_min, "dense_lr_min");
  card_w_max = _fariValidate(_FARI_SCH_6, card_w_max, "card_w_max");
  metrics_t = _fariValidate(_FARI_SCH_0, metrics_t, "metrics_t");
  const _fari_op_263 = cols;
  let _fari_if_264;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_263, 1) < 0)) {
    _fari_if_264 = 1;
  } else {
    _fari_if_264 = cols;
  }
  const cols_clamped = _fari_if_264;
  const _fari_op_265 = container_w;
  const _fari_op_266 = pad;
  const _fari_op_267 = _fariFloatGuard((_fari_op_265) - (_fariCastNumeric(_fariIntMul("Int32", _fari_op_266, 2, "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject")), "canonical", "reject");
  const _fari_op_268 = gap_x;
  const _fari_op_269 = cols_clamped;
  const _fari_op_270 = _fariFloatGuard((_fari_op_267) - (_fariCastNumeric(_fariIntMul("Int32", _fari_op_268, _fariIntSub("Int32", _fari_op_269, 1, "checked"), "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject")), "canonical", "reject");
  const _fari_call_271 = floor_i32(_fariFloatDiv(_fari_op_270, _fariCastNumeric(cols_clamped, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject"));
  const avail = _fari_call_271;
  const _fari_op_272 = avail;
  let _fari_if_273;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_272, base_lr_min) > 0)) {
    _fari_if_273 = avail;
  } else {
    _fari_if_273 = base_lr_min;
  }
  const b0 = _fari_if_273;
  const _fari_op_274 = b0;
  let _fari_if_275;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_274, base_lr_max) < 0)) {
    _fari_if_275 = b0;
  } else {
    _fari_if_275 = base_lr_max;
  }
  const base_w = _fari_if_275;
  const _fari_op_276 = avail;
  let _fari_if_277;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_276, dense_lr_min) > 0)) {
    _fari_if_277 = avail;
  } else {
    _fari_if_277 = dense_lr_min;
  }
  const d0 = _fari_if_277;
  const _fari_op_278 = d0;
  let _fari_if_279;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_278, card_w_max) < 0)) {
    _fari_if_279 = d0;
  } else {
    _fari_if_279 = card_w_max;
  }
  const dense_w = _fari_if_279;
  const _fari_op_280 = _fariFloatGuard(212, "canonical", "reject");
  const _fari_op_281 = _fariFloatGuard(248, "canonical", "reject");
  const _fari_call_282 = lerp_f64(_fari_op_280, _fari_op_281, metrics_t);
  const _fari_call_283 = round_pos_i32(_fari_call_282);
  const cl_lerp = _fari_call_283;
  const _fari_op_284 = cl_lerp;
  let _fari_if_285;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_284, card_w_max) < 0)) {
    _fari_if_285 = cl_lerp;
  } else {
    _fari_if_285 = card_w_max;
  }
  const cl0 = _fari_if_285;
  const _fari_op_286 = cl0;
  let _fari_if_287;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_286, base_w) > 0)) {
    _fari_if_287 = cl0;
  } else {
    _fari_if_287 = base_w;
  }
  const cluster_w = _fari_if_287;
  const _fari_op_288 = base_w;
  const _fari_op_289 = dense_w;
  const _fari_rec_290 = _fariBrand("record", { base_w: _fari_op_288, dense_w: _fari_op_289, cluster_w: cluster_w });
  return _fari_rec_290;
}

function td_slot_widths(w, pad, gap_x, m, has_dense, single_cap_w, base_w_min, base_w_max, card_w_min, card_w_max) {
  w = _fariValidate(_FARI_SCH_6, w, "w");
  pad = _fariValidate(_FARI_SCH_6, pad, "pad");
  gap_x = _fariValidate(_FARI_SCH_6, gap_x, "gap_x");
  m = _fariValidate(_FARI_SCH_6, m, "m");
  has_dense = _fariValidate(_FARI_SCH_7, has_dense, "has_dense");
  single_cap_w = _fariValidate(_FARI_SCH_6, single_cap_w, "single_cap_w");
  base_w_min = _fariValidate(_FARI_SCH_6, base_w_min, "base_w_min");
  base_w_max = _fariValidate(_FARI_SCH_6, base_w_max, "base_w_max");
  card_w_min = _fariValidate(_FARI_SCH_6, card_w_min, "card_w_min");
  card_w_max = _fariValidate(_FARI_SCH_6, card_w_max, "card_w_max");
  const _fari_op_291 = w;
  const _fari_op_292 = pad;
  const _fari_op_293 = _fariIntSub("Int32", _fari_op_291, _fariIntMul("Int32", _fari_op_292, 2, "checked"), "checked");
  const _fari_op_294 = gap_x;
  const _fari_op_295 = m;
  const avail = _fariIntSub("Int32", _fari_op_293, _fariIntMul("Int32", _fari_op_294, _fariIntSub("Int32", _fari_op_295, 1, "checked"), "checked"), "checked");
  const _fari_op_296 = _fariCastNumeric(avail, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_call_297 = floor_i32(_fariFloatDiv(_fari_op_296, _fariCastNumeric(m, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject"));
  const raw_slot = _fari_call_297;
  const _fari_op_298 = w;
  const _fari_op_299 = pad;
  const inner_w = _fariIntSub("Int32", _fari_op_298, _fariIntMul("Int32", _fari_op_299, 2, "checked"), "checked");
  const _fari_op_300 = single_cap_w;
  let _fari_if_301;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_300, inner_w) < 0)) {
    _fari_if_301 = single_cap_w;
  } else {
    _fari_if_301 = inner_w;
  }
  const cap_single = _fari_if_301;
  const _fari_op_302 = m;
  let _fari_if_303;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_302, 1)) {
    _fari_if_303 = cap_single;
  } else {
    let _fari_if_304;
    if (has_dense) {
      _fari_if_304 = card_w_max;
    } else {
      _fari_if_304 = base_w_max;
    }
    _fari_if_303 = _fari_if_304;
  }
  const cap_w = _fari_if_303;
  const _fari_op_305 = raw_slot;
  let _fari_if_306;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_305, base_w_min) > 0)) {
    _fari_if_306 = raw_slot;
  } else {
    _fari_if_306 = base_w_min;
  }
  const b0 = _fari_if_306;
  const _fari_op_307 = b0;
  let _fari_if_308;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_307, cap_w) < 0)) {
    _fari_if_308 = b0;
  } else {
    _fari_if_308 = cap_w;
  }
  const base_w = _fari_if_308;
  const _fari_op_309 = inner_w;
  let _fari_if_310;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_309, 212) > 0)) {
    _fari_if_310 = inner_w;
  } else {
    _fari_if_310 = 212;
  }
  const d_inner = _fari_if_310;
  const _fari_op_311 = card_w_min;
  let _fari_if_312;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_311, d_inner) < 0)) {
    _fari_if_312 = card_w_min;
  } else {
    _fari_if_312 = d_inner;
  }
  const dense_min = _fari_if_312;
  const _fari_op_313 = m;
  let _fari_if_314;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_313, 1)) {
    _fari_if_314 = cap_single;
  } else {
    _fari_if_314 = card_w_max;
  }
  const dense_cap = _fari_if_314;
  const _fari_op_315 = dense_min;
  let _fari_if_316;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_315, dense_cap) > 0)) {
    _fari_if_316 = dense_min;
  } else {
    _fari_if_316 = dense_cap;
  }
  const d_hi = _fari_if_316;
  const _fari_op_317 = dense_min;
  let _fari_if_318;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_317, raw_slot) > 0)) {
    _fari_if_318 = dense_min;
  } else {
    _fari_if_318 = raw_slot;
  }
  const d_lo = _fari_if_318;
  const _fari_op_319 = d_hi;
  let _fari_if_320;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_319, d_lo) < 0)) {
    _fari_if_320 = d_hi;
  } else {
    _fari_if_320 = d_lo;
  }
  const dense_w = _fari_if_320;
  const _fari_op_321 = card_w_max;
  let _fari_if_322;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_321, d_inner) < 0)) {
    _fari_if_322 = card_w_max;
  } else {
    _fari_if_322 = d_inner;
  }
  const cl_min = _fari_if_322;
  const _fari_op_323 = m;
  let _fari_if_324;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_323, 1)) {
    _fari_if_324 = cap_single;
  } else {
    _fari_if_324 = card_w_max;
  }
  const cl_cap = _fari_if_324;
  const _fari_op_325 = cl_min;
  let _fari_if_326;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_325, cl_cap) > 0)) {
    _fari_if_326 = cl_min;
  } else {
    _fari_if_326 = cl_cap;
  }
  const cl_hi = _fari_if_326;
  const _fari_op_327 = cl_min;
  let _fari_if_328;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_327, raw_slot) > 0)) {
    _fari_if_328 = cl_min;
  } else {
    _fari_if_328 = raw_slot;
  }
  const cl_lo = _fari_if_328;
  const _fari_op_329 = cl_hi;
  let _fari_if_330;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_329, cl_lo) < 0)) {
    _fari_if_330 = cl_hi;
  } else {
    _fari_if_330 = cl_lo;
  }
  const cl_mid = _fari_if_330;
  const _fari_op_331 = base_w;
  let _fari_if_332;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_331, cl_mid) > 0)) {
    _fari_if_332 = base_w;
  } else {
    _fari_if_332 = cl_mid;
  }
  const cluster_w = _fari_if_332;
  const _fari_op_333 = base_w;
  const _fari_op_334 = dense_w;
  const _fari_rec_335 = _fariBrand("record", { base_w: _fari_op_333, dense_w: _fari_op_334, cluster_w: cluster_w });
  return _fari_rec_335;
}

function compute_edge_geometry_values(src_x, src_y, src_w, src_h, src_fh, src_below, dst_x, dst_y, dst_w, dst_h, dst_above, is_lr) {
  src_x = _fariValidate(_FARI_SCH_0, src_x, "src_x");
  src_y = _fariValidate(_FARI_SCH_0, src_y, "src_y");
  src_w = _fariValidate(_FARI_SCH_0, src_w, "src_w");
  src_h = _fariValidate(_FARI_SCH_0, src_h, "src_h");
  src_fh = _fariValidate(_FARI_SCH_0, src_fh, "src_fh");
  src_below = _fariValidate(_FARI_SCH_7, src_below, "src_below");
  dst_x = _fariValidate(_FARI_SCH_0, dst_x, "dst_x");
  dst_y = _fariValidate(_FARI_SCH_0, dst_y, "dst_y");
  dst_w = _fariValidate(_FARI_SCH_0, dst_w, "dst_w");
  dst_h = _fariValidate(_FARI_SCH_0, dst_h, "dst_h");
  dst_above = _fariValidate(_FARI_SCH_7, dst_above, "dst_above");
  is_lr = _fariValidate(_FARI_SCH_7, is_lr, "is_lr");
  if (is_lr) {
    const _fari_op_336 = src_x;
    const x1 = _fariFloatGuard((_fari_op_336) + (src_w), "canonical", "reject");
    const _fari_op_337 = src_y;
    const _fari_op_338 = src_h;
    const y1 = _fariFloatGuard((_fari_op_337) + (_fariFloatDiv(_fari_op_338, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
    const _fari_op_339 = dst_x;
    const x2 = _fariFloatGuard((_fari_op_339) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
    const _fari_op_340 = dst_y;
    const _fari_op_341 = dst_h;
    const y2 = _fariFloatGuard((_fari_op_340) + (_fariFloatDiv(_fari_op_341, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
    const _fari_op_342 = x2;
    const _fari_op_343 = _fariFloatGuard((_fari_op_342) - (x1), "canonical", "reject");
    const half_x = _fariFloatGuard((_fari_op_343) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject");
    const _fari_op_344 = half_x;
    let _fari_if_345;
    if (_fariFloatRel(">", _fari_op_344, _fariFloatGuard(20, "canonical", "reject"), "canonical")) {
      _fari_if_345 = half_x;
    } else {
      _fari_if_345 = _fariFloatGuard(20, "canonical", "reject");
    }
    const dx = _fari_if_345;
    const _fari_op_346 = x1;
    const _fari_op_347 = y1;
    const _fari_op_348 = x2;
    const _fari_op_349 = y2;
    const _fari_op_350 = dx;
    const _fari_op_351 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_352 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_353 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_354 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_355 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_356 = x1;
    const _fari_op_357 = _fariFloatGuard((_fari_op_356) + (x2), "canonical", "reject");
    const _fari_op_358 = _fariFloatDiv(_fari_op_357, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
    const _fari_op_359 = y1;
    const _fari_op_360 = _fariFloatGuard((_fari_op_359) + (y2), "canonical", "reject");
    const _fari_op_361 = _fariFloatDiv(_fari_op_360, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
    const _fari_rec_362 = _fariBrand("record", { is_lr: true, is_sibling: false, x1: _fari_op_346, y1: _fari_op_347, x2: _fari_op_348, y2: _fari_op_349, dx_or_dy: _fari_op_350, right_side: false, lane: _fari_op_351, sx: _fari_op_352, sy: _fari_op_353, tx: _fari_op_354, ty: _fari_op_355, lx: _fari_op_358, ly: _fariFloatGuard((_fari_op_361) - (_fariFloatGuard(8, "canonical", "reject")), "canonical", "reject") });
    return _fari_rec_362;
  }
  const _fari_op_363 = src_x;
  const _fari_op_364 = src_w;
  const x1_2 = _fariFloatGuard((_fari_op_363) + (_fariFloatDiv(_fari_op_364, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
  const _fari_op_365 = src_fh;
  let _fari_if_366;
  if (_fariFloatRel(">", _fari_op_365, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_366 = src_fh;
  } else {
    _fari_if_366 = src_h;
  }
  const s_bot = _fari_if_366;
  const _fari_op_367 = src_y;
  const y1_2 = _fariFloatGuard((_fari_op_367) + (s_bot), "canonical", "reject");
  const _fari_op_368 = dst_x;
  const _fari_op_369 = dst_w;
  const x2_2 = _fariFloatGuard((_fari_op_368) + (_fariFloatDiv(_fari_op_369, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
  const _fari_op_370 = dst_y;
  const y2_2 = _fariFloatGuard((_fari_op_370) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
  let _fari_or_371 = true;
  if (!(dst_above)) {
    _fari_or_371 = Boolean(src_below);
  }
  if (_fari_or_371) {
    const _fari_op_372 = src_x;
    const sr = _fariFloatGuard((_fari_op_372) + (src_w), "canonical", "reject");
    const _fari_op_373 = dst_x;
    const dr = _fariFloatGuard((_fari_op_373) + (dst_w), "canonical", "reject");
    let _fari_if_374;
    if (dst_above) {
      const _fari_op_375 = sr;
      let _fari_if_376;
      if (_fariFloatRel(">", _fari_op_375, dr, "canonical")) {
        const _fari_op_377 = sr;
        _fari_if_376 = _fariFloatGuard((_fari_op_377) + (_fariFloatGuard(10, "canonical", "reject")), "canonical", "reject");
      } else {
        const _fari_op_378 = dr;
        _fari_if_376 = _fariFloatGuard((_fari_op_378) + (_fariFloatGuard(10, "canonical", "reject")), "canonical", "reject");
      }
      _fari_if_374 = _fari_if_376;
    } else {
      const _fari_op_379 = src_x;
      let _fari_if_380;
      if (_fariFloatRel("<", _fari_op_379, dst_x, "canonical")) {
        const _fari_op_381 = src_x;
        _fari_if_380 = _fariFloatGuard((_fari_op_381) - (_fariFloatGuard(10, "canonical", "reject")), "canonical", "reject");
      } else {
        const _fari_op_382 = dst_x;
        _fari_if_380 = _fariFloatGuard((_fari_op_382) - (_fariFloatGuard(10, "canonical", "reject")), "canonical", "reject");
      }
      _fari_if_374 = _fari_if_380;
    }
    const lane = _fari_if_374;
    let _fari_if_383;
    if (src_below) {
      let _fari_if_384;
      if (dst_above) {
        _fari_if_384 = sr;
      } else {
        _fari_if_384 = src_x;
      }
      _fari_if_383 = _fari_if_384;
    } else {
      _fari_if_383 = x1_2;
    }
    const sx = _fari_if_383;
    let _fari_if_385;
    if (src_below) {
      const _fari_op_386 = src_y;
      const _fari_op_387 = src_h;
      _fari_if_385 = _fariFloatGuard((_fari_op_386) + (_fariFloatGuard((_fari_op_387) * (_fariFloatGuard(0.65, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    } else {
      _fari_if_385 = y1_2;
    }
    const sy = _fari_if_385;
    let _fari_if_388;
    if (dst_above) {
      const _fari_op_389 = dr;
      _fari_if_388 = _fariFloatGuard((_fari_op_389) + (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
    } else {
      _fari_if_388 = x2_2;
    }
    const tx = _fari_if_388;
    let _fari_if_390;
    if (dst_above) {
      const _fari_op_391 = dst_y;
      const _fari_op_392 = dst_h;
      _fari_if_390 = _fariFloatGuard((_fari_op_391) + (_fariFloatGuard((_fari_op_392) * (_fariFloatGuard(0.35, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    } else {
      _fari_if_390 = y2_2;
    }
    const ty = _fari_if_390;
    const _fari_op_393 = x1_2;
    const _fari_op_394 = y1_2;
    const _fari_op_395 = x2_2;
    const _fari_op_396 = y2_2;
    const _fari_op_397 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_398 = dst_above;
    const _fari_op_399 = lane;
    const _fari_op_400 = sx;
    const _fari_op_401 = sy;
    const _fari_op_402 = tx;
    const _fari_op_403 = ty;
    const _fari_op_404 = lane;
    const _fari_op_405 = sy;
    const _fari_op_406 = _fariFloatGuard((_fari_op_405) + (ty), "canonical", "reject");
    const _fari_rec_407 = _fariBrand("record", { is_lr: false, is_sibling: true, x1: _fari_op_393, y1: _fari_op_394, x2: _fari_op_395, y2: _fari_op_396, dx_or_dy: _fari_op_397, right_side: _fari_op_398, lane: _fari_op_399, sx: _fari_op_400, sy: _fari_op_401, tx: _fari_op_402, ty: _fari_op_403, lx: _fari_op_404, ly: _fariFloatDiv(_fari_op_406, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject") });
    return _fari_rec_407;
  }
  const _fari_op_408 = y2_2;
  let _fari_if_409;
  if (_fariFloatRel(">=", _fari_op_408, y1_2, "canonical")) {
    const _fari_op_410 = y2_2;
    _fari_if_409 = _fariFloatGuard((_fari_op_410) - (y1_2), "canonical", "reject");
  } else {
    const _fari_op_411 = y1_2;
    _fari_if_409 = _fariFloatGuard((_fari_op_411) - (y2_2), "canonical", "reject");
  }
  const d_abs = _fari_if_409;
  const _fari_op_412 = d_abs;
  const dy_h = _fariFloatGuard((_fari_op_412) * (_fariFloatGuard(0.48, "canonical", "reject")), "canonical", "reject");
  const _fari_op_413 = dy_h;
  let _fari_if_414;
  if (_fariFloatRel(">", _fari_op_413, _fariFloatGuard(14, "canonical", "reject"), "canonical")) {
    _fari_if_414 = dy_h;
  } else {
    _fari_if_414 = _fariFloatGuard(14, "canonical", "reject");
  }
  const dy = _fari_if_414;
  const _fari_op_415 = x1_2;
  const _fari_op_416 = y1_2;
  const _fari_op_417 = x2_2;
  const _fari_op_418 = y2_2;
  const _fari_op_419 = dy;
  const _fari_op_420 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_421 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_422 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_423 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_424 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_425 = x1_2;
  const _fari_op_426 = _fariFloatGuard((_fari_op_425) + (x2_2), "canonical", "reject");
  const _fari_op_427 = _fariFloatDiv(_fari_op_426, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
  const _fari_op_428 = y1_2;
  const _fari_op_429 = _fariFloatGuard((_fari_op_428) + (y2_2), "canonical", "reject");
  const _fari_rec_430 = _fariBrand("record", { is_lr: false, is_sibling: false, x1: _fari_op_415, y1: _fari_op_416, x2: _fari_op_417, y2: _fari_op_418, dx_or_dy: _fari_op_419, right_side: false, lane: _fari_op_420, sx: _fari_op_421, sy: _fari_op_422, tx: _fari_op_423, ty: _fari_op_424, lx: _fari_op_427, ly: _fariFloatDiv(_fari_op_429, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject") });
  return _fari_rec_430;
}

function spatial_cell_bounds(x0, y0, x1, y1, inv, cap) {
  x0 = _fariValidate(_FARI_SCH_0, x0, "x0");
  y0 = _fariValidate(_FARI_SCH_0, y0, "y0");
  x1 = _fariValidate(_FARI_SCH_0, x1, "x1");
  y1 = _fariValidate(_FARI_SCH_0, y1, "y1");
  inv = _fariValidate(_FARI_SCH_0, inv, "inv");
  cap = _fariValidate(_FARI_SCH_6, cap, "cap");
  const _fari_op_431 = x0;
  const _fari_call_432 = floor_i32(_fariFloatGuard((_fari_op_431) * (inv), "canonical", "reject"));
  const cx0 = _fari_call_432;
  const _fari_op_433 = y0;
  const _fari_call_434 = floor_i32(_fariFloatGuard((_fari_op_433) * (inv), "canonical", "reject"));
  const cy0 = _fari_call_434;
  const _fari_op_435 = x1;
  const _fari_call_436 = floor_i32(_fariFloatGuard((_fari_op_435) * (inv), "canonical", "reject"));
  const cx1 = _fari_call_436;
  const _fari_op_437 = y1;
  const _fari_call_438 = floor_i32(_fariFloatGuard((_fari_op_437) * (inv), "canonical", "reject"));
  const cy1 = _fari_call_438;
  const _fari_op_439 = cx1;
  const _fari_op_440 = _fariIntSub("Int32", _fari_op_439, cx0, "checked");
  const _fari_op_441 = _fariIntAdd("Int32", _fari_op_440, 1, "checked");
  const _fari_op_442 = cy1;
  const _fari_op_443 = _fariIntSub("Int32", _fari_op_442, cy0, "checked");
  const span = _fariIntMul("Int32", _fari_op_441, _fariIntAdd("Int32", _fari_op_443, 1, "checked"), "checked");
  const _fari_op_444 = cx0;
  const _fari_op_445 = cy0;
  const _fari_op_446 = cx1;
  const _fari_op_447 = cy1;
  const _fari_op_448 = span;
  const _fari_rec_449 = _fariBrand("record", { cx0: _fari_op_444, cy0: _fari_op_445, cx1: _fari_op_446, cy1: _fari_op_447, overflow: (_fariCmpTyped(_FARI_SCH_6, _fari_op_448, cap) > 0) });
  return _fari_rec_449;
}

function recovery_status_rank(status_lower) {
  status_lower = _fariValidate(_FARI_SCH_1, status_lower, "status_lower");
  const _fari_ms_450 = status_lower;
  let _fari_mr_451 = undefined;
  let _fari_mmatched_452 = false;
  if (!_fari_mmatched_452) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_450, "accepted")) {
      if (true) {
        _fari_mmatched_452 = true;
        _fari_mr_451 = 4;
      }
    }
  }
  if (!_fari_mmatched_452) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_450, "reviewed")) {
      if (true) {
        _fari_mmatched_452 = true;
        _fari_mr_451 = 3;
      }
    }
  }
  if (!_fari_mmatched_452) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_450, "reported")) {
      if (true) {
        _fari_mmatched_452 = true;
        _fari_mr_451 = 2;
      }
    }
  }
  if (!_fari_mmatched_452) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_450, "active")) {
      if (true) {
        _fari_mmatched_452 = true;
        _fari_mr_451 = 1;
      }
    }
  }
  if (!_fari_mmatched_452) {
    if (true) {
      if (true) {
        _fari_mmatched_452 = true;
        _fari_mr_451 = 0;
      }
    }
  }
  if (!_fari_mmatched_452) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_451;
}

function is_hard_accepted_dep(outcome_lower, on_skip_lower) {
  outcome_lower = _fariValidate(_FARI_SCH_1, outcome_lower, "outcome_lower");
  on_skip_lower = _fariValidate(_FARI_SCH_1, on_skip_lower, "on_skip_lower");
  const _fari_op_453 = outcome_lower;
  let _fari_or_454 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_453, ""))) {
    const _fari_op_455 = outcome_lower;
    _fari_or_454 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_455, "accepted"));
  }
  let _fari_and_456 = false;
  if (_fari_or_454) {
    const _fari_op_457 = on_skip_lower;
    _fari_and_456 = Boolean(!_fariEqTyped(_FARI_SCH_1, _fari_op_457, "continue"));
  }
  return _fari_and_456;
}

function is_unrecoverable_seed(st, has_sup, explicit_sup) {
  st = _fariValidate(_FARI_SCH_1, st, "st");
  has_sup = _fariValidate(_FARI_SCH_7, has_sup, "has_sup");
  explicit_sup = _fariValidate(_FARI_SCH_7, explicit_sup, "explicit_sup");
  const _fari_op_458 = st;
  let _fari_or_459 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_458, "rejected"))) {
    const _fari_op_460 = st;
    let _fari_and_461 = false;
    if (_fariEqTyped(_FARI_SCH_1, _fari_op_460, "incomplete")) {
      _fari_and_461 = Boolean((!(has_sup)));
    }
    _fari_or_459 = Boolean(_fari_and_461);
  }
  let _fari_or_462 = true;
  if (!(_fari_or_459)) {
    const _fari_op_463 = st;
    _fari_or_462 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_463, "skipped"));
  }
  let _fari_or_464 = true;
  if (!(_fari_or_462)) {
    const _fari_op_465 = st;
    _fari_or_464 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_465, "cancelled"));
  }
  let _fari_or_466 = true;
  if (!(_fari_or_464)) {
    const _fari_op_467 = st;
    let _fari_and_468 = false;
    if (_fariEqTyped(_FARI_SCH_1, _fari_op_467, "superseded")) {
      let _fari_or_469 = true;
      if (!((!(has_sup)))) {
        _fari_or_469 = Boolean(explicit_sup);
      }
      _fari_and_468 = Boolean(_fari_or_469);
    }
    _fari_or_466 = Boolean(_fari_and_468);
  }
  let _fari_or_470 = true;
  if (!(_fari_or_466)) {
    const _fari_op_471 = st;
    _fari_or_470 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_471, "bypassed"));
  }
  return _fari_or_470;
}

function classify_fan_cluster(grp_len, has_hot, b, sub_len, ok_len, pend_len, is_large, is_ghost, is_hot_bucket) {
  grp_len = _fariValidate(_FARI_SCH_6, grp_len, "grp_len");
  has_hot = _fariValidate(_FARI_SCH_7, has_hot, "has_hot");
  b = _fariValidate(_FARI_SCH_1, b, "b");
  sub_len = _fariValidate(_FARI_SCH_6, sub_len, "sub_len");
  ok_len = _fariValidate(_FARI_SCH_6, ok_len, "ok_len");
  pend_len = _fariValidate(_FARI_SCH_6, pend_len, "pend_len");
  is_large = _fariValidate(_FARI_SCH_7, is_large, "is_large");
  is_ghost = _fariValidate(_FARI_SCH_7, is_ghost, "is_ghost");
  is_hot_bucket = _fariValidate(_FARI_SCH_7, is_hot_bucket, "is_hot_bucket");
  if (is_ghost) {
    const _fari_op_472 = grp_len;
    const _fari_op_473 = (_fariCmpTyped(_FARI_SCH_6, _fari_op_472, 12) >= 0);
    const _fari_op_474 = b;
    const _fari_rec_475 = _fariBrand("record", { cluster: _fari_op_473, use_cool: false, fixed_bucket: _fariStrByteSlice(_fari_op_474, 0n, 16n, 0, 16, "plain", null) });
    return _fari_rec_475;
  }
  const _fari_op_476 = grp_len;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_476, 4) < 0)) {
    const _fari_rec_477 = _fariBrand("record", { cluster: false, use_cool: false, fixed_bucket: "" });
    return _fari_rec_477;
  }
  if ((!(has_hot))) {
    const _fari_rec_478 = _fariBrand("record", { cluster: true, use_cool: false, fixed_bucket: "" });
    return _fari_rec_478;
  }
  const _fari_op_479 = grp_len;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_479, 8) < 0)) {
    const _fari_rec_480 = _fariBrand("record", { cluster: false, use_cool: false, fixed_bucket: "" });
    return _fari_rec_480;
  }
  const _fari_op_481 = b;
  let _fari_or_482 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_481, "ok"))) {
    const _fari_op_483 = b;
    _fari_or_482 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_483, "pending"));
  }
  if (_fari_or_482) {
    const _fari_op_484 = sub_len;
    if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_484, 8) >= 0)) {
      const _fari_op_485 = b;
      const _fari_rec_486 = _fariBrand("record", { cluster: true, use_cool: false, fixed_bucket: _fariStrByteSlice(_fari_op_485, 0n, 16n, 0, 16, "plain", null) });
      return _fari_rec_486;
    }
    const _fari_op_487 = ok_len;
    let _fari_and_488 = false;
    if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_487, 8) < 0)) {
      const _fari_op_489 = pend_len;
      _fari_and_488 = Boolean((_fariCmpTyped(_FARI_SCH_6, _fari_op_489, 8) < 0));
    }
    let _fari_and_490 = false;
    if (_fari_and_488) {
      const _fari_op_491 = ok_len;
      const _fari_op_492 = _fariIntAdd("Int32", _fari_op_491, pend_len, "checked");
      _fari_and_490 = Boolean((_fariCmpTyped(_FARI_SCH_6, _fari_op_492, 8) >= 0));
    }
    if (_fari_and_490) {
      const _fari_rec_493 = _fariBrand("record", { cluster: true, use_cool: true, fixed_bucket: "" });
      return _fari_rec_493;
    }
    const _fari_rec_494 = _fariBrand("record", { cluster: false, use_cool: false, fixed_bucket: "" });
    return _fari_rec_494;
  }
  let _fari_or_495 = true;
  if (!((!(is_large)))) {
    const _fari_op_496 = grp_len;
    _fari_or_495 = Boolean((_fariCmpTyped(_FARI_SCH_6, _fari_op_496, 24) < 0));
  }
  if (_fari_or_495) {
    const _fari_rec_497 = _fariBrand("record", { cluster: false, use_cool: false, fixed_bucket: "" });
    return _fari_rec_497;
  }
  let _fari_if_498;
  if (is_hot_bucket) {
    _fari_if_498 = 12;
  } else {
    _fari_if_498 = 8;
  }
  const min_sz = _fari_if_498;
  const _fari_op_499 = sub_len;
  const _fari_op_500 = (_fariCmpTyped(_FARI_SCH_6, _fari_op_499, min_sz) >= 0);
  const _fari_op_501 = b;
  const _fari_rec_502 = _fariBrand("record", { cluster: _fari_op_500, use_cool: false, fixed_bucket: _fariStrByteSlice(_fari_op_501, 0n, 16n, 0, 16, "plain", null) });
  return _fari_rec_502;
}

function cluster_bucket_prefix_label(bucket, is_ghost) {
  bucket = _fariValidate(_FARI_SCH_1, bucket, "bucket");
  is_ghost = _fariValidate(_FARI_SCH_7, is_ghost, "is_ghost");
  if (is_ghost) {
    const _fari_op_503 = bucket;
    return _fariStrByteSlice(_fari_op_503, 0n, 32n, 0, 32, "plain", null);
  }
  const _fari_ms_504 = bucket;
  let _fari_mr_505 = undefined;
  let _fari_mmatched_506 = false;
  if (!_fari_mmatched_506) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_504, "running")) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "active";
      }
    }
  }
  if (!_fari_mmatched_506) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_504, "failed")) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "failed";
      }
    }
  }
  if (!_fari_mmatched_506) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_504, "blocked")) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "blocked";
      }
    }
  }
  if (!_fari_mmatched_506) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_504, "waiting")) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "in review";
      }
    }
  }
  if (!_fari_mmatched_506) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_504, "pending")) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "pending";
      }
    }
  }
  if (!_fari_mmatched_506) {
    if (true) {
      if (true) {
        _fari_mmatched_506 = true;
        _fari_mr_505 = "";
      }
    }
  }
  if (!_fari_mmatched_506) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_505;
}

function compute_layer_score(vals, fallback, use_median) {
  vals = _fariValidate(_FARI_SCH_8, vals, "vals");
  fallback = _fariValidate(_FARI_SCH_0, fallback, "fallback");
  use_median = _fariValidate(_FARI_SCH_7, use_median, "use_median");
  const n = _fariCastNumeric(BigInt(vals.length), "UInt64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_507 = n;
  if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_507, 0) <= 0)) {
    return fallback;
  }
  if ((!(use_median))) {
    let i = 0;
    let acc = _fariFloatGuard(0, "canonical", "reject");
    let _fari_rep_res_508 = null;
    let _fari_rep_brk_509 = false;
    _fari_rep_1: for (let _fari_rit_510 = 0n; _fari_rit_510 < 2048n; _fari_rit_510++) {
      const _fari_op_511 = i;
      if ((_fariCmpTyped(_FARI_SCH_6, _fari_op_511, n) >= 0)) {
        _fari_rep_res_508 = acc;
        _fari_rep_brk_509 = true;
        break _fari_rep_1;
      }
      const _fari_op_512 = i;
      const _fari_cont_513 = _fariIntAdd("Int32", _fari_op_512, 1, "checked");
      const _fari_op_514 = acc;
      const _fari_op_515 = vals;
      const _fari_op_516 = _fariSeqGet(_fari_op_515, _fariCastNumeric(i, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
      const _fari_op_517 = _fariFloatGuard(0, "canonical", "reject");
      let _fari_uwo_518;
      if (_fari_op_516 && (_fariBrandOf(_fari_op_516) === "option" || _fariBrandOf(_fari_op_516) === undefined) && _fari_op_516.tag === "some") {
        _fari_uwo_518 = _fari_op_516.value;
      } else {
        _fari_uwo_518 = _fari_op_517;
      }
      const _fari_cont_519 = _fariFloatGuard((_fari_op_514) + (_fari_uwo_518), "canonical", "reject");
      i = _fari_cont_513;
      acc = _fari_cont_519;
      continue _fari_rep_1;
    }
    if (!_fari_rep_brk_509) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
    const sum = _fari_rep_res_508;
    const _fari_op_520 = sum;
    return _fariFloatDiv(_fari_op_520, _fariCastNumeric(n, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject");
  }
  const _fari_op_521 = n;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_521, 1)) {
    const _fari_op_522 = vals;
    const _fari_op_523 = _fariSeqGet(_fari_op_522, 0n, "option", null);
    const _fari_op_524 = fallback;
    let _fari_uwo_525;
    if (_fari_op_523 && (_fariBrandOf(_fari_op_523) === "option" || _fariBrandOf(_fari_op_523) === undefined) && _fari_op_523.tag === "some") {
      _fari_uwo_525 = _fari_op_523.value;
    } else {
      _fari_uwo_525 = _fari_op_524;
    }
    return _fari_uwo_525;
  }
  const _fari_op_526 = n;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_526, 2)) {
    const _fari_op_527 = vals;
    const _fari_op_528 = _fariSeqGet(_fari_op_527, 0n, "option", null);
    const _fari_op_529 = _fariFloatGuard(0, "canonical", "reject");
    let _fari_uwo_530;
    if (_fari_op_528 && (_fariBrandOf(_fari_op_528) === "option" || _fariBrandOf(_fari_op_528) === undefined) && _fari_op_528.tag === "some") {
      _fari_uwo_530 = _fari_op_528.value;
    } else {
      _fari_uwo_530 = _fari_op_529;
    }
    const _fari_op_531 = _fari_uwo_530;
    const _fari_op_532 = vals;
    const _fari_op_533 = _fariSeqGet(_fari_op_532, 1n, "option", null);
    const _fari_op_534 = _fariFloatGuard(0, "canonical", "reject");
    let _fari_uwo_535;
    if (_fari_op_533 && (_fariBrandOf(_fari_op_533) === "option" || _fariBrandOf(_fari_op_533) === undefined) && _fari_op_533.tag === "some") {
      _fari_uwo_535 = _fari_op_533.value;
    } else {
      _fari_uwo_535 = _fari_op_534;
    }
    const _fari_op_536 = _fariFloatGuard((_fari_op_531) + (_fari_uwo_535), "canonical", "reject");
    return _fariFloatGuard((_fari_op_536) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject");
  }
  const sorted = _fariSeqSort(vals, "asc", null, "default", _FARI_SCH_0);
  const _fari_op_537 = n;
  const mid = _fariIntDiv("Int32", _fari_op_537, 2, "checked");
  const _fari_op_538 = n;
  const _fari_op_539 = _fariIntMod("Int32", _fari_op_538, 2, "checked");
  if (!_fariEqTyped(_FARI_SCH_6, _fari_op_539, 0)) {
    const _fari_op_540 = sorted;
    const _fari_op_541 = _fariSeqGet(_fari_op_540, _fariCastNumeric(mid, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
    const _fari_op_542 = fallback;
    let _fari_uwo_543;
    if (_fari_op_541 && (_fariBrandOf(_fari_op_541) === "option" || _fariBrandOf(_fari_op_541) === undefined) && _fari_op_541.tag === "some") {
      _fari_uwo_543 = _fari_op_541.value;
    } else {
      _fari_uwo_543 = _fari_op_542;
    }
    return _fari_uwo_543;
  }
  const _fari_op_544 = sorted;
  const _fari_op_545 = mid;
  const _fari_op_546 = _fariSeqGet(_fari_op_544, _fariCastNumeric(_fariIntSub("Int32", _fari_op_545, 1, "checked"), "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
  const _fari_op_547 = _fariFloatGuard(0, "canonical", "reject");
  let _fari_uwo_548;
  if (_fari_op_546 && (_fariBrandOf(_fari_op_546) === "option" || _fariBrandOf(_fari_op_546) === undefined) && _fari_op_546.tag === "some") {
    _fari_uwo_548 = _fari_op_546.value;
  } else {
    _fari_uwo_548 = _fari_op_547;
  }
  const _fari_op_549 = _fari_uwo_548;
  const _fari_op_550 = sorted;
  const _fari_op_551 = _fariSeqGet(_fari_op_550, _fariCastNumeric(mid, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
  const _fari_op_552 = _fariFloatGuard(0, "canonical", "reject");
  let _fari_uwo_553;
  if (_fari_op_551 && (_fariBrandOf(_fari_op_551) === "option" || _fariBrandOf(_fari_op_551) === undefined) && _fari_op_551.tag === "some") {
    _fari_uwo_553 = _fari_op_551.value;
  } else {
    _fari_uwo_553 = _fari_op_552;
  }
  const _fari_op_554 = _fariFloatGuard((_fari_op_549) + (_fari_uwo_553), "canonical", "reject");
  return _fariFloatGuard((_fari_op_554) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject");
}

globalScope["__nectereGraphLayoutPolicy"] = Object.freeze({
  FariRuntimeError,
  clamp_f64,
  lerp_f64,
  round_pos_i32,
  floor_i32,
  ceil_i32,
  normalize_ui_scale,
  normalize_progress_style,
  normalize_dock_prog_bucket,
  dock_prog_rank,
  dock_prog_color,
  dock_constants,
  is_dock_acronym,
  special_dock_word,
  strip_task_title_prefix,
  expanded_branch_page_info,
  folded_dock_dimensions,
  expanded_branch_size,
  option_c_scale_metrics,
  compute_max_per_row,
  cluster_node_height,
  lr_slot_widths,
  td_slot_widths,
  compute_edge_geometry_values,
  spatial_cell_bounds,
  recovery_status_rank,
  is_hard_accepted_dep,
  is_unrecoverable_seed,
  classify_fan_cluster,
  cluster_bucket_prefix_label,
  compute_layer_score,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { trim, sentenceCase } = N.fmt;
  const G = N._graphInternals;
  const { isGhostBucket, isHotBucket } = G;
  const P = root.__nectereGraphLayoutPolicy;
  const finiteNum = (v, fb = 0) => (Number.isFinite(Number(v)) ? Number(v) : fb);
  const strMax = (v, n) => (N.fmt?._clampUtf8 ? N.fmt._clampUtf8(v, n) : String(v ?? '').slice(0, n));

  function extractTaskDeps(task, taskById) {
    const out = [];
    const byName = new Map();
    const record = (rawName, rawOutcome, rawOnSkip) => {
      const name = String(rawName || '').trim();
      const outcome = String(rawOutcome || '').trim().toLowerCase();
      const onSkip = String(rawOnSkip || '').trim().toLowerCase();
      if (!name) return;
      const ex = byName.get(name);
      if (ex) {
        if (!ex.outcome && outcome) ex.outcome = outcome;
        if (!ex.onSkip && onSkip) ex.onSkip = onSkip;
        return;
      }
      const entry = { name, outcome, onSkip };
      byName.set(name, entry);
      out.push(entry);
    };
    for (const d of (task?.pending_deps || [])) if (d) record(d.task_name || d.name || d.input, d.outcome, d.on_skip || d.onSkip || d.OnSkip);
    for (const d of (task?.depends_on || [])) {
      if (d) typeof d === 'string' ? record(d, '', '') : record(d.task_name || d.name || d.input, d.outcome, d.on_skip || d.onSkip || d.OnSkip);
    }
    for (const d of (task?.pinned_deps || [])) {
      if (!d) continue;
      const ref = (d.TaskID && taskById?.get(d.TaskID)) || (d.task_id && taskById?.get(d.task_id));
      record(ref || d.task_name || d.Input || d.input, d.Outcome || d.outcome, '');
    }
    return out;
  }

  function normalizeTaskList(input) {
    if (!input) return [];
    if (Array.isArray(input)) return input.filter((t) => t && typeof t === 'object' && t.name);
    const taskMap = (input.tasks && typeof input.tasks === 'object' && !Array.isArray(input.tasks)) ? input.tasks : input;
    if (!taskMap || typeof taskMap !== 'object') return [];
    const out = [];
    const seen = new Set();
    const push = (name, raw) => {
      if (!raw || typeof raw !== 'object') return;
      const key = String(raw.name || name || '').trim();
      if (!key || seen.has(key)) return;
      seen.add(key);
      out.push(raw.name ? raw : { ...raw, name: key });
    };
    if (Array.isArray(input.task_order)) for (const name of input.task_order) push(name, taskMap[name]);
    for (const [name, raw] of Object.entries(taskMap)) push(name, raw);
    return out;
  }

  function computeTaskRecoveryLineage(input) {
    const tasks = normalizeTaskList(input);
    const [supersededBy, bypassedBy, supersededByAll] = [new Map(), new Map(), new Map()];
    const explicitSup = new Set();
    if (!tasks.length) return { supersededBy, bypassedBy, supersededByAll, explicitSuperseded: explicitSup };
    const [byName, byId, depsByTask] = [new Map(), new Map(), new Map()];
    for (const t of tasks) {
      byName.set(t.name, t);
      if (t.task_id) byId.set(t.task_id, t.name);
    }
    for (const t of tasks) depsByTask.set(t.name, extractTaskDeps(t, byId));
    const statusByName = new Map();
    const rankByName = new Map();
    const hardDepsByTask = new Map();
    const revIncDeps = new Map();
    const revHardDeps = new Map();
    const isHardAcc = (d) => P.is_hard_accepted_dep(strMax(d.outcome, 32), strMax(d.onSkip, 32));
    const addRev = (map, k, v) => {
      let arr = map.get(k);
      if (!arr) { arr = []; map.set(k, arr); }
      arr.push(v);
    };
    const statusOf = (t) => (t ? (statusByName.get(t.name) ?? String(t.status || '').trim().toLowerCase()) : '');
    const rankOf = (t) => (t ? (rankByName.get(t.name) ?? P.recovery_status_rank(strMax(statusOf(t), 32))) : 0);
    for (const t of tasks) {
      const st = String(t?.status || '').trim().toLowerCase();
      statusByName.set(t.name, st);
      rankByName.set(t.name, P.recovery_status_rank(strMax(st, 32)));
      const deps = depsByTask.get(t.name);
      const hard = [];
      for (let i = 0; i < deps.length; i++) {
        const d = deps[i];
        if (d.outcome === 'incomplete' && d.name !== t.name) addRev(revIncDeps, t.name, d.name);
        if (isHardAcc(d)) {
          hard.push(d);
          addRev(revHardDeps, d.name, t.name);
        }
      }
      hardDepsByTask.set(t.name, hard);
    }
    const isInc = (t) => statusOf(t) === 'incomplete';
    const cleanName = (raw) => String(raw || '').trim();
    const getSupList = (t) => {
      const raw = t?.superseded_by ?? t?.lifecycle_receipt?.superseded_by;
      if (Array.isArray(raw)) return raw;
      return typeof raw === 'string' && raw.trim() ? [raw] : [];
    };
    // Pass 0: explicit DAG surgery links (superseded_by, superseded_from, explicit bypassed).
    for (const t of tasks) {
      const rawList = getSupList(t);
      if (rawList.length) {
        let [best, bestRank] = [null, -1];
        const allResolved = [];
        const seenCand = new Set();
        for (const rawCand of rawList) {
          const candName = cleanName(rawCand);
          if (!candName || candName === t.name || seenCand.has(candName)) continue;
          seenCand.add(candName);
          const candTask = byName.get(candName) || { name: candName, status: '' };
          allResolved.push(candTask);
          const r = byName.has(candName) ? rankOf(candTask) : -1;
          if (!best || r > bestRank) {
            best = candTask;
            bestRank = r;
          }
        }
        if (best) {
          supersededBy.set(t.name, best);
          supersededByAll.set(t.name, allResolved);
          explicitSup.add(t.name);
        }
      }
      if (statusOf(t) === 'bypassed') {
        const bypTaskName = cleanName(t.bypassed_by_task || t.lifecycle_receipt?.bypassed_by_task);
        const bypGate = cleanName(t.bypassed_by_gate || t.lifecycle_receipt?.bypassed_by_gate);
        const upTask = bypTaskName ? (byName.get(bypTaskName) || { name: bypTaskName, status: '' }) : null;
        bypassedBy.set(t.name, {
          supersededTask: upTask,
          recoveryTask: null,
          viaTask: upTask,
          bypassedByTask: bypTaskName,
          bypassedByGate: bypGate,
          explicit: true,
        });
      }
    }
    for (const t of tasks) {
      const src = cleanName(t.superseded_from);
      if (src && src !== t.name && !supersededBy.has(src) && byName.has(src)) {
        supersededBy.set(src, t);
        supersededByAll.set(src, [t]);
        explicitSup.add(src);
      }
    }
    const revSupSource = new Map();
    const supQueue = [];
    const supQueued = new Set();
    const enqueueSup = (name) => {
      if (supQueued.has(name)) return;
      supQueued.add(name);
      supQueue.push(name);
    };
    const recordSupLink = (pName, cand) => {
      supersededBy.set(pName, cand);
      addRev(revSupSource, cand.name, pName);
      enqueueSup(pName);
    };
    const consider = (pName, cand) => {
      const [r, prev] = [rankOf(cand), supersededBy.get(pName)];
      if (r <= 0 || (prev && r <= rankOf(prev))) return false;
      recordSupLink(pName, cand);
      return true;
    };
    for (const [pName, cand] of supersededBy.entries()) {
      addRev(revSupSource, cand.name, pName);
      enqueueSup(pName);
    }
    for (const t of tasks) {
      if (rankOf(t) > 0) {
        const incTargets = revIncDeps.get(t.name) || [];
        for (let i = 0; i < incTargets.length; i++) {
          const dn = incTargets[i];
          if (isInc(byName.get(dn))) consider(dn, t);
        }
      }
    }
    for (let qi = 0; qi < supQueue.length; qi++) {
      const name = supQueue[qi];
      supQueued.delete(name);
      const st = statusByName.get(name) || '';
      const term = (st === 'incomplete' || st === 'superseded' || explicitSup.has(name)) ? supersededBy.get(name) : null;
      if (!term) continue;
      const deeper = supersededBy.get(term.name);
      if (deeper && deeper.name !== name && deeper.name !== term.name && rankOf(deeper) > rankOf(term)) {
        recordSupLink(name, deeper);
        continue;
      }
      const upstreamPtrs = revSupSource.get(name) || [];
      for (let i = 0; i < upstreamPtrs.length; i++) {
        const uName = upstreamPtrs[i];
        const uCur = supersededBy.get(uName);
        if (uCur && uCur.name === name && term.name !== uName && term.name !== name && rankOf(term) > rankOf(uCur)) {
          recordSupLink(uName, term);
        }
      }
      if (st === 'incomplete') {
        const incTargets = revIncDeps.get(name) || [];
        for (let i = 0; i < incTargets.length; i++) {
          const dn = incTargets[i];
          if (dn !== name && dn !== term.name && isInc(byName.get(dn))) consider(dn, term);
        }
      }
    }
    for (const info of bypassedBy.values()) {
      if (info.explicit && info.bypassedByTask && !info.recoveryTask) {
        const rec = supersededBy.get(info.bypassedByTask);
        if (rec) info.recoveryTask = rec;
      }
    }
    const unrec = new Set();
    const unrecQueue = [];
    for (const t of tasks) {
      const st = statusByName.get(t.name) || '';
      const hasSup = supersededBy.has(t.name);
      if (P.is_unrecoverable_seed(strMax(st, 32), hasSup, explicitSup.has(t.name))) {
        unrecQueue.push(t.name);
      }
    }
    for (let qi = 0; qi < unrecQueue.length; qi++) {
      const deadName = unrecQueue[qi];
      const down = revHardDeps.get(deadName) || [];
      for (let i = 0; i < down.length; i++) {
        const dn = down[i];
        if (unrec.has(dn) || statusByName.get(dn) !== 'waiting_deps') continue;
        unrec.add(dn);
        unrecQueue.push(dn);
      }
    }
    const bypQueue = [];
    const bypQueued = new Set();
    const enqueueByp = (name) => {
      if (bypQueued.has(name)) return;
      bypQueued.add(name);
      bypQueue.push(name);
    };
    for (const name of supersededBy.keys()) enqueueByp(name);
    for (const [name, info] of bypassedBy.entries()) if (info?.recoveryTask) enqueueByp(name);
    for (let qi = 0; qi < bypQueue.length; qi++) {
      const srcName = bypQueue[qi];
      bypQueued.delete(srcName);
      const down = revHardDeps.get(srcName) || [];
      for (let i = 0; i < down.length; i++) {
        const dn = down[i];
        if (unrec.has(dn) || statusByName.get(dn) !== 'waiting_deps') continue;
        const curByp = bypassedBy.get(dn);
        if (curByp?.explicit) continue;
        let best = curByp || null;
        const hard = hardDepsByTask.get(dn) || [];
        for (let j = 0; j < hard.length; j++) {
          const d = hard[j];
          const prev = bypassedBy.get(d.name);
          const supTask = byName.get(d.name);
          const recTask = supersededBy.get(d.name);
          const cand = (supTask && recTask) ? { supersededTask: supTask, recoveryTask: recTask, viaTask: supTask }
            : (prev && prev.recoveryTask) ? { supersededTask: prev.supersededTask, recoveryTask: prev.recoveryTask, viaTask: supTask || prev.viaTask } : null;
          if (cand && (!best || rankOf(cand.recoveryTask) > rankOf(best.recoveryTask))) best = cand;
        }
        if (best && best !== curByp) {
          bypassedBy.set(dn, best);
          enqueueByp(dn);
        }
      }
    }
    return { supersededBy, bypassedBy, supersededByAll, explicitSuperseded: explicitSup };
  }

  const CROSSING_REDUCE_BARY_MAX_LAYER = 40;
  const CROSSING_REDUCE_MAX_LAYER = 160;
  function buildAdj(nodes, edges) {
    const byKey = new Map();
    const inM = new Map();
    const outM = new Map();
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[i];
      byKey.set(n.key, n);
      inM.set(n.key, []);
      outM.set(n.key, []);
    }
    const seen = new Set();
    for (let i = 0; i < edges.length; i++) {
      const e = edges[i];
      if (e.from === e.to || !byKey.has(e.from) || !byKey.has(e.to)) continue;
      const pair = `${e.from}\x00${e.to}`;
      if (seen.has(pair)) continue;
      seen.add(pair);
      inM.get(e.to).push(e.from);
      outM.get(e.from).push(e.to);
    }
    return { byKey, inM, outM };
  }
  function deriveGroupLabel(nodes) {
    if (!nodes.length) return 'Group';
    let prefix = String(nodes[0].title || nodes[0].id || '');
    for (let i = 1; i < nodes.length && prefix; i++) {
      const s = String(nodes[i].title || nodes[i].id || '');
      while (prefix && !s.startsWith(prefix)) prefix = prefix.slice(0, -1);
    }
    prefix = prefix.replace(/^t\d*[_-]/i, '').replace(/[_-\d\s]+$/, '').trim();
    return prefix.length >= 3 ? sentenceCase(prefix) : 'Parallel tasks';
  }
  function computeDepths(nodes, edges, adjArg) {
    const { inM } = adjArg || buildAdj(nodes, edges);
    const memo = new Map();
    const visiting = new Set();
    const stack = [];
    for (let i = 0; i < nodes.length; i++) {
      const rootKey = nodes[i].key;
      if (memo.has(rootKey)) continue;
      stack.push(rootKey, 0);
      while (stack.length) {
        const idx = stack.pop();
        const k = stack.pop();
        if (memo.has(k)) continue;
        const preds = inM.get(k) || [];
        if (idx === 0) visiting.add(k);
        let nextIdx = idx;
        while (nextIdx < preds.length) {
          const p = preds[nextIdx];
          if (!memo.has(p) && !visiting.has(p)) {
            stack.push(k, nextIdx + 1, p, 0);
            break;
          }
          nextIdx += 1;
        }
        if (nextIdx === preds.length) {
          let d = 0;
          for (let j = 0; j < preds.length; j++) {
            const pd = memo.get(preds[j]);
            if (pd !== undefined && pd + 1 > d) d = pd + 1;
          }
          visiting.delete(k);
          memo.set(k, d);
        }
      }
    }
    return memo;
  }
  function rewriteClusteredEdges(edges, remap, keptKeys) {
    const out = [];
    const seen = new Map();
    for (const e of edges) {
      const from = remap.get(e.from) || e.from;
      const to = remap.get(e.to) || e.to;
      if (from === to || !keptKeys.has(from) || !keptKeys.has(to)) continue;
      const key = `${from}->${to}:${e.kind}`;
      const prev = seen.get(key);
      if (prev) {
        if (e.isBranchCondition && !prev.isBranchCondition) {
          prev.isBranchCondition = true;
          prev.label = e.label;
        }
        continue;
      }
      const copy = { ...e, key, from, to };
      seen.set(key, copy);
      out.push(copy);
    }
    return out;
  }
  function clusterGraph(raw, expandedClusters) {
    if (!raw.nodes.length || raw.nodes.length <= 10) return { nodes: raw.nodes.slice(), edges: raw.edges.slice(), hasCollapsed: false };
    let nodes = raw.nodes.slice();
    let edges = raw.edges.slice();
    let hasCollapsed = false;
    const applyPass = (buildCluster) => {
      const remap = new Map();
      const kept = [];
      const seen = new Set();
      for (const n of nodes) {
        if (seen.has(n.key)) continue;
        const spec = buildCluster(n, seen);
        if (spec) {
          hasCollapsed = true;
          kept.push(spec.node);
          for (const m of spec.members) {
            seen.add(m.key);
            remap.set(m.key, spec.node.key);
          }
          continue;
        }
        seen.add(n.key);
        kept.push(n);
      }
      if (remap.size) {
        nodes = kept;
        edges = rewriteClusteredEdges(edges, remap, new Set(nodes.map((x) => x.key)));
        return true;
      }
      return false;
    };
    const isLarge = raw.nodes.length > 48;
    const adj1 = buildAdj(nodes, edges);
    const depths = computeDepths(nodes, edges, adj1);
    const { inM, outM } = adj1;
    const groups = new Map();
    const ghostGroups = new Map();
    const sigByKey = new Map();
    const buildSig = (n) => {
      const ins = inM.get(n.key);
      const outs = outM.get(n.key);
      const d = depths.get(n.key) || 0;
      if (!ins.length && !outs.length) return `${d}|${n.kind}||`;
      const inStr = ins.length > 1 ? ins.slice().sort().join(',') : (ins[0] || '');
      const outStr = outs.length > 1 ? outs.slice().sort().join(',') : (outs[0] || '');
      return `${d}|${n.kind}|${inStr}|${outStr}`;
    };
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[i];
      if (n.shape !== 'rect' || n.dock || n.noCluster || n.bucket === 'waiting_hold') continue;
      if (isGhostBucket(n.bucket)) {
        if (!isLarge) continue;
        const gs = `g:${n.bucket}|${buildSig(n)}`;
        sigByKey.set(n.key, gs);
        let arr = ghostGroups.get(gs);
        if (!arr) { arr = []; ghostGroups.set(gs, arr); }
        arr.push(n);
        continue;
      }
      const s = buildSig(n);
      sigByKey.set(n.key, s);
      let entry = groups.get(s);
      if (!entry) {
        entry = { items: [], hasHot: false, byBucket: null };
        groups.set(s, entry);
      }
      entry.items.push(n);
      if (!entry.hasHot && isHotBucket(n.bucket)) entry.hasHot = true;
    }
    const usedGroupSigs = new Set();
    const bucketSubLabel = (bucket, len, ok, wt) => {
      const prefix = P.cluster_bucket_prefix_label(strMax(bucket, 32), isGhostBucket(bucket));
      return prefix ? `${len} ${prefix}` : `${ok}/${len} done${ok < len && wt > 0 ? ` · ${wt} review` : ''}`;
    };
    const makeFanCluster = (ck, grp, fixedBucket) => {
      let ok = 0;
      let wt = 0;
      for (let i = 0; i < grp.length; i++) {
        if (grp[i].bucket === 'ok') ok += 1;
        else if (grp[i].bucket === 'waiting') wt += 1;
      }
      const lbl = deriveGroupLabel(grp);
      const bucket = fixedBucket || (ok === grp.length ? 'ok' : wt > 0 ? 'waiting' : 'pending');
      const sub = fixedBucket ? bucketSubLabel(fixedBucket, grp.length, ok, wt)
        : `${ok}/${grp.length} done${ok < grp.length && wt > 0 ? ` · ${wt} review` : ''}`;
      return {
        members: grp,
        node: {
          key: ck, kind: 'cluster', id: ck, shape: 'cluster', title: `${lbl} · ${grp.length}`, subtitle: sub,
          tooltip: `${lbl}: ${grp.length} grouped items (${sub}). Click to expand.`,
          bucket, children: grp.map((m) => m.key),
        },
      };
    };
    const pass1Changed = applyPass((n) => {
      const s = sigByKey.get(n.key);
      if (!s) return null;
      if (isGhostBucket(n.bucket)) {
        if (usedGroupSigs.has(s)) return null;
        const gGrp = ghostGroups.get(s);
        const dec = P.classify_fan_cluster(gGrp ? gGrp.length : 0, false, strMax(n.bucket, 32), 0, 0, 0, isLarge, true, false);
        if (!dec.cluster) return null;
        usedGroupSigs.add(s);
        const ck = `cluster:fan:g:${n.bucket}:${gGrp[0].key}`;
        if (expandedClusters.has(ck)) return null;
        return makeFanCluster(ck, gGrp, dec.fixed_bucket || n.bucket);
      }
      const entry = groups.get(s);
      if (!entry) return null;
      const grp = entry.items;
      if (!entry.hasHot) {
        if (!P.classify_fan_cluster(grp.length, false, strMax(n.bucket, 32), grp.length, 0, 0, isLarge, false, false).cluster) return null;
        if (usedGroupSigs.has(s)) return null;
        usedGroupSigs.add(s);
        const ck = `cluster:fan:${grp[0].key}`;
        if (expandedClusters.has(ck)) return null;
        return makeFanCluster(ck, grp, null);
      }
      if (!entry.byBucket && grp.length >= 8) {
        entry.byBucket = new Map();
        for (let i = 0; i < grp.length; i++) {
          const m = grp[i];
          const b = m.bucket || 'pending';
          let sub = entry.byBucket.get(b);
          if (!sub) { sub = []; entry.byBucket.set(b, sub); }
          sub.push(m);
        }
      }
      const b = n.bucket || 'pending';
      const bSig = `${s}\x1f${b}`;
      if (usedGroupSigs.has(bSig)) return null;
      const sub = entry.byBucket ? entry.byBucket.get(b) : null;
      const okLen = entry.byBucket ? (entry.byBucket.get('ok') || []).length : 0;
      const pendLen = entry.byBucket ? (entry.byBucket.get('pending') || []).length : 0;
      const dec = P.classify_fan_cluster(grp.length, true, strMax(b, 32), sub ? sub.length : 0, okLen, pendLen, isLarge, false, isHotBucket(b));
      if (!dec.cluster) return null;
      if (dec.use_cool) {
        const coolSig = `${s}\x1fcool`;
        if (usedGroupSigs.has(coolSig)) return null;
        usedGroupSigs.add(coolSig);
        const cool = [];
        for (let i = 0; i < grp.length; i++) {
          const mb = grp[i].bucket || 'pending';
          if (mb === 'ok' || mb === 'pending') cool.push(grp[i]);
        }
        const ck = `cluster:fan:${grp[0].key}:cool`;
        if (expandedClusters.has(ck)) return null;
        return makeFanCluster(ck, cool, null);
      }
      usedGroupSigs.add(bSig);
      const ck = `cluster:fan:${grp[0].key}:${b}`;
      if (expandedClusters.has(ck)) return null;
      return makeFanCluster(ck, sub, dec.fixed_bucket || b);
    });
    const { byKey, inM: cIn, outM: cOut } = pass1Changed ? buildAdj(nodes, edges) : adj1;
    const isSettled = (n) => n && n.shape === 'rect' && n.bucket === 'ok' && !n.dock && !n.noCluster;
    applyPass((n, visited) => {
      const preds = cIn.get(n.key) || [];
      const succs = cOut.get(n.key) || [];
      const starts = isSettled(n) && succs.length === 1
        && !(preds.length === 1 && isSettled(byKey.get(preds[0])) && (cOut.get(preds[0]) || []).length === 1);
      if (!starts) return null;
      const chain = [n];
      let cur = byKey.get(succs[0]);
      while (cur && !visited.has(cur.key) && isSettled(cur) && (cIn.get(cur.key) || []).length === 1) {
        chain.push(cur);
        const ns = cOut.get(cur.key) || [];
        if (ns.length !== 1) break;
        cur = byKey.get(ns[0]);
      }
      const ck = `cluster:chain:${chain[0].key}`;
      if (chain.length < 3 || expandedClusters.has(ck)) return null;
      const tipPath = chain.length > 12
        ? `${chain.slice(0, 5).map((x) => x.title).join(' → ')} → … (+${chain.length - 8}) → ${chain.slice(-3).map((x) => x.title).join(' → ')}`
        : chain.map((x) => x.title).join(' → ');
      return {
        members: chain,
        node: {
          key: ck, kind: 'cluster', id: ck, shape: 'cluster', title: `${chain.length} settled steps`,
          subtitle: `${trim(chain[0].title, 10)} → ${trim(chain[chain.length - 1].title, 10)}`,
          tooltip: `${tipPath}. Click to expand.`, bucket: 'ok', children: chain.map((x) => x.key),
        },
      };
    });
    return { nodes, edges, hasCollapsed };
  }
  function buildOrderedLayers(nodes, edges) {
    const adj = buildAdj(nodes, edges);
    const depths = computeDepths(nodes, edges, adj);
    const layers = [];
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[i];
      const d = depths.get(n.key) || 0;
      (layers[d] ||= []).push(n);
    }
    const dense = [];
    for (let i = 0; i < layers.length; i++) if (layers[i] && layers[i].length) dense.push(layers[i]);
    if (dense.length <= 1) return dense;
    const origIdx = new Map();
    const posMap = new Map();
    for (let i = 0; i < nodes.length; i++) origIdx.set(nodes[i].key, i);
    for (let li = 0; li < dense.length; li++) {
      const l = dense[li];
      for (let idx = 0; idx < l.length; idx++) posMap.set(l[idx].key, idx);
    }
    const { inM: parents, outM: children } = adj;
    const score = new Map();
    const nbScratch = [];
    const computeScore = (nbs, fallback, useMedian) => {
      if (!nbs || !nbs.length) return fallback;
      nbScratch.length = 0;
      for (let j = 0; j < nbs.length; j++) {
        const v = posMap.get(nbs[j]);
        if (v !== undefined) nbScratch.push(v);
      }
      if (!nbScratch.length) return fallback;
      if (nbScratch.length <= 2048) return P.compute_layer_score(nbScratch, Number.isFinite(fallback) ? fallback : 0, useMedian);
      if (!useMedian) return nbScratch.reduce((s, v) => s + v, 0) / nbScratch.length;
      nbScratch.sort((a, b) => a - b);
      const mid = nbScratch.length >> 1;
      return (nbScratch.length & 1) ? nbScratch[mid] : (nbScratch[mid - 1] + nbScratch[mid]) * 0.5;
    };
    const sortBy = (layer, nbMap, pass) => {
      if (layer.length <= 1 || layer.length > CROSSING_REDUCE_MAX_LAYER) return;
      const useMedian = layer.length > CROSSING_REDUCE_BARY_MAX_LAYER;
      if (useMedian && pass > 0) return;
      score.clear();
      for (let i = 0; i < layer.length; i++) {
        const key = layer[i].key;
        score.set(key, computeScore(nbMap.get(key), posMap.get(key), useMedian));
      }
      layer.sort((a, b) => {
        const sa = score.get(a.key);
        const sb = score.get(b.key);
        return Math.abs(sa - sb) > 0.01 ? sa - sb : (origIdx.get(a.key) || 0) - (origIdx.get(b.key) || 0);
      });
      for (let i = 0; i < layer.length; i++) posMap.set(layer[i].key, i);
    };
    for (let pass = 0; pass < 2; pass++) {
      for (let i = 1; i < dense.length; i++) sortBy(dense[i], parents, pass);
      for (let i = dense.length - 2; i >= 0; i--) sortBy(dense[i], children, pass);
    }
    return dense;
  }

  const DOCK_TASK_WINDOW = 24;
  const DOCK_PROG_SEG_CAP = 48;
  const SPATIAL_NODE_CELL_CAP = 16;
  const SPATIAL_EDGE_CELL_CAP = 16;
  const _dc = P.dock_constants();
  const DOCK = {
    STEM_H: _dc.stem_h, GAP: _dc.gap, STACK_PAD: _dc.stack_pad, SINGLE_W: _dc.single_w,
    SINGLE_H: _dc.single_h, TASK_W: _dc.task_w, TASK_H: _dc.task_h, TASK_GAP_X: _dc.task_gap_x,
    TASK_GAP_Y: _dc.task_gap_y, DRAWER_PAD: _dc.drawer_pad, DRAWER_HDR: _dc.drawer_hdr,
    DRAWER_PROG_H: _dc.drawer_prog_h, PAGER_H: _dc.pager_h, FOLDED_HDR: _dc.folded_hdr,
    FOLDED_ROW_H: _dc.folded_row_h, FOLDED_ROW_GAP: _dc.folded_row_gap,
  };
  const dockPageBySwarm = new Map();
  function getDockBranchPage(swarmId) {
    const k = String(swarmId || '');
    return k ? (dockPageBySwarm.get(k) || 0) : 0;
  }
  function setDockBranchPage(swarmId, page) {
    const k = String(swarmId || '');
    if (!k) return 0;
    const p = Math.max(0, Math.floor(Number(page) || 0));
    if (p === 0) dockPageBySwarm.delete(k);
    else {
      if (dockPageBySwarm.size >= 64) dockPageBySwarm.delete(dockPageBySwarm.keys().next().value);
      dockPageBySwarm.set(k, p);
    }
    return p;
  }
  function clearDockPages() {
    dockPageBySwarm.clear();
  }
  function humanizeTaskTitle(raw) {
    const s = String(raw || '').trim();
    if (!s) return '';
    const canPrefix = s.length <= 128 && /^[\x00-\x7f]*$/.test(s);
    const base = canPrefix ? P.strip_task_title_prefix(s) : s;
    return base.split(/[_\-\s]+/).filter(Boolean).map((w) => {
      const lo = w.toLowerCase();
      const sp = (lo.length <= 64 && strMax(lo, 64) === lo) ? P.special_dock_word(lo) : '';
      if (sp) return sp;
      if (lo.length <= 32 && strMax(lo, 32) === lo && P.is_dock_acronym(lo)) return lo.toUpperCase();
      return w.charAt(0).toUpperCase() + w.slice(1);
    }).join(' ');
  }
  const DOCK_PROG_COLORS = {
    ok: P.dock_prog_color('ok'),
    running: P.dock_prog_color('running'),
    review: P.dock_prog_color('review'),
    waiting: P.dock_prog_color('waiting'),
    waiting_hold: P.dock_prog_color('waiting_hold'),
    needs_input: P.dock_prog_color('needs_input'),
    recovering: P.dock_prog_color('recovering'),
    blocked: P.dock_prog_color('blocked'),
    failed: P.dock_prog_color('failed'),
    pending: P.dock_prog_color('pending'),
  };
  function getDockProgressStyle() {
    return P.normalize_progress_style(strMax(String(N.ui?.getProgressStyle?.() || 'breakout').trim().toLowerCase(), 32));
  }
  function normalizeDockProgBucket(raw) {
    return P.normalize_dock_prog_bucket(strMax(String(raw || '').toLowerCase(), 32));
  }
  function dockProgressSegments(br) {
    const tasks = br?.tasks || [];
    if (tasks.length) {
      if (tasks.length <= DOCK_PROG_SEG_CAP) {
        return tasks.map((t) => ({
          bucket: normalizeDockProgBucket(t.bucket),
          label: `${t.title || humanizeTaskTitle(t.name) || 'Task'} · ${t.subtitle || t.bucket || 'pending'}`,
        }));
      }
      const out = new Array(DOCK_PROG_SEG_CAP);
      for (let i = 0; i < DOCK_PROG_SEG_CAP; i++) {
        const s = Math.floor((i * tasks.length) / DOCK_PROG_SEG_CAP);
        const e = Math.max(s + 1, Math.floor(((i + 1) * tasks.length) / DOCK_PROG_SEG_CAP));
        let worst = 'ok';
        for (let j = s; j < e; j++) {
          const b = normalizeDockProgBucket(tasks[j].bucket);
          if (P.dock_prog_rank(b) > P.dock_prog_rank(worst)) worst = b;
        }
        out[i] = { bucket: worst, label: `Tasks ${s + 1}–${e} of ${tasks.length} · ${worst}` };
      }
      return out;
    }
    const total = Number(br?.taskCount || br?.subtreeTaskCount || 0);
    if (total <= 0) return [];
    const cap = Math.min(total, 16);
    const acc = Math.min(cap, Math.round((Number(br?.acceptedTasks || br?.subtreeAcceptedTasks || 0) / total) * cap));
    const remBucket = normalizeDockProgBucket(br?.bucket);
    const out = [];
    for (let i = 0; i < cap; i++) {
      const b = i < acc ? 'ok' : (i === acc && remBucket !== 'ok' ? remBucket : 'pending');
      out.push({ bucket: b, label: `${br.title || br.swarmId || 'Sub-swarm'} · ${br.statLabel || b}` });
    }
    return out;
  }
  function measureExpandedBranch(br) {
    const minW = 300;
    const tasks = br.tasks || [];
    const totalTasks = tasks.length;
    const progH = dockProgressSegments(br).length ? DOCK.DRAWER_PROG_H : 0;
    if (br.loading && !totalTasks) {
      return { w: minW, h: DOCK.DRAWER_PAD * 2 + DOCK.DRAWER_HDR + progH + 24, rows: [], progH, totalTasks: 0, page: 0, pageCount: 1, pageStart: 0, pageEnd: 0, pagerH: 0 };
    }
    if (!totalTasks) {
      const fb = br.orphanDock ? measureDock(br.orphanDock) : null;
      return {
        w: Math.max(minW, (fb ? fb.w : 220) + DOCK.DRAWER_PAD * 2),
        h: DOCK.DRAWER_PAD * 2 + DOCK.DRAWER_HDR + progH + (fb ? fb.h : 22), rows: [], orphanMetrics: fb, progH,
        totalTasks: 0, page: 0, pageCount: 1, pageStart: 0, pageEnd: 0, pagerH: 0,
      };
    }
    const rawPage = Number.isFinite(br.page) ? br.page : getDockBranchPage(br.swarmId);
    const { page_count: pageCount, page, page_start: pageStart, page_end: pageEnd, pager_h: pagerH } = P.expanded_branch_page_info(
      Math.min(1e9, totalTasks),
      Math.max(-1, Math.min(1e6, Math.floor(finiteNum(rawPage, 0)))),
    );
    const visibleTasks = totalTasks > DOCK_TASK_WINDOW ? tasks.slice(pageStart, pageEnd) : tasks;
    const rows = [];
    let curRow = [];
    let curW = 0;
    for (const t of visibleTasks) {
      const subM = t.dock ? measureDock(t.dock) : null;
      const fw = Math.max(DOCK.TASK_W, subM ? subM.w : 0);
      const fh = DOCK.TASK_H + (subM ? DOCK.STEM_H + subM.h : 0);
      if (curRow.length && (curRow.length >= 4 || curW + DOCK.TASK_GAP_X + fw > 740)) {
        rows.push(curRow);
        curRow = [];
        curW = 0;
      }
      curRow.push({ task: t, subM, fw, fh });
      curW = curRow.length === 1 ? fw : curW + DOCK.TASK_GAP_X + fw;
    }
    if (curRow.length) rows.push(curRow);
    let maxRowW = 0;
    let bodyH = 0;
    rows.forEach((row, rIdx) => {
      row._w = row.reduce((s, it, i) => s + it.fw + (i > 0 ? DOCK.TASK_GAP_X : 0), 0);
      let rh = DOCK.TASK_H;
      for (let i = 0; i < row.length; i++) if (row[i].fh > rh) rh = row[i].fh;
      row._h = rh;
      maxRowW = Math.max(maxRowW, row._w);
      bodyH += row._h + (rIdx > 0 ? DOCK.TASK_GAP_Y : 0);
    });
    if (pagerH) bodyH += pagerH;
    const orphanMetrics = br.orphanDock ? measureDock(br.orphanDock) : null;
    if (orphanMetrics) {
      maxRowW = Math.max(maxRowW, orphanMetrics.w);
      bodyH += DOCK.GAP + orphanMetrics.h;
    }
    const sz = P.expanded_branch_size(minW, maxRowW, progH, bodyH);
    return {
      w: sz.w, h: sz.h,
      rows, orphanMetrics, progH, totalTasks, page, pageCount, pageStart, pageEnd, pagerH,
    };
  }
  function measureDock(dock) {
    if (!dock) return null;
    const sections = [];
    let maxW = 0;
    let totalH = 0;
    for (const br of (dock.branches || [])) {
      const m = br.expanded
        ? { kind: 'drawer', branch: br, ...measureExpandedBranch(br) }
        : {
            kind: 'single', branch: br, w: DOCK.SINGLE_W, cardH: DOCK.SINGLE_H,
            h: DOCK.SINGLE_H + (br.descendantCount > 1 ? DOCK.STACK_PAD : 4), stackLayers: br.descendantCount > 1 ? 2 : 1,
          };
      maxW = Math.max(maxW, m.w);
      totalH += m.h + (sections.length ? DOCK.GAP : 0);
      sections.push(m);
    }
    const folded = dock.foldedDone || [];
    if (folded.length) {
      const open = Boolean(dock.foldedExpanded);
      const { w: fw, h: fh } = P.folded_dock_dimensions(folded.length, open, maxW);
      maxW = Math.max(maxW, fw);
      totalH += fh + (sections.length ? DOCK.GAP : 0);
      sections.push({ kind: 'folded', items: folded, open, w: fw, h: fh });
    }
    return sections.length ? { w: maxW, h: totalH, sections } : null;
  }
  const clampNum = (lo, v, hi) => P.clamp_f64(finiteNum(lo), finiteNum(v), finiteNum(hi));
  const lerpNum = (a, b, f) => P.lerp_f64(finiteNum(a), finiteNum(b), finiteNum(f));
  function normalizeUIScale(raw) {
    const clean = String(raw ?? '').trim().toLowerCase().replace(/%$/, '').trim();
    return P.normalize_ui_scale(strMax(clean, 32));
  }
  function readUIScalePref() {
    const raw = N.ui?.getUIScale?.() || N.store?.getState?.()?.prefs?.uiScale || N.state?.uiPrefs?.uiScale || 'auto';
    return normalizeUIScale(raw);
  }
  function optionCScaleMetrics(containerW, viewH, uiScaleArg) {
    const w = Math.max(0, finiteNum(containerW, 0));
    const h = Math.max(0, finiteNum(viewH, 0));
    const uiScale = (uiScaleArg !== undefined && uiScaleArg !== null && uiScaleArg !== '')
      ? normalizeUIScale(uiScaleArg)
      : readUIScalePref();
    return P.option_c_scale_metrics(w, h, uiScale);
  }
  function computeMaxPerRow(W, hasDense, pad, metrics) {
    return P.compute_max_per_row(finiteNum(W, 0), Boolean(hasDense), pad, metrics.t, metrics.cardWMin, metrics.gapX);
  }
  function computeLayout(nodes, edges, containerW, orientation, viewH = 0, uiScaleArg, metricWArg) {
    const metrics = optionCScaleMetrics(metricWArg || containerW, viewH, uiScaleArg);
    const layers = buildOrderedLayers(nodes, edges);
    const [pos, pad] = [new Map(), 16];
    if (!layers.length) return { layers, pos, contentW: containerW, contentH: 140, scaleMetrics: metrics };
    const dockMetrics = new Map();
    for (const n of nodes) {
      const m = n.dock ? measureDock(n.dock) : null;
      if (m) dockMetrics.set(n.key, m);
    }
    const isDense = (n) => n.shape === 'rect' && Boolean(n.dense);
    const isCluster = (n) => n.shape === 'cluster';
    const clusterH = P.cluster_node_height(metrics.t);
    const nodeH = (n) => (isCluster(n) ? clusterH : (isDense(n) ? metrics.cardH : 54));
    const placeBox = (n, x, y, nw, fx, fy, fw, layer) => {
      const [h, dm] = [nodeH(n), dockMetrics.get(n.key) || null];
      const fh = dm ? h + DOCK.STEM_H + dm.h : h;
      pos.set(n.key, {
        x, y, w: nw, h, fx, fy, fw, fh, dockM: dm, layer,
        wideInfo: metrics.wideInfo, scaleT: metrics.t,
      });
      return fh;
    };
    const isFlatParallelLR = orientation === 'LR' && layers.length === 1 && layers[0].length > 1;
    if (orientation === 'LR' && !isFlatParallelLR) {
      const [gapX, gapY, cols] = [
        edges.some((e) => e.isBranchCondition && e.label) ? metrics.lrGapXBranch : metrics.lrGapX,
        metrics.lrGapY,
        Math.max(1, layers.length),
      ];
      const { base_w: baseW, dense_w: denseW, cluster_w: clusterW } = P.lr_slot_widths(
        finiteNum(containerW, 0), cols, pad, gapX,
        metrics.baseLrMin, metrics.baseLrMax, metrics.denseLrMin, metrics.cardWMax, metrics.t,
      );
      const nwOf = (n) => (isDense(n) ? denseW : (isCluster(n) ? clusterW : baseW));
      const colWidths = layers.map((l) => {
        let mw = baseW;
        for (let i = 0; i < l.length; i++) {
          const w = Math.max(nwOf(l[i]), dockMetrics.get(l[i].key)?.w || 0);
          if (w > mw) mw = w;
        }
        return mw;
      });
      const colHeights = layers.map((l) => {
        let s = 0;
        for (let i = 0; i < l.length; i++) {
          const dm = dockMetrics.get(l[i].key);
          s += nodeH(l[i]) + (dm ? DOCK.STEM_H + dm.h : 0) + (i > 0 ? gapY : 0);
        }
        return s;
      });
      let maxColH = 54;
      for (let i = 0; i < colHeights.length; i++) if (colHeights[i] > maxColH) maxColH = colHeights[i];
      let curX = pad;
      layers.forEach((layer, cIdx) => {
        const cw = colWidths[cIdx];
        let curY = pad + Math.floor((maxColH - colHeights[cIdx]) / 2);
        for (const n of layer) {
          const nw = nwOf(n);
          curY += placeBox(n, curX + Math.floor((cw - nw) / 2), curY, nw, curX, curY, cw, cIdx) + gapY;
        }
        curX += cw + gapX;
      });
      return {
        layers, pos,
        contentW: Math.max(164, curX - gapX + pad),
        contentH: Math.max(164, maxColH + pad * 2 + 46),
        scaleMetrics: metrics,
      };
    }
    const W = Math.max(280, Math.floor(finiteNum(containerW, 280)));
    const [gapX, gapY, subRowGap] = [metrics.gapX, metrics.gapY, isFlatParallelLR ? metrics.lrGapY : metrics.subRowGap];
    const hasDense = nodes.some(isDense);
    const maxPerRow = computeMaxPerRow(W, hasDense, pad, metrics);
    let curY = pad;
    layers.forEach((layer, lIdx) => {
      const rows = [];
      for (let i = 0; i < layer.length; i += maxPerRow) rows.push(layer.slice(i, i + maxPerRow));
      rows.forEach((row, rIdx) => {
        const m = row.length;
        const { base_w: baseW, dense_w: denseW, cluster_w: clusterW } = P.td_slot_widths(
          W, pad, gapX, m, hasDense,
          metrics.singleCapW, metrics.baseWMin, metrics.baseWMax, metrics.cardWMin, metrics.cardWMax,
        );
        const nwOf = (n) => (isDense(n) ? denseW : (isCluster(n) ? clusterW : baseW));
        const slotW = row.map((n) => Math.max(nwOf(n), dockMetrics.get(n.key)?.w || 0));
        let curX = Math.max(pad, Math.floor((W - (slotW.reduce((s, sw) => s + sw, 0) + (m - 1) * gapX)) / 2));
        let rowMaxH = 0;
        row.forEach((n, idx) => {
          const [sw, nw] = [slotW[idx], nwOf(n)];
          rowMaxH = Math.max(rowMaxH, placeBox(n, curX + Math.floor((sw - nw) / 2), curY, nw, curX, curY, sw, lIdx));
          // A narrow screen wraps siblings, but it must not imply a dependency
          // between them. Reserve side routes around the intervening cards.
          if (rows.length > 1 && maxPerRow === 1) {
            const box = pos.get(n.key);
            box.aboveSibling = rIdx > 0;
            box.belowSibling = rIdx < rows.length - 1;
          }
          curX += sw + gapX;
        });
        curY += rowMaxH + (rIdx < rows.length - 1 ? subRowGap : 0);
      });
      if (lIdx < layers.length - 1) curY += gapY;
    });
    let [minX, maxX] = [Infinity, 0];
    for (const p of pos.values()) {
      minX = Math.min(minX, p.fx ?? p.x);
      maxX = Math.max(maxX, p.fx !== undefined ? p.fx + p.fw : p.x + p.w);
    }
    if (Number.isFinite(minX) && minX > pad) {
      const sh = minX - pad;
      for (const p of pos.values()) {
        p.x -= sh;
        if (p.fx !== undefined) p.fx -= sh;
      }
      maxX -= sh;
    }
    return { layers, pos, contentW: Math.max(164, maxX + pad), contentH: Math.max(164, curY + pad + 46), scaleMetrics: metrics };
  }
  function edgeGeometry(src, dst, orientation) {
    const eg = P.compute_edge_geometry_values(
      finiteNum(src.x), finiteNum(src.y), finiteNum(src.w), finiteNum(src.h), finiteNum(src.fh, 0), Boolean(src.belowSibling),
      finiteNum(dst.x), finiteNum(dst.y), finiteNum(dst.w), finiteNum(dst.h), Boolean(dst.aboveSibling), orientation === 'LR',
    );
    if (eg.is_lr) {
      return { d: `M ${eg.x1} ${eg.y1} C ${eg.x1 + eg.dx_or_dy} ${eg.y1}, ${eg.x2 - eg.dx_or_dy} ${eg.y2}, ${eg.x2} ${eg.y2}`, lx: eg.lx, ly: eg.ly };
    }
    if (eg.is_sibling) {
      const start = src.belowSibling ? `M ${eg.sx} ${eg.sy} Q ${eg.lane} ${eg.sy} ${eg.lane} ${eg.sy + 10}`
        : `M ${eg.sx} ${eg.sy} C ${eg.sx} ${eg.sy + 26}, ${eg.lane} ${eg.sy + 6}, ${eg.lane} ${eg.sy + 30}`;
      const end = dst.aboveSibling ? `V ${eg.ty - 10} Q ${eg.lane} ${eg.ty} ${eg.tx} ${eg.ty}`
        : `V ${eg.ty - 30} C ${eg.lane} ${eg.ty - 6}, ${eg.tx} ${eg.ty - 26}, ${eg.tx} ${eg.ty}`;
      return { d: start + ' ' + end, lx: eg.lx, ly: eg.ly };
    }
    return { d: `M ${eg.x1} ${eg.y1} C ${eg.x1} ${eg.y1 + eg.dx_or_dy}, ${eg.x2} ${eg.y2 - eg.dx_or_dy}, ${eg.x2} ${eg.y2}`, lx: eg.lx, ly: eg.ly };
  }

  function buildSpatialIndex(nodes, edges, pos, cellSize = 320) {
    const inv = 1 / cellSize;
    const keyOf = (cx, cy) => (cy + 0x80000) * 0x1000000 + (cx + 0x80000);
    const indexRect = (rec, cap, cells, longArr) => {
      const sb = P.spatial_cell_bounds(rec.x0, rec.y0, rec.x1, rec.y1, inv, cap);
      if (sb.overflow) {
        longArr.push(rec);
        return 0;
      }
      let refs = 0;
      for (let cy = sb.cy0; cy <= sb.cy1; cy++) {
        for (let cx = sb.cx0; cx <= sb.cx1; cx++) {
          const ck = keyOf(cx, cy);
          let bucket = cells.get(ck);
          if (!bucket) { bucket = []; cells.set(ck, bucket); }
          bucket.push(rec);
          refs += 1;
        }
      }
      return refs;
    };
    const [nodeItems, nodeCells, longNodes] = [[], new Map(), []];
    let nodeRefs = 0;
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[i];
      const b = pos.get(n.key);
      if (!b) continue;
      const x0 = Math.min(b.x, b.fx ?? b.x) - 4;
      const y0 = b.y - 4;
      const x1 = Math.max(b.x + b.w, b.fx !== undefined ? b.fx + b.fw : b.x + b.w) + 4;
      const y1 = b.y + (b.fh || b.h) + 4;
      const rec = { key: n.key, x0, y0, x1, y1 };
      nodeItems.push(rec);
      nodeRefs += indexRect(rec, SPATIAL_NODE_CELL_CAP, nodeCells, longNodes);
    }
    const [edgeItems, edgeCells, longEdges] = [[], new Map(), []];
    let edgeRefs = 0;
    for (let i = 0; i < edges.length; i++) {
      const e = edges[i];
      const s = pos.get(e.from);
      const d = pos.get(e.to);
      if (!s || !d) continue;
      const rec = {
        key: e.key,
        x0: Math.min(s.x, d.x) - 24, y0: Math.min(s.y, d.y) - 24,
        x1: Math.max(s.x + s.w, d.x + d.w) + 24, y1: Math.max(s.y + (s.fh || s.h), d.y + (d.fh || d.h)) + 24,
      };
      edgeItems.push(rec);
      edgeRefs += indexRect(rec, SPATIAL_EDGE_CELL_CAP, edgeCells, longEdges);
    }
    const hits = (r, x0, y0, x1, y1) => r.x1 >= x0 && r.x0 <= x1 && r.y1 >= y0 && r.y0 <= y1;
    const collect = (items, cells, extras, x0, y0, x1, y1, outSet, outArr) => {
      const sb = (Number.isFinite(x0) && Number.isFinite(y0) && Number.isFinite(x1) && Number.isFinite(y1))
        ? P.spatial_cell_bounds(x0, y0, x1, y1, inv, Math.min(1e9, items.length))
        : { cx0: 0, cy0: 0, cx1: 0, cy1: 0, overflow: true };
      const { cx0, cy0, cx1, cy1, overflow } = sb;
      if (overflow) {
        for (let i = 0; i < items.length; i++) {
          const r = items[i];
          if (hits(r, x0, y0, x1, y1)) {
            outSet.add(r.key);
            if (outArr) outArr.push(r.key);
          }
        }
        return;
      }
      for (let cy = cy0; cy <= cy1; cy++) {
        for (let cx = cx0; cx <= cx1; cx++) {
          const bucket = cells.get(keyOf(cx, cy));
          if (!bucket) continue;
          for (let i = 0; i < bucket.length; i++) {
            const r = bucket[i];
            if (!outSet.has(r.key) && hits(r, x0, y0, x1, y1)) {
              outSet.add(r.key);
              if (outArr) outArr.push(r.key);
            }
          }
        }
      }
      if (extras) {
        for (let i = 0; i < extras.length; i++) {
          const r = extras[i];
          if (!outSet.has(r.key) && hits(r, x0, y0, x1, y1)) {
            outSet.add(r.key);
            if (outArr) outArr.push(r.key);
          }
        }
      }
    };
    return {
      query(x0, y0, x1, y1) {
        const nodeKeys = new Set();
        const nodeKeyList = [];
        const edgeKeys = new Set();
        const edgeKeyList = [];
        collect(nodeItems, nodeCells, longNodes, x0, y0, x1, y1, nodeKeys, nodeKeyList);
        collect(edgeItems, edgeCells, longEdges, x0, y0, x1, y1, edgeKeys, edgeKeyList);
        return { nodeKeys, nodeKeyList, edgeKeys, edgeKeyList };
      },
      queryNodeKeys(x0, y0, x1, y1) {
        const nodeKeys = new Set();
        collect(nodeItems, nodeCells, longNodes, x0, y0, x1, y1, nodeKeys, null);
        return nodeKeys;
      },
      getStats: () => ({
        nodeRefs, edgeRefs, longNodes: longNodes.length, longEdges: longEdges.length,
        nodeCells: nodeCells.size, edgeCells: edgeCells.size,
      }),
    };
  }

  Object.assign(G, {
    extractTaskDeps, computeTaskRecoveryLineage, clusterGraph, buildSpatialIndex, DOCK, DOCK_PROG_COLORS,
    DOCK_TASK_WINDOW, getDockBranchPage, setDockBranchPage, clearDockPages,
    humanizeTaskTitle, getDockProgressStyle, dockProgressSegments, clampNum, lerpNum,
    readUIScalePref, optionCScaleMetrics, computeLayout, edgeGeometry,
  });
})(window);
