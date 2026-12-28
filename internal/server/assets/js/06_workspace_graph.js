/* BEGIN faric app -experimental-app -profile js -global __nectereWorkspaceGraphPolicy 06_workspace_graph_policy.fari */
// Source SHA256: 252f0e3ef0ccfaec53b9df32feb4046e451ffa73abf91b3a534b1767c0975583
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
const _FARI_MAX_ALLOC_BYTES = 8388608n;

const _FARI_SCH_0 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_3 = {"kind":"Utf8","min":0,"max":512};
const _FARI_SCH_4 = {"kind":"Int32"};
const _FARI_SCH_5 = {"kind":"UInt64"};
const _FARI_SCH_6 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_7 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_8 = {"kind":"Bool"};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["WsStatusStyle"] = {"kind":"Record","name":"WsStatusStyle","fields":[{"name":"key","jsonName":"key","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"color","jsonName":"color","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"tint","jsonName":"tint","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"text","jsonName":"text","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"label","jsonName":"label","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};
_FARI_TYPES["WsElementSpec"] = {"kind":"Record","name":"WsElementSpec","fields":[{"name":"found","jsonName":"found","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"key","jsonName":"key","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"symbol","jsonName":"symbol","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":8}},{"name":"z","jsonName":"z","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"shells","jsonName":"shells","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"c1","jsonName":"c1","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"c2","jsonName":"c2","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"core","jsonName":"core","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};
_FARI_TYPES["WsCrownSummary"] = {"kind":"Record","name":"WsCrownSummary","fields":[{"name":"done","jsonName":"done","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"active","jsonName":"active","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"pending","jsonName":"pending","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["WsCrossLinkStyle"] = {"kind":"Record","name":"WsCrossLinkStyle","fields":[{"name":"kind","jsonName":"kind","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"color","jsonName":"color","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"halo_opacity","jsonName":"halo_opacity","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"halo_width","jsonName":"halo_width","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"flow_opacity","jsonName":"flow_opacity","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"flow_width","jsonName":"flow_width","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"dasharray","jsonName":"dasharray","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":8}},{"name":"is_lineage","jsonName":"is_lineage","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"pill_stroke_opacity","jsonName":"pill_stroke_opacity","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};
_FARI_TYPES["WsCrossLinkArc"] = {"kind":"Record","name":"WsCrossLinkArc","fields":[{"name":"x1","jsonName":"x1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y1","jsonName":"y1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"x2","jsonName":"x2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y2","jsonName":"y2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cx1","jsonName":"cx1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cy1","jsonName":"cy1","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cx2","jsonName":"cx2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cy2","jsonName":"cy2","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"mid_x","jsonName":"mid_x","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"mid_y","jsonName":"mid_y","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};
_FARI_TYPES["PortalGridMetrics"] = {"kind":"Record","name":"PortalGridMetrics","fields":[{"name":"cols","jsonName":"cols","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"base_w","jsonName":"base_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"card_w","jsonName":"card_w","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"card_h","jsonName":"card_h","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["CanvasPortalGrid"] = {"kind":"Record","name":"CanvasPortalGrid","fields":[{"name":"cols","jsonName":"cols","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"rows","jsonName":"rows","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"width","jsonName":"width","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"height","jsonName":"height","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["PortalTextMetrics"] = {"kind":"Record","name":"PortalTextMetrics","fields":[{"name":"title_limit","jsonName":"title_limit","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"meta_limit","jsonName":"meta_limit","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["FitViewMetrics"] = {"kind":"Record","name":"FitViewMetrics","fields":[{"name":"fit_scale","jsonName":"fit_scale","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"tx","jsonName":"tx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"ty","jsonName":"ty","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function clamp_f64(val, lo, hi) {
  val = _fariValidate(_FARI_SCH_0, val, "val");
  lo = _fariValidate(_FARI_SCH_0, lo, "lo");
  hi = _fariValidate(_FARI_SCH_0, hi, "hi");
  const _fari_op_1 = val;
  let _fari_if_2;
  if (_fariFloatRel("<", _fari_op_1, lo, "canonical")) {
    _fari_if_2 = lo;
  } else {
    const _fari_op_3 = val;
    let _fari_if_4;
    if (_fariFloatRel(">", _fari_op_3, hi, "canonical")) {
      _fari_if_4 = hi;
    } else {
      _fari_if_4 = val;
    }
    _fari_if_2 = _fari_if_4;
  }
  return _fari_if_2;
}

function resolve_ws_status_style(st) {
  st = _fariValidate(_FARI_SCH_1, st, "st");
  const _fari_op_5 = st;
  let _fari_or_6 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_5, "ok"))) {
    const _fari_op_7 = st;
    _fari_or_6 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_7, "accepted"));
  }
  let _fari_or_8 = true;
  if (!(_fari_or_6)) {
    const _fari_op_9 = st;
    _fari_or_8 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_9, "completed"));
  }
  let _fari_or_10 = true;
  if (!(_fari_or_8)) {
    const _fari_op_11 = st;
    _fari_or_10 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_11, "done"));
  }
  let _fari_or_12 = true;
  if (!(_fari_or_10)) {
    const _fari_op_13 = st;
    _fari_or_12 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_13, "settled"));
  }
  if (_fari_or_12) {
    const _fari_rec_14 = _fariBrand("record", { key: "done", color: "#42ffc0", tint: "rgba(66, 255, 192, 0.16)", text: "#a7f3d0", label: "Done" });
    return _fari_rec_14;
  }
  const _fari_op_15 = st;
  let _fari_or_16 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_15, "recovering"))) {
    const _fari_op_17 = st;
    _fari_or_16 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_17, "recover"));
  }
  if (_fari_or_16) {
    const _fari_rec_18 = _fariBrand("record", { key: "recovering", color: "#31f6e1", tint: "rgba(49, 246, 225, 0.16)", text: "#b8fff6", label: "Recovering" });
    return _fari_rec_18;
  }
  const _fari_op_19 = st;
  let _fari_or_20 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_19, "running"))) {
    const _fari_op_21 = st;
    _fari_or_20 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_21, "active"));
  }
  let _fari_or_22 = true;
  if (!(_fari_or_20)) {
    const _fari_op_23 = st;
    _fari_or_22 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_23, "claimed"));
  }
  let _fari_or_24 = true;
  if (!(_fari_or_22)) {
    const _fari_op_25 = st;
    _fari_or_24 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_25, "in_progress"));
  }
  let _fari_or_26 = true;
  if (!(_fari_or_24)) {
    const _fari_op_27 = st;
    _fari_or_26 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_27, "working"));
  }
  let _fari_or_28 = true;
  if (!(_fari_or_26)) {
    const _fari_op_29 = st;
    _fari_or_28 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_29, "leased"));
  }
  if (_fari_or_28) {
    const _fari_rec_30 = _fariBrand("record", { key: "active", color: "#c097ff", tint: "rgba(192, 151, 255, 0.18)", text: "#e5d4ff", label: "Active" });
    return _fari_rec_30;
  }
  const _fari_op_31 = st;
  let _fari_or_32 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_31, "needs_input"))) {
    const _fari_op_33 = st;
    _fari_or_32 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_33, "input"));
  }
  let _fari_or_34 = true;
  if (!(_fari_or_32)) {
    const _fari_op_35 = st;
    _fari_or_34 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_35, "waiting_input"));
  }
  let _fari_or_36 = true;
  if (!(_fari_or_34)) {
    const _fari_op_37 = st;
    _fari_or_36 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_37, "pending_permission"));
  }
  if (_fari_or_36) {
    const _fari_rec_38 = _fariBrand("record", { key: "needs_input", color: "#ff9551", tint: "rgba(255, 149, 81, 0.18)", text: "#ffd2b3", label: "Needs input" });
    return _fari_rec_38;
  }
  const _fari_op_39 = st;
  let _fari_or_40 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_39, "reported"))) {
    const _fari_op_41 = st;
    _fari_or_40 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_41, "reviewed"));
  }
  let _fari_or_42 = true;
  if (!(_fari_or_40)) {
    const _fari_op_43 = st;
    _fari_or_42 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_43, "review"));
  }
  if (_fari_or_42) {
    const _fari_rec_44 = _fariBrand("record", { key: "review", color: "#ffcf4b", tint: "rgba(255, 207, 75, 0.16)", text: "#ffebb3", label: "In review" });
    return _fari_rec_44;
  }
  const _fari_op_45 = st;
  let _fari_or_46 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_45, "waiting_hold"))) {
    const _fari_op_47 = st;
    _fari_or_46 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_47, "hold"));
  }
  let _fari_or_48 = true;
  if (!(_fari_or_46)) {
    const _fari_op_49 = st;
    _fari_or_48 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_49, "paused"));
  }
  if (_fari_or_48) {
    const _fari_rec_50 = _fariBrand("record", { key: "waiting_hold", color: "#aab8d6", tint: "rgba(170, 184, 214, 0.16)", text: "#dbe3f4", label: "On hold" });
    return _fari_rec_50;
  }
  const _fari_op_51 = st;
  let _fari_or_52 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_51, "blocked"))) {
    const _fari_op_53 = st;
    _fari_or_52 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_53, "incomplete"));
  }
  if (_fari_or_52) {
    const _fari_rec_54 = _fariBrand("record", { key: "blocked", color: "#ff9c42", tint: "rgba(255, 156, 66, 0.18)", text: "#ffd6ad", label: "Blocked" });
    return _fari_rec_54;
  }
  const _fari_op_55 = st;
  let _fari_or_56 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_55, "waiting"))) {
    const _fari_op_57 = st;
    _fari_or_56 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_57, "waiting_gate"));
  }
  let _fari_or_58 = true;
  if (!(_fari_or_56)) {
    const _fari_op_59 = st;
    _fari_or_58 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_59, "parked"));
  }
  if (_fari_or_58) {
    const _fari_rec_60 = _fariBrand("record", { key: "waiting", color: "#a3afc7", tint: "rgba(163, 175, 199, 0.16)", text: "#dce2ef", label: "Waiting" });
    return _fari_rec_60;
  }
  const _fari_op_61 = st;
  let _fari_or_62 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_61, "failed"))) {
    const _fari_op_63 = st;
    _fari_or_62 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_63, "rejected"));
  }
  let _fari_or_64 = true;
  if (!(_fari_or_62)) {
    const _fari_op_65 = st;
    _fari_or_64 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_65, "breached"));
  }
  let _fari_or_66 = true;
  if (!(_fari_or_64)) {
    const _fari_op_67 = st;
    _fari_or_66 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_67, "error"));
  }
  let _fari_or_68 = true;
  if (!(_fari_or_66)) {
    const _fari_op_69 = st;
    _fari_or_68 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_69, "failed_safely"));
  }
  let _fari_or_70 = true;
  if (!(_fari_or_68)) {
    const _fari_op_71 = st;
    _fari_or_70 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_71, "specification_defect_reported"));
  }
  if (_fari_or_70) {
    const _fari_rec_72 = _fariBrand("record", { key: "failed", color: "#ff536d", tint: "rgba(255, 83, 109, 0.18)", text: "#ff97a5", label: "Issue" });
    return _fari_rec_72;
  }
  const _fari_op_73 = st;
  let _fari_or_74 = true;
  if (!(_fariEqTyped(_FARI_SCH_1, _fari_op_73, "skipped"))) {
    const _fari_op_75 = st;
    _fari_or_74 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_75, "cancelled"));
  }
  let _fari_or_76 = true;
  if (!(_fari_or_74)) {
    const _fari_op_77 = st;
    _fari_or_76 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_77, "pruned"));
  }
  let _fari_or_78 = true;
  if (!(_fari_or_76)) {
    const _fari_op_79 = st;
    _fari_or_78 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_79, "superseded"));
  }
  let _fari_or_80 = true;
  if (!(_fari_or_78)) {
    const _fari_op_81 = st;
    _fari_or_80 = Boolean(_fariEqTyped(_FARI_SCH_1, _fari_op_81, "bypassed"));
  }
  if (_fari_or_80) {
    const _fari_op_82 = st;
    let _fari_if_83;
    if (_fariEqTyped(_FARI_SCH_1, _fari_op_82, "superseded")) {
      _fari_if_83 = "#4b8a8e";
    } else {
      _fari_if_83 = "#64748b";
    }
    const col = _fari_if_83;
    const _fari_op_84 = col;
    const _fari_rec_85 = _fariBrand("record", { key: "pending", color: _fari_op_84, tint: "rgba(100, 116, 139, 0.16)", text: "#cbd5e1", label: "" });
    return _fari_rec_85;
  }
  const _fari_rec_86 = _fariBrand("record", { key: "pending", color: "#94a3b8", tint: "rgba(148, 163, 184, 0.14)", text: "#cbd5e1", label: "Pending" });
  return _fari_rec_86;
}

function infer_model_element_key(model_lower) {
  model_lower = _fariValidate(_FARI_SCH_2, model_lower, "model_lower");
  const _fari_op_87 = model_lower;
  let _fari_or_88 = true;
  if (!(_fari_op_87.includes("flash-lite"))) {
    const _fari_op_89 = model_lower;
    _fari_or_88 = Boolean(_fari_op_89.includes("lite"));
  }
  if (_fari_or_88) {
    return "flash-lite";
  }
  const _fari_op_90 = model_lower;
  if (_fari_op_90.includes("flash")) {
    return "flash-next";
  }
  const _fari_op_91 = model_lower;
  if (_fari_op_91.includes("pro")) {
    return "pro-next";
  }
  const _fari_op_92 = model_lower;
  let _fari_or_93 = true;
  if (!(_fari_op_92.includes("claude"))) {
    const _fari_op_94 = model_lower;
    _fari_or_93 = Boolean(_fari_op_94.includes("gpt"));
  }
  let _fari_or_95 = true;
  if (!(_fari_or_93)) {
    const _fari_op_96 = model_lower;
    _fari_or_95 = Boolean(_fari_op_96.includes("sonnet"));
  }
  let _fari_or_97 = true;
  if (!(_fari_or_95)) {
    const _fari_op_98 = model_lower;
    _fari_or_97 = Boolean(_fari_op_98.includes("opus"));
  }
  if (_fari_or_97) {
    return "3p";
  }
  return "";
}

function fallback_element_by_hash(seed) {
  seed = _fariValidate(_FARI_SCH_3, seed, "seed");
  const bs = _fariUtf8Encode(seed);
  const n = _fariCastNumeric(BigInt(bs.length), "UInt64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  let i = 0;
  let h = 2166136261n;
  let _fari_rep_res_99 = null;
  let _fari_rep_brk_100 = false;
  _fari_rep_1: for (let _fari_rit_101 = 0n; _fari_rit_101 < 520n; _fari_rit_101++) {
    const _fari_op_102 = i;
    if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_102, n) >= 0)) {
      _fari_rep_res_99 = h;
      _fari_rep_brk_100 = true;
      break _fari_rep_1;
    }
    const _fari_op_103 = bs;
    const _fari_op_104 = _fariBytesAt(_fari_op_103, _fariCastNumeric(i, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
    let _fari_uwo_105;
    if (_fari_op_104 && (_fariBrandOf(_fari_op_104) === "option" || _fariBrandOf(_fari_op_104) === undefined) && _fari_op_104.tag === "some") {
      _fari_uwo_105 = _fari_op_104.value;
    } else {
      _fari_uwo_105 = 0;
    }
    const ch = _fariCastNumeric(_fari_uwo_105, "UInt8", "UInt64", 0, 0, "half_even", "checked", "reject", "reject");
    const _fari_op_106 = h;
    const _fari_op_107 = _fariBitXor("UInt64", _fari_op_106, ch);
    const _fari_op_108 = _fariIntMul("UInt64", _fari_op_107, 16777619n, "checked");
    const next_h = _fariBitAnd("UInt64", _fari_op_108, 4294967295n);
    const _fari_op_109 = i;
    const _fari_cont_110 = _fariIntAdd("Int32", _fari_op_109, 1, "checked");
    const _fari_cont_111 = next_h;
    i = _fari_cont_110;
    h = _fari_cont_111;
    continue _fari_rep_1;
  }
  if (!_fari_rep_brk_100) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  const h_final = _fari_rep_res_99;
  const _fari_op_112 = h_final;
  const _fari_op_113 = _fariBitAnd("UInt64", _fari_op_112, 4294967295n);
  const idx = _fariIntMod("UInt64", _fari_op_113, 12n, "checked");
  const _fari_ms_114 = idx;
  let _fari_mr_115 = undefined;
  let _fari_mmatched_116 = false;
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 0n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "ti";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 1n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "kr";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 2n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "ar";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 3n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "xe";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 4n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "c";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 5n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "b";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 6n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "si";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 7n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "ga";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 8n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "he";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 9n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "li";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (_fariEqTyped(_FARI_SCH_5, _fari_ms_114, 10n)) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "h";
      }
    }
  }
  if (!_fari_mmatched_116) {
    if (true) {
      if (true) {
        _fari_mmatched_116 = true;
        _fari_mr_115 = "ne";
      }
    }
  }
  if (!_fari_mmatched_116) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_115;
}

function fallback_plasma_spec(key) {
  key = _fariValidate(_FARI_SCH_6, key, "key");
  const _fari_ms_117 = key;
  let _fari_mr_118 = undefined;
  let _fari_mmatched_119 = false;
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "ti")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_120 = _fariBrand("record", { found: true, key: "ti", symbol: "Ti", z: 22, shells: 2, c1: "#38bdf8", c2: "#818cf8", core: "#e0f2fe" });
        _fari_mr_118 = _fari_rec_120;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "kr")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_121 = _fariBrand("record", { found: true, key: "kr", symbol: "Kr", z: 36, shells: 2, c1: "#34d399", c2: "#c084fc", core: "#f0fdf4" });
        _fari_mr_118 = _fari_rec_121;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "ar")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_122 = _fariBrand("record", { found: true, key: "ar", symbol: "Ar", z: 18, shells: 2, c1: "#22d3ee", c2: "#38bdf8", core: "#cffafe" });
        _fari_mr_118 = _fari_rec_122;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "xe")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_123 = _fariBrand("record", { found: true, key: "xe", symbol: "Xe", z: 54, shells: 2, c1: "#60a5fa", c2: "#6366f1", core: "#dbeafe" });
        _fari_mr_118 = _fari_rec_123;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "c")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_124 = _fariBrand("record", { found: true, key: "c", symbol: "C", z: 6, shells: 1, c1: "#34d399", c2: "#10b981", core: "#d1fae5" });
        _fari_mr_118 = _fari_rec_124;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "b")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_125 = _fariBrand("record", { found: true, key: "b", symbol: "B", z: 5, shells: 1, c1: "#f59e0b", c2: "#fbbf24", core: "#fef3c7" });
        _fari_mr_118 = _fari_rec_125;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "si")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_126 = _fariBrand("record", { found: true, key: "si", symbol: "Si", z: 14, shells: 2, c1: "#2dd4bf", c2: "#14b8a6", core: "#ccfbf1" });
        _fari_mr_118 = _fari_rec_126;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "ga")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_127 = _fariBrand("record", { found: true, key: "ga", symbol: "Ga", z: 31, shells: 2, c1: "#f472b6", c2: "#ec4899", core: "#fce7f3" });
        _fari_mr_118 = _fari_rec_127;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "he")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_128 = _fariBrand("record", { found: true, key: "he", symbol: "He", z: 2, shells: 1, c1: "#fde047", c2: "#facc15", core: "#fef9c3" });
        _fari_mr_118 = _fari_rec_128;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "li")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_129 = _fariBrand("record", { found: true, key: "li", symbol: "Li", z: 3, shells: 1, c1: "#fb7185", c2: "#f43f5e", core: "#ffe4e6" });
        _fari_mr_118 = _fari_rec_129;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "h")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_130 = _fariBrand("record", { found: true, key: "h", symbol: "H", z: 1, shells: 1, c1: "#93c5fd", c2: "#60a5fa", core: "#eff6ff" });
        _fari_mr_118 = _fari_rec_130;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "ne")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_131 = _fariBrand("record", { found: true, key: "ne", symbol: "Ne", z: 10, shells: 2, c1: "#fb923c", c2: "#f97316", core: "#ffedd5" });
        _fari_mr_118 = _fari_rec_131;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "pro-next")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_132 = _fariBrand("record", { found: true, key: "pro-next", symbol: "Pr", z: 74, shells: 2, c1: "#818cf8", c2: "#a855f7", core: "#ede9fe" });
        _fari_mr_118 = _fari_rec_132;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "flash-next")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_133 = _fariBrand("record", { found: true, key: "flash-next", symbol: "Fl", z: 15, shells: 2, c1: "#38bdf8", c2: "#22d3ee", core: "#e0f2fe" });
        _fari_mr_118 = _fari_rec_133;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "flash-lite")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_134 = _fariBrand("record", { found: true, key: "flash-lite", symbol: "Lt", z: 3, shells: 1, c1: "#2dd4bf", c2: "#34d399", core: "#ccfbf1" });
        _fari_mr_118 = _fari_rec_134;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_117, "3p")) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_135 = _fariBrand("record", { found: true, key: "3p", symbol: "3P", z: 46, shells: 2, c1: "#f59e0b", c2: "#f97316", core: "#fef3c7" });
        _fari_mr_118 = _fari_rec_135;
      }
    }
  }
  if (!_fari_mmatched_119) {
    if (true) {
      if (true) {
        _fari_mmatched_119 = true;
        const _fari_rec_136 = _fariBrand("record", { found: false, key: "", symbol: "", z: 22, shells: 2, c1: "#38bdf8", c2: "#818cf8", core: "#e0f2fe" });
        _fari_mr_118 = _fari_rec_136;
      }
    }
  }
  if (!_fari_mmatched_119) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_118;
}

function compute_crown_counts_summary(total_tasks, done_tasks, active_agents, effective_pct) {
  total_tasks = _fariValidate(_FARI_SCH_4, total_tasks, "total_tasks");
  done_tasks = _fariValidate(_FARI_SCH_4, done_tasks, "done_tasks");
  active_agents = _fariValidate(_FARI_SCH_4, active_agents, "active_agents");
  effective_pct = _fariValidate(_FARI_SCH_4, effective_pct, "effective_pct");
  const _fari_op_137 = total_tasks;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_137, 0) > 0)) {
    const _fari_op_138 = done_tasks;
    let _fari_if_139;
    if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_138, 0) < 0)) {
      _fari_if_139 = 0;
    } else {
      _fari_if_139 = done_tasks;
    }
    const d0 = _fari_if_139;
    const _fari_op_140 = d0;
    let _fari_if_141;
    if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_140, total_tasks) > 0)) {
      _fari_if_141 = total_tasks;
    } else {
      _fari_if_141 = d0;
    }
    const done = _fari_if_141;
    const _fari_op_142 = total_tasks;
    const rem = _fariIntSub("Int32", _fari_op_142, done, "checked");
    const _fari_op_143 = active_agents;
    let _fari_if_144;
    if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_143, 0) > 0)) {
      const _fari_op_145 = rem;
      let _fari_if_146;
      if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_145, active_agents) < 0)) {
        _fari_if_146 = rem;
      } else {
        _fari_if_146 = active_agents;
      }
      _fari_if_144 = _fari_if_146;
    } else {
      _fari_if_144 = 0;
    }
    const act = _fari_if_144;
    const _fari_op_147 = done;
    const _fari_op_148 = act;
    const _fari_op_149 = total_tasks;
    const _fari_op_150 = _fariIntSub("Int32", _fari_op_149, done, "checked");
    const _fari_rec_151 = _fariBrand("record", { done: _fari_op_147, active: _fari_op_148, pending: _fariIntSub("Int32", _fari_op_150, act, "checked") });
    return _fari_rec_151;
  }
  const _fari_op_152 = effective_pct;
  let _fari_if_153;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_152, 0) < 0)) {
    _fari_if_153 = 0;
  } else {
    _fari_if_153 = effective_pct;
  }
  const p0 = _fari_if_153;
  const _fari_op_154 = p0;
  let _fari_if_155;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_154, 100) > 0)) {
    _fari_if_155 = 100;
  } else {
    _fari_if_155 = p0;
  }
  const pct = _fari_if_155;
  const _fari_op_156 = pct;
  const _fari_rec_157 = _fariBrand("record", { done: _fari_op_156, active: 0, pending: _fariIntSub("Int32", 100, pct, "checked") });
  return _fari_rec_157;
}

function measure_mini_dag_height(node_count, max_rows) {
  node_count = _fariValidate(_FARI_SCH_4, node_count, "node_count");
  max_rows = _fariValidate(_FARI_SCH_4, max_rows, "max_rows");
  const _fari_op_158 = node_count;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_158, 0) <= 0)) {
    return 52;
  }
  const _fari_op_159 = node_count;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_159, 24) > 0)) {
    return 106;
  }
  const _fari_op_160 = max_rows;
  let _fari_if_161;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_160, 1) > 0)) {
    _fari_if_161 = max_rows;
  } else {
    _fari_if_161 = 1;
  }
  const mr = _fari_if_161;
  const _fari_op_162 = mr;
  const _fari_op_163 = _fariIntAdd("Int32", 22, _fariIntMul("Int32", _fari_op_162, 44, "checked"), "checked");
  const _fari_op_164 = mr;
  const _fari_op_165 = _fariIntSub("Int32", _fari_op_164, 1, "checked");
  return _fariIntAdd("Int32", _fari_op_163, _fariIntMul("Int32", _fari_op_165, 10, "checked"), "checked");
}

function dock_chip_accent(typ) {
  typ = _fariValidate(_FARI_SCH_6, typ, "typ");
  const _fari_ms_166 = typ;
  let _fari_mr_167 = undefined;
  let _fari_mmatched_168 = false;
  if (!_fari_mmatched_168) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_166, "overflow")) {
      if (true) {
        _fari_mmatched_168 = true;
        _fari_mr_167 = "#a3afc7";
      }
    }
  }
  if (!_fari_mmatched_168) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_166, "overlap")) {
      if (true) {
        _fari_mmatched_168 = true;
        _fari_mr_167 = "#ff9c42";
      }
    }
  }
  if (!_fari_mmatched_168) {
    if (_fariEqTyped(_FARI_SCH_6, _fari_ms_166, "remote")) {
      if (true) {
        _fari_mmatched_168 = true;
        _fari_mr_167 = "#df95ff";
      }
    }
  }
  if (!_fari_mmatched_168) {
    if (true) {
      if (true) {
        _fari_mmatched_168 = true;
        _fari_mr_167 = "#7cc7ff";
      }
    }
  }
  if (!_fari_mmatched_168) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_167;
}

function compute_cross_link_style(kind_raw, has_focus, in_focus) {
  kind_raw = _fariValidate(_FARI_SCH_7, kind_raw, "kind_raw");
  has_focus = _fariValidate(_FARI_SCH_8, has_focus, "has_focus");
  in_focus = _fariValidate(_FARI_SCH_8, in_focus, "in_focus");
  const _fari_op_169 = kind_raw;
  let _fari_if_170;
  if (_fariEqTyped(_FARI_SCH_7, _fari_op_169, "overlap")) {
    _fari_if_170 = "overlap";
  } else {
    const _fari_op_171 = kind_raw;
    let _fari_if_172;
    if (_fariEqTyped(_FARI_SCH_7, _fari_op_171, "lineage")) {
      _fari_if_172 = "lineage";
    } else {
      _fari_if_172 = "bus";
    }
    _fari_if_170 = _fari_if_172;
  }
  const kind = _fari_if_170;
  const _fari_op_173 = kind;
  let _fari_if_174;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_173, "overlap")) {
    _fari_if_174 = "#ff9c42";
  } else {
    const _fari_op_175 = kind;
    let _fari_if_176;
    if (_fariEqTyped(_FARI_SCH_6, _fari_op_175, "lineage")) {
      _fari_if_176 = "#df95ff";
    } else {
      _fari_if_176 = "#7cc7ff";
    }
    _fari_if_174 = _fari_if_176;
  }
  const color = _fari_if_174;
  let _fari_and_177 = false;
  if (has_focus) {
    _fari_and_177 = Boolean((!(in_focus)));
  }
  const dimmed = _fari_and_177;
  let _fari_and_178 = false;
  if (has_focus) {
    _fari_and_178 = Boolean(in_focus);
  }
  const active = _fari_and_178;
  const _fari_op_179 = kind;
  const _fari_op_180 = color;
  let _fari_if_181;
  if (dimmed) {
    _fari_if_181 = _fariFloatGuard(0.12, "canonical", "reject");
  } else {
    _fari_if_181 = _fariFloatGuard(0.22, "canonical", "reject");
  }
  const _fari_op_182 = _fari_if_181;
  let _fari_if_183;
  if (active) {
    _fari_if_183 = _fariFloatGuard(7, "canonical", "reject");
  } else {
    _fari_if_183 = _fariFloatGuard(5, "canonical", "reject");
  }
  const _fari_op_184 = _fari_if_183;
  let _fari_if_185;
  if (dimmed) {
    _fari_if_185 = _fariFloatGuard(0.28, "canonical", "reject");
  } else {
    _fari_if_185 = _fariFloatGuard(0.92, "canonical", "reject");
  }
  const _fari_op_186 = _fari_if_185;
  let _fari_if_187;
  if (active) {
    _fari_if_187 = _fariFloatGuard(2.6, "canonical", "reject");
  } else {
    _fari_if_187 = _fariFloatGuard(2, "canonical", "reject");
  }
  const _fari_op_188 = _fari_if_187;
  const _fari_op_189 = kind;
  let _fari_if_190;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_189, "lineage")) {
    _fari_if_190 = "none";
  } else {
    _fari_if_190 = "8 6";
  }
  const _fari_op_191 = _fari_if_190;
  const _fari_op_192 = kind;
  const _fari_op_193 = _fariEqTyped(_FARI_SCH_6, _fari_op_192, "lineage");
  let _fari_if_194;
  if (dimmed) {
    _fari_if_194 = _fariFloatGuard(0.28, "canonical", "reject");
  } else {
    _fari_if_194 = _fariFloatGuard(0.78, "canonical", "reject");
  }
  const _fari_rec_195 = _fariBrand("record", { kind: _fari_op_179, color: _fari_op_180, halo_opacity: _fari_op_182, halo_width: _fari_op_184, flow_opacity: _fari_op_186, flow_width: _fari_op_188, dasharray: _fari_op_191, is_lineage: _fari_op_193, pill_stroke_opacity: _fari_if_194 });
  return _fari_rec_195;
}

function compute_portal_card_metrics(swarm_count, viewport_w, node_count, distinct_waves, mini_h) {
  swarm_count = _fariValidate(_FARI_SCH_4, swarm_count, "swarm_count");
  viewport_w = _fariValidate(_FARI_SCH_0, viewport_w, "viewport_w");
  node_count = _fariValidate(_FARI_SCH_4, node_count, "node_count");
  distinct_waves = _fariValidate(_FARI_SCH_4, distinct_waves, "distinct_waves");
  mini_h = _fariValidate(_FARI_SCH_4, mini_h, "mini_h");
  const _fari_op_196 = swarm_count;
  let _fari_and_197 = false;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_196, 1) > 0)) {
    const _fari_op_198 = viewport_w;
    _fari_and_197 = Boolean(_fariFloatRel(">=", _fari_op_198, _fariFloatGuard(820, "canonical", "reject"), "canonical"));
  }
  let _fari_if_199;
  if (_fari_and_197) {
    _fari_if_199 = 2;
  } else {
    _fari_if_199 = 1;
  }
  const cols = _fari_if_199;
  const _fari_op_200 = distinct_waves;
  let _fari_if_201;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_200, 1) > 0)) {
    _fari_if_201 = distinct_waves;
  } else {
    _fari_if_201 = 1;
  }
  const raw_w = _fari_if_201;
  const _fari_op_202 = node_count;
  let _fari_and_203 = false;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_202, 24) > 0)) {
    const _fari_op_204 = raw_w;
    _fari_and_203 = Boolean((_fariCmpTyped(_FARI_SCH_4, _fari_op_204, 4) > 0));
  }
  let _fari_if_205;
  if (_fari_and_203) {
    _fari_if_205 = 4;
  } else {
    _fari_if_205 = raw_w;
  }
  const eff_w = _fari_if_205;
  const _fari_op_206 = eff_w;
  const _fari_op_207 = _fariIntAdd("Int32", 36, _fariIntMul("Int32", _fari_op_206, 156, "checked"), "checked");
  const _fari_op_208 = eff_w;
  const _fari_op_209 = _fariIntSub("Int32", _fari_op_208, 1, "checked");
  const min_waves = _fariIntAdd("Int32", _fari_op_207, _fariIntMul("Int32", _fari_op_209, 24, "checked"), "checked");
  const _fari_op_210 = viewport_w;
  const _fari_op_211 = _fariFloatGuard((_fari_op_210) - (_fariFloatGuard(64, "canonical", "reject")), "canonical", "reject");
  const _fari_op_212 = _fariFloatGuard(460, "canonical", "reject");
  const _fari_call_213 = clamp_f64(_fari_op_211, _fari_op_212, _fariFloatGuard(740, "canonical", "reject"));
  const bw_raw = _fari_call_213;
  const _fari_op_214 = bw_raw;
  const bw_xp = _fariFloatGuard((_fari_op_214) + (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject");
  const bw_t = _fariCastNumeric(bw_xp, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_215 = _fariCastNumeric(bw_t, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  let _fari_if_216;
  if (_fariFloatRel(">", _fari_op_215, bw_xp, "canonical")) {
    const _fari_op_217 = bw_t;
    _fari_if_216 = _fariIntSub("Int32", _fari_op_217, 1, "checked");
  } else {
    _fari_if_216 = bw_t;
  }
  const bw_rnd = _fari_if_216;
  const _fari_op_218 = cols;
  let _fari_if_219;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_218, 1)) {
    _fari_if_219 = bw_rnd;
  } else {
    _fari_if_219 = 480;
  }
  const base_w = _fari_if_219;
  const _fari_op_220 = cols;
  const _fari_op_221 = base_w;
  const _fari_op_222 = base_w;
  let _fari_if_223;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_222, min_waves) > 0)) {
    _fari_if_223 = base_w;
  } else {
    _fari_if_223 = min_waves;
  }
  const _fari_op_224 = _fari_if_223;
  const _fari_rec_225 = _fariBrand("record", { cols: _fari_op_220, base_w: _fari_op_221, card_w: _fari_op_224, card_h: _fariIntAdd("Int32", 90, mini_h, "checked") });
  return _fari_rec_225;
}

function compute_metro_wave_off(distinct_count, raw_off) {
  distinct_count = _fariValidate(_FARI_SCH_4, distinct_count, "distinct_count");
  raw_off = _fariValidate(_FARI_SCH_4, raw_off, "raw_off");
  const _fari_op_226 = distinct_count;
  const mo0 = _fariIntSub("Int32", _fari_op_226, 32, "checked");
  const _fari_op_227 = mo0;
  let _fari_if_228;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_227, 0) > 0)) {
    _fari_if_228 = mo0;
  } else {
    _fari_if_228 = 0;
  }
  const max_off = _fari_if_228;
  const _fari_op_229 = raw_off;
  let _fari_if_230;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_229, 0) < 0)) {
    _fari_if_230 = 0;
  } else {
    const _fari_op_231 = raw_off;
    let _fari_if_232;
    if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_231, max_off) > 0)) {
      _fari_if_232 = max_off;
    } else {
      _fari_if_232 = raw_off;
    }
    _fari_if_230 = _fari_if_232;
  }
  return _fari_if_230;
}

function compute_metro_lane_height(max_in_wave) {
  max_in_wave = _fariValidate(_FARI_SCH_4, max_in_wave, "max_in_wave");
  const _fari_op_233 = max_in_wave;
  let _fari_if_234;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_233, 1) > 0)) {
    _fari_if_234 = max_in_wave;
  } else {
    _fari_if_234 = 1;
  }
  const m = _fari_if_234;
  const _fari_op_235 = m;
  const _fari_op_236 = _fariIntAdd("Int32", 28, _fariIntMul("Int32", _fari_op_235, 34, "checked"), "checked");
  const _fari_op_237 = m;
  const _fari_op_238 = _fariIntSub("Int32", _fari_op_237, 1, "checked");
  const h = _fariIntAdd("Int32", _fari_op_236, _fariIntMul("Int32", _fari_op_238, 8, "checked"), "checked");
  const _fari_op_239 = h;
  let _fari_if_240;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_239, 106) > 0)) {
    _fari_if_240 = h;
  } else {
    _fari_if_240 = 106;
  }
  return _fari_if_240;
}

function compute_canvas_portal_grid(swarm_count, viewport_w) {
  swarm_count = _fariValidate(_FARI_SCH_4, swarm_count, "swarm_count");
  viewport_w = _fariValidate(_FARI_SCH_0, viewport_w, "viewport_w");
  const _fari_op_241 = viewport_w;
  let _fari_if_242;
  if (_fariFloatRel(">=", _fari_op_241, _fariFloatGuard(1200, "canonical", "reject"), "canonical")) {
    _fari_if_242 = 3;
  } else {
    const _fari_op_243 = viewport_w;
    let _fari_if_244;
    if (_fariFloatRel(">=", _fari_op_243, _fariFloatGuard(780, "canonical", "reject"), "canonical")) {
      _fari_if_244 = 2;
    } else {
      _fari_if_244 = 1;
    }
    _fari_if_242 = _fari_if_244;
  }
  const cols = _fari_if_242;
  const _fari_op_245 = swarm_count;
  const _fari_op_246 = _fariIntAdd("Int32", _fari_op_245, cols, "checked");
  const _fari_op_247 = _fariIntSub("Int32", _fari_op_246, 1, "checked");
  const r0 = _fariIntDiv("Int32", _fari_op_247, cols, "checked");
  const _fari_op_248 = r0;
  let _fari_if_249;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_248, 1) > 0)) {
    _fari_if_249 = r0;
  } else {
    _fari_if_249 = 1;
  }
  const rows = _fari_if_249;
  const _fari_op_250 = cols;
  const _fari_op_251 = rows;
  const _fari_op_252 = cols;
  const _fari_op_253 = _fariIntAdd("Int32", 56, _fariIntMul("Int32", _fari_op_252, 320, "checked"), "checked");
  const _fari_op_254 = cols;
  const _fari_op_255 = _fariIntSub("Int32", _fari_op_254, 1, "checked");
  const _fari_op_256 = _fariIntAdd("Int32", _fari_op_253, _fariIntMul("Int32", _fari_op_255, 36, "checked"), "checked");
  const _fari_op_257 = rows;
  const _fari_op_258 = _fariIntAdd("Int32", 56, _fariIntMul("Int32", _fari_op_257, 104, "checked"), "checked");
  const _fari_op_259 = rows;
  const _fari_op_260 = _fariIntSub("Int32", _fari_op_259, 1, "checked");
  const _fari_rec_261 = _fariBrand("record", { cols: _fari_op_250, rows: _fari_op_251, width: _fari_op_256, height: _fariIntAdd("Int32", _fari_op_258, _fariIntMul("Int32", _fari_op_260, 28, "checked"), "checked") });
  return _fari_rec_261;
}

function compute_cross_link_arc_coords(is_metro, lane_slot, s_left, s_right, s_top, s_bot, s_cx, s_cy, d_left, d_right, d_top, d_bot, d_cx, d_cy, s_ry, d_ry) {
  is_metro = _fariValidate(_FARI_SCH_8, is_metro, "is_metro");
  lane_slot = _fariValidate(_FARI_SCH_4, lane_slot, "lane_slot");
  s_left = _fariValidate(_FARI_SCH_0, s_left, "s_left");
  s_right = _fariValidate(_FARI_SCH_0, s_right, "s_right");
  s_top = _fariValidate(_FARI_SCH_0, s_top, "s_top");
  s_bot = _fariValidate(_FARI_SCH_0, s_bot, "s_bot");
  s_cx = _fariValidate(_FARI_SCH_0, s_cx, "s_cx");
  s_cy = _fariValidate(_FARI_SCH_0, s_cy, "s_cy");
  d_left = _fariValidate(_FARI_SCH_0, d_left, "d_left");
  d_right = _fariValidate(_FARI_SCH_0, d_right, "d_right");
  d_top = _fariValidate(_FARI_SCH_0, d_top, "d_top");
  d_bot = _fariValidate(_FARI_SCH_0, d_bot, "d_bot");
  d_cx = _fariValidate(_FARI_SCH_0, d_cx, "d_cx");
  d_cy = _fariValidate(_FARI_SCH_0, d_cy, "d_cy");
  s_ry = _fariValidate(_FARI_SCH_0, s_ry, "s_ry");
  d_ry = _fariValidate(_FARI_SCH_0, d_ry, "d_ry");
  if (is_metro) {
    const _fari_op_262 = lane_slot;
    const _fari_op_263 = _fariIntMod("Int32", _fari_op_262, 5, "checked");
    const bow = _fariCastNumeric(_fariIntAdd("Int32", 46, _fariIntMul("Int32", _fari_op_263, 28, "checked"), "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
    const _fari_op_264 = s_right;
    let _fari_if_265;
    if (_fariFloatRel(">", _fari_op_264, d_right, "canonical")) {
      _fari_if_265 = s_right;
    } else {
      _fari_if_265 = d_right;
    }
    const _fari_op_266 = _fari_if_265;
    const max_x = _fariFloatGuard((_fari_op_266) + (bow), "canonical", "reject");
    const x1 = s_right;
    const y1 = s_ry;
    const x2 = d_right;
    const y2 = d_ry;
    const _fari_op_267 = x1;
    const _fari_op_268 = y1;
    const _fari_op_269 = x2;
    const _fari_op_270 = y2;
    const _fari_op_271 = max_x;
    const _fari_op_272 = y1;
    const _fari_op_273 = max_x;
    const _fari_op_274 = y2;
    const _fari_op_275 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_op_276 = _fariFloatGuard((_fari_op_275) * (x1), "canonical", "reject");
    const _fari_op_277 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_278 = _fariFloatGuard((_fari_op_276) + (_fariFloatGuard((_fari_op_277) * (max_x), "canonical", "reject")), "canonical", "reject");
    const _fari_op_279 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_280 = _fariFloatGuard((_fari_op_278) + (_fariFloatGuard((_fari_op_279) * (max_x), "canonical", "reject")), "canonical", "reject");
    const _fari_op_281 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_op_282 = _fariFloatGuard((_fari_op_280) + (_fariFloatGuard((_fari_op_281) * (x2), "canonical", "reject")), "canonical", "reject");
    const _fari_op_283 = y1;
    const _fari_op_284 = _fariFloatGuard((_fari_op_283) + (y2), "canonical", "reject");
    const _fari_rec_285 = _fariBrand("record", { x1: _fari_op_267, y1: _fari_op_268, x2: _fari_op_269, y2: _fari_op_270, cx1: _fari_op_271, cy1: _fari_op_272, cx2: _fari_op_273, cy2: _fari_op_274, mid_x: _fari_op_282, mid_y: _fariFloatDiv(_fari_op_284, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject") });
    return _fari_rec_285;
  }
  const _fari_op_286 = d_cx;
  const dx = _fariFloatGuard((_fari_op_286) - (s_cx), "canonical", "reject");
  const _fari_op_287 = d_cy;
  const dy = _fariFloatGuard((_fari_op_287) - (s_cy), "canonical", "reject");
  const _fari_op_288 = dx;
  let _fari_if_289;
  if (_fariFloatRel("<", _fari_op_288, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_289 = _fariFloatGuard(-(dx), "canonical", "reject");
  } else {
    _fari_if_289 = dx;
  }
  const abs_dx = _fari_if_289;
  const _fari_op_290 = dy;
  let _fari_if_291;
  if (_fariFloatRel("<", _fari_op_290, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_291 = _fariFloatGuard(-(dy), "canonical", "reject");
  } else {
    _fari_if_291 = dy;
  }
  const abs_dy = _fari_if_291;
  const _fari_op_292 = lane_slot;
  const _fari_op_293 = _fariIntMod("Int32", _fari_op_292, 2, "checked");
  let _fari_if_294;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_293, 0)) {
    _fari_if_294 = _fariFloatGuard(1, "canonical", "reject");
  } else {
    _fari_if_294 = _fariFloatGuard(-(_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
  }
  const sign = _fari_if_294;
  const _fari_op_295 = lane_slot;
  const half_slot = _fariCastNumeric(_fariIntDiv("Int32", _fari_op_295, 2, "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_296 = abs_dx;
  if (_fariFloatRel(">=", _fari_op_296, abs_dy, "canonical")) {
    const _fari_op_297 = dx;
    let _fari_if_298;
    if (_fariFloatRel(">=", _fari_op_297, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_298 = s_right;
    } else {
      _fari_if_298 = s_left;
    }
    const x1_2 = _fari_if_298;
    const y1_2 = s_cy;
    const _fari_op_299 = dx;
    let _fari_if_300;
    if (_fariFloatRel(">=", _fari_op_299, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_300 = d_left;
    } else {
      _fari_if_300 = d_right;
    }
    const x2_2 = _fari_if_300;
    const y2_2 = d_cy;
    const _fari_op_301 = sign;
    const _fari_op_302 = _fariFloatGuard(18, "canonical", "reject");
    const _fari_op_303 = half_slot;
    const spread = _fariFloatGuard((_fari_op_301) * (_fariFloatGuard((_fari_op_302) + (_fariFloatGuard((_fari_op_303) * (_fariFloatGuard(14, "canonical", "reject")), "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    const _fari_op_304 = x1_2;
    const _fari_op_305 = _fariFloatGuard((_fari_op_304) + (x2_2), "canonical", "reject");
    const mx = _fariFloatDiv(_fari_op_305, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
    const _fari_op_306 = y1_2;
    const cy1 = _fariFloatGuard((_fari_op_306) + (spread), "canonical", "reject");
    const _fari_op_307 = y2_2;
    const cy2 = _fariFloatGuard((_fari_op_307) + (spread), "canonical", "reject");
    const _fari_op_308 = x1_2;
    const _fari_op_309 = y1_2;
    const _fari_op_310 = x2_2;
    const _fari_op_311 = y2_2;
    const _fari_op_312 = mx;
    const _fari_op_313 = cy1;
    const _fari_op_314 = mx;
    const _fari_op_315 = cy2;
    const _fari_op_316 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_op_317 = _fariFloatGuard((_fari_op_316) * (x1_2), "canonical", "reject");
    const _fari_op_318 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_319 = _fariFloatGuard((_fari_op_317) + (_fariFloatGuard((_fari_op_318) * (mx), "canonical", "reject")), "canonical", "reject");
    const _fari_op_320 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_321 = _fariFloatGuard((_fari_op_319) + (_fariFloatGuard((_fari_op_320) * (mx), "canonical", "reject")), "canonical", "reject");
    const _fari_op_322 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_op_323 = _fariFloatGuard((_fari_op_321) + (_fariFloatGuard((_fari_op_322) * (x2_2), "canonical", "reject")), "canonical", "reject");
    const _fari_op_324 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_op_325 = _fariFloatGuard((_fari_op_324) * (y1_2), "canonical", "reject");
    const _fari_op_326 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_327 = _fariFloatGuard((_fari_op_325) + (_fariFloatGuard((_fari_op_326) * (cy1), "canonical", "reject")), "canonical", "reject");
    const _fari_op_328 = _fariFloatGuard(0.375, "canonical", "reject");
    const _fari_op_329 = _fariFloatGuard((_fari_op_327) + (_fariFloatGuard((_fari_op_328) * (cy2), "canonical", "reject")), "canonical", "reject");
    const _fari_op_330 = _fariFloatGuard(0.125, "canonical", "reject");
    const _fari_rec_331 = _fariBrand("record", { x1: _fari_op_308, y1: _fari_op_309, x2: _fari_op_310, y2: _fari_op_311, cx1: _fari_op_312, cy1: _fari_op_313, cx2: _fari_op_314, cy2: _fari_op_315, mid_x: _fari_op_323, mid_y: _fariFloatGuard((_fari_op_329) + (_fariFloatGuard((_fari_op_330) * (y2_2), "canonical", "reject")), "canonical", "reject") });
    return _fari_rec_331;
  }
  const x1_3 = s_cx;
  const _fari_op_332 = dy;
  let _fari_if_333;
  if (_fariFloatRel(">=", _fari_op_332, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_333 = s_bot;
  } else {
    _fari_if_333 = s_top;
  }
  const y1_3 = _fari_if_333;
  const x2_3 = d_cx;
  const _fari_op_334 = dy;
  let _fari_if_335;
  if (_fariFloatRel(">=", _fari_op_334, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_335 = d_top;
  } else {
    _fari_if_335 = d_bot;
  }
  const y2_3 = _fari_if_335;
  const _fari_op_336 = sign;
  const _fari_op_337 = _fariFloatGuard(24, "canonical", "reject");
  const _fari_op_338 = half_slot;
  const spread_2 = _fariFloatGuard((_fari_op_336) * (_fariFloatGuard((_fari_op_337) + (_fariFloatGuard((_fari_op_338) * (_fariFloatGuard(16, "canonical", "reject")), "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_339 = y1_3;
  const _fari_op_340 = _fariFloatGuard((_fari_op_339) + (y2_3), "canonical", "reject");
  const my = _fariFloatDiv(_fari_op_340, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
  const _fari_op_341 = x1_3;
  const cx1 = _fariFloatGuard((_fari_op_341) + (spread_2), "canonical", "reject");
  const _fari_op_342 = x2_3;
  const cx2 = _fariFloatGuard((_fari_op_342) + (spread_2), "canonical", "reject");
  const _fari_op_343 = x1_3;
  const _fari_op_344 = y1_3;
  const _fari_op_345 = x2_3;
  const _fari_op_346 = y2_3;
  const _fari_op_347 = cx1;
  const _fari_op_348 = my;
  const _fari_op_349 = cx2;
  const _fari_op_350 = my;
  const _fari_op_351 = _fariFloatGuard(0.125, "canonical", "reject");
  const _fari_op_352 = _fariFloatGuard((_fari_op_351) * (x1_3), "canonical", "reject");
  const _fari_op_353 = _fariFloatGuard(0.375, "canonical", "reject");
  const _fari_op_354 = _fariFloatGuard((_fari_op_352) + (_fariFloatGuard((_fari_op_353) * (cx1), "canonical", "reject")), "canonical", "reject");
  const _fari_op_355 = _fariFloatGuard(0.375, "canonical", "reject");
  const _fari_op_356 = _fariFloatGuard((_fari_op_354) + (_fariFloatGuard((_fari_op_355) * (cx2), "canonical", "reject")), "canonical", "reject");
  const _fari_op_357 = _fariFloatGuard(0.125, "canonical", "reject");
  const _fari_op_358 = _fariFloatGuard((_fari_op_356) + (_fariFloatGuard((_fari_op_357) * (x2_3), "canonical", "reject")), "canonical", "reject");
  const _fari_op_359 = _fariFloatGuard(0.125, "canonical", "reject");
  const _fari_op_360 = _fariFloatGuard((_fari_op_359) * (y1_3), "canonical", "reject");
  const _fari_op_361 = _fariFloatGuard(0.375, "canonical", "reject");
  const _fari_op_362 = _fariFloatGuard((_fari_op_360) + (_fariFloatGuard((_fari_op_361) * (my), "canonical", "reject")), "canonical", "reject");
  const _fari_op_363 = _fariFloatGuard(0.375, "canonical", "reject");
  const _fari_op_364 = _fariFloatGuard((_fari_op_362) + (_fariFloatGuard((_fari_op_363) * (my), "canonical", "reject")), "canonical", "reject");
  const _fari_op_365 = _fariFloatGuard(0.125, "canonical", "reject");
  const _fari_rec_366 = _fariBrand("record", { x1: _fari_op_343, y1: _fari_op_344, x2: _fari_op_345, y2: _fari_op_346, cx1: _fari_op_347, cy1: _fari_op_348, cx2: _fari_op_349, cy2: _fari_op_350, mid_x: _fari_op_358, mid_y: _fariFloatGuard((_fari_op_364) + (_fariFloatGuard((_fari_op_365) * (y2_3), "canonical", "reject")), "canonical", "reject") });
  return _fari_rec_366;
}

function compute_portal_text_metrics(w) {
  w = _fariValidate(_FARI_SCH_0, w, "w");
  const _fari_op_367 = w;
  const _fari_op_368 = _fariFloatGuard((_fari_op_367) - (_fariFloatGuard(178, "canonical", "reject")), "canonical", "reject");
  const t_raw = _fariCastNumeric(_fariFloatDiv(_fari_op_368, _fariFloatGuard(8.2, "canonical", "reject"), "canonical", "reject"), "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_369 = _fariCastNumeric(t_raw, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_370 = w;
  const _fari_op_371 = _fariFloatGuard((_fari_op_370) - (_fariFloatGuard(178, "canonical", "reject")), "canonical", "reject");
  let _fari_if_372;
  if (_fariFloatRel(">", _fari_op_369, _fariFloatDiv(_fari_op_371, _fariFloatGuard(8.2, "canonical", "reject"), "canonical", "reject"), "canonical")) {
    const _fari_op_373 = t_raw;
    _fari_if_372 = _fariIntSub("Int32", _fari_op_373, 1, "checked");
  } else {
    _fari_if_372 = t_raw;
  }
  const t0 = _fari_if_372;
  const _fari_op_374 = w;
  const _fari_op_375 = _fariFloatGuard((_fari_op_374) - (_fariFloatGuard(176, "canonical", "reject")), "canonical", "reject");
  const m_raw = _fariCastNumeric(_fariFloatDiv(_fari_op_375, _fariFloatGuard(6.8, "canonical", "reject"), "canonical", "reject"), "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_376 = _fariCastNumeric(m_raw, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_377 = w;
  const _fari_op_378 = _fariFloatGuard((_fari_op_377) - (_fariFloatGuard(176, "canonical", "reject")), "canonical", "reject");
  let _fari_if_379;
  if (_fariFloatRel(">", _fari_op_376, _fariFloatDiv(_fari_op_378, _fariFloatGuard(6.8, "canonical", "reject"), "canonical", "reject"), "canonical")) {
    const _fari_op_380 = m_raw;
    _fari_if_379 = _fariIntSub("Int32", _fari_op_380, 1, "checked");
  } else {
    _fari_if_379 = m_raw;
  }
  const m0 = _fari_if_379;
  const _fari_op_381 = t0;
  let _fari_if_382;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_381, 16) > 0)) {
    _fari_if_382 = t0;
  } else {
    _fari_if_382 = 16;
  }
  const _fari_op_383 = _fari_if_382;
  const _fari_op_384 = m0;
  let _fari_if_385;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_384, 24) > 0)) {
    _fari_if_385 = m0;
  } else {
    _fari_if_385 = 24;
  }
  const _fari_rec_386 = _fariBrand("record", { title_limit: _fari_op_383, meta_limit: _fari_if_385 });
  return _fari_rec_386;
}

function compute_fit_view(cw_in, ch_in, rw, rh) {
  cw_in = _fariValidate(_FARI_SCH_0, cw_in, "cw_in");
  ch_in = _fariValidate(_FARI_SCH_0, ch_in, "ch_in");
  rw = _fariValidate(_FARI_SCH_0, rw, "rw");
  rh = _fariValidate(_FARI_SCH_0, rh, "rh");
  const _fari_op_387 = cw_in;
  let _fari_if_388;
  if (_fariFloatRel(">", _fari_op_387, _fariFloatGuard(320, "canonical", "reject"), "canonical")) {
    _fari_if_388 = cw_in;
  } else {
    _fari_if_388 = _fariFloatGuard(320, "canonical", "reject");
  }
  const cw = _fari_if_388;
  const _fari_op_389 = ch_in;
  let _fari_if_390;
  if (_fariFloatRel(">", _fari_op_389, _fariFloatGuard(200, "canonical", "reject"), "canonical")) {
    _fari_if_390 = ch_in;
  } else {
    _fari_if_390 = _fariFloatGuard(200, "canonical", "reject");
  }
  const ch = _fari_if_390;
  const _fari_op_391 = rw;
  const _fari_op_392 = _fariFloatGuard((_fari_op_391) - (_fariFloatGuard(36, "canonical", "reject")), "canonical", "reject");
  let _fari_if_393;
  if (_fariFloatRel(">", _fari_op_392, _fariFloatGuard(240, "canonical", "reject"), "canonical")) {
    const _fari_op_394 = rw;
    _fari_if_393 = _fariFloatGuard((_fari_op_394) - (_fariFloatGuard(36, "canonical", "reject")), "canonical", "reject");
  } else {
    _fari_if_393 = _fariFloatGuard(240, "canonical", "reject");
  }
  const avail_w = _fari_if_393;
  const _fari_op_395 = rh;
  const _fari_op_396 = _fariFloatGuard((_fari_op_395) - (_fariFloatGuard(84, "canonical", "reject")), "canonical", "reject");
  let _fari_if_397;
  if (_fariFloatRel(">", _fari_op_396, _fariFloatGuard(180, "canonical", "reject"), "canonical")) {
    const _fari_op_398 = rh;
    _fari_if_397 = _fariFloatGuard((_fari_op_398) - (_fariFloatGuard(84, "canonical", "reject")), "canonical", "reject");
  } else {
    _fari_if_397 = _fariFloatGuard(180, "canonical", "reject");
  }
  const avail_h = _fari_if_397;
  const _fari_op_399 = avail_w;
  const r_w = _fariFloatDiv(_fari_op_399, cw, "canonical", "reject");
  const _fari_op_400 = avail_h;
  const r_h = _fariFloatDiv(_fari_op_400, ch, "canonical", "reject");
  const _fari_op_401 = r_w;
  let _fari_if_402;
  if (_fariFloatRel("<", _fari_op_401, r_h, "canonical")) {
    _fari_if_402 = r_w;
  } else {
    _fari_if_402 = r_h;
  }
  const _fari_op_403 = _fari_if_402;
  const _fari_op_404 = _fariFloatGuard(0.35, "canonical", "reject");
  const _fari_call_405 = clamp_f64(_fari_op_403, _fari_op_404, _fariFloatGuard(1.15, "canonical", "reject"));
  const fit_scale = _fari_call_405;
  const _fari_op_406 = rw;
  const _fari_op_407 = cw;
  const _fari_op_408 = _fariFloatGuard((_fari_op_406) - (_fariFloatGuard((_fari_op_407) * (fit_scale), "canonical", "reject")), "canonical", "reject");
  const tx = _fariFloatDiv(_fari_op_408, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
  const _fari_op_409 = rh;
  const _fari_op_410 = _fariFloatGuard((_fari_op_409) - (_fariFloatGuard(54, "canonical", "reject")), "canonical", "reject");
  const _fari_op_411 = ch;
  const _fari_op_412 = _fariFloatGuard((_fari_op_410) - (_fariFloatGuard((_fari_op_411) * (fit_scale), "canonical", "reject")), "canonical", "reject");
  const ty_raw = _fariFloatDiv(_fari_op_412, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject");
  const _fari_op_413 = fit_scale;
  const _fari_op_414 = tx;
  const _fari_op_415 = ty_raw;
  let _fari_if_416;
  if (_fariFloatRel(">", _fari_op_415, _fariFloatGuard(14, "canonical", "reject"), "canonical")) {
    _fari_if_416 = ty_raw;
  } else {
    _fari_if_416 = _fariFloatGuard(14, "canonical", "reject");
  }
  const _fari_rec_417 = _fariBrand("record", { fit_scale: _fari_op_413, tx: _fari_op_414, ty: _fari_if_416 });
  return _fari_rec_417;
}

globalScope["__nectereWorkspaceGraphPolicy"] = Object.freeze({
  FariRuntimeError,
  clamp_f64,
  resolve_ws_status_style,
  infer_model_element_key,
  fallback_element_by_hash,
  fallback_plasma_spec,
  compute_crown_counts_summary,
  measure_mini_dag_height,
  dock_chip_accent,
  compute_cross_link_style,
  compute_portal_card_metrics,
  compute_metro_wave_off,
  compute_metro_lane_height,
  compute_canvas_portal_grid,
  compute_cross_link_arc_coords,
  compute_portal_text_metrics,
  compute_fit_view,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

/* 06_workspace_graph.js — Dual-layout Workspace Constellation Graph (Portals + Metro Matrix) */
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const P = root.__nectereWorkspaceGraphPolicy;
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const safeNum = (val, fallback = 0) => (Number.isFinite(Number(val)) ? Number(val) : fallback);
  const clamp = (val, lo, hi) => P.clamp_f64(safeNum(val, lo), lo, hi);

  function trimText(value, maxChars) {
    const clean = String(value ?? '').replace(/\s+/g, ' ').trim();
    if (!clean) return '';
    if (maxChars > 0 && clean.length > maxChars) {
      return N.fmt?.trim ? N.fmt.trim(clean, maxChars) : (clean.slice(0, Math.max(1, maxChars - 1)) + '…');
    }
    return clean;
  }

  function formatTok(tokens) {
    const n = Math.max(0, Math.round(safeNum(tokens, 0)));
    if (N.fmt?.formatTokens) return N.fmt.formatTokens(n);
    if (n >= 1000000) return `${(n / 1000000).toFixed(1)}M`;
    if (n >= 1000) return `${(n / 1000).toFixed(1)}k`;
    return String(n);
  }

  function formatPct(pct) {
    return `${clamp(Math.round(safeNum(pct, 0)), 0, 100)}%`;
  }

  function svgNode(tag, attrs, text) {
    if (N.dom?.svgEl) return N.dom.svgEl(tag, attrs, text);
    const el = root.document.createElementNS(SVG_NS, tag);
    if (attrs && typeof attrs === 'object') {
      for (const [k, v] of Object.entries(attrs)) {
        if (v !== undefined && v !== null && v !== false) {
          el.setAttribute(k, v === true ? '' : String(v));
        }
      }
    }
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  function htmlNode(tag, attrs, text) {
    const el = root.document.createElement(tag);
    if (attrs && typeof attrs === 'object') {
      for (const [k, v] of Object.entries(attrs)) {
        if (v !== undefined && v !== null && v !== false) {
          el.setAttribute(k, v === true ? '' : String(v));
        }
      }
    }
    if (text !== undefined && text !== null) el.textContent = String(text);
    return el;
  }

  function clearChildren(el) {
    if (!el) return;
    if (typeof el.removeChild === 'function') {
      while (el.firstChild) el.removeChild(el.firstChild);
    }
    el.innerHTML = '';
  }

  const cu = (s, n) => (N.fmt?._clampUtf8 ? N.fmt._clampUtf8(String(s ?? ''), n) : String(s ?? '').slice(0, n));

  function resolveStatusStyle(rawStatus) {
    const taskObj = (rawStatus && typeof rawStatus === 'object') ? rawStatus : { status: String(rawStatus || '') };
    const bucket = N.fmt?.taskBucket ? N.fmt.taskBucket(taskObj) : '';
    const rawLower = String(taskObj.status || '').trim().toLowerCase();
    const st = (bucket && bucket !== 'pending') ? bucket : rawLower;
    const s = P.resolve_ws_status_style(cu(st, 64));
    return s.label ? s : { ...s, label: N.fmt?.formatStatusLabel ? N.fmt.formatStatusLabel(st) : 'Skipped' };
  }

  function resolveSwarmElement(swarm) {
    const liveTable = N.fmt?.ELEMENT_PLASMA;
    let key = String(swarm?.element_key || '').trim().toLowerCase();
    const hasSpec = (k) => Boolean(k && ((liveTable && liveTable[k]) || P.fallback_plasma_spec(cu(k, 16)).found));
    if (key && !hasSpec(key) && N.fmt?.ELEMENT_MODEL_MAP?.[key]?.key) key = N.fmt.ELEMENT_MODEL_MAP[key].key;
    if (!hasSpec(key)) {
      const model = String(swarm?.dominant_model || '').trim().toLowerCase();
      if (model && N.fmt?.resolveModelBadge) {
        const res = N.fmt.resolveModelBadge(model, null, 'elements');
        const rk = (res?.key === 'flash-next' && res?.tone === 'lite') ? 'flash-lite' : (res?.element || res?.key || '');
        const ek = String(rk).trim().toLowerCase();
        if (hasSpec(ek)) key = ek;
      }
      if (!hasSpec(key) && model) key = P.infer_model_element_key(cu(model, 128)) || key;
    }
    if (!hasSpec(key)) key = P.fallback_element_by_hash(cu(swarm?.swarm_id || swarm?.title || 'swarm', 512));
    const fb = P.fallback_plasma_spec(cu(key, 16));
    const spec = liveTable?.[key];
    const rc = Array.isArray(spec?.colors) ? spec.colors : null;
    const badgeInfo = N.fmt?.ELEMENT_MODEL_MAP?.[key];
    return {
      key,
      symbol: badgeInfo?.symbol || fb.symbol || trimText(key.slice(0, 2), 2).toUpperCase() || 'Ti',
      z: safeNum(spec?.z, fb.z),
      shells: Array.isArray(spec?.shells) ? clamp(spec.shells.length, 1, 3) : fb.shells,
      colors: [rc?.[0] || fb.c1, rc?.[1] || rc?.[0] || fb.c2, rc?.[2] || fb.core],
    };
  }

  function buildOrbGroup(cx, cy, radius, elem) {
    const g = svgNode('g', { class: 'ws-el-orb', 'data-ws-element': elem.key });
    g.appendChild(svgNode('circle', {
      cx,
      cy,
      r: radius + 4,
      fill: elem.colors[0],
      'fill-opacity': 0.16,
      stroke: elem.colors[1],
      'stroke-opacity': 0.38,
      'stroke-width': 1,
    }));
    const rx = (radius + 1.5).toFixed(1);
    const ry = Math.max(5, radius * 0.48).toFixed(1);
    g.appendChild(svgNode('ellipse', {
      cx,
      cy,
      rx,
      ry,
      fill: 'none',
      stroke: elem.colors[0],
      'stroke-opacity': 0.55,
      'stroke-width': 1.2,
      transform: `rotate(-28 ${cx} ${cy})`,
    }));
    if (elem.shells > 1) {
      g.appendChild(svgNode('ellipse', {
        cx,
        cy,
        rx,
        ry,
        fill: 'none',
        stroke: elem.colors[1],
        'stroke-opacity': 0.45,
        'stroke-width': 1,
        transform: `rotate(32 ${cx} ${cy})`,
      }));
    }
    g.appendChild(svgNode('circle', {
      cx,
      cy,
      r: Math.max(10, radius - 4),
      fill: elem.colors[0],
      'fill-opacity': 0.28,
      stroke: elem.colors[2],
      'stroke-opacity': 0.85,
      'stroke-width': 1.4,
    }));
    g.appendChild(svgNode('text', {
      x: cx,
      y: cy + 4,
      'text-anchor': 'middle',
      fill: elem.colors[2],
      'font-size': 12,
      'font-weight': 700,
    }, elem.symbol));
    return g;
  }

  function buildDiveButton(x, y, swarmId) {
    const btn = svgNode('g', {
      class: 'ws-dive-btn',
      'data-ws-dive-swarm': swarmId,
      role: 'button',
      tabindex: '0',
      'aria-label': `Open swarm ${swarmId}`,
    });
    btn.appendChild(svgNode('rect', {
      x,
      y,
      width: 78,
      height: 28,
      rx: 14,
      class: 'ws-dive-btn-bg',
    }));
    btn.appendChild(svgNode('text', {
      x: x + 39,
      y: y + 18,
      'text-anchor': 'middle',
      class: 'ws-dive-btn-label',
      'font-size': 12,
      'font-weight': 600,
    }, 'Open ↗'));
    return btn;
  }

  const CROWN_ORDER = [
    { key: 'done', color: '#42ffc0' },
    { key: 'active', color: '#c097ff' },
    { key: 'recovering', color: '#31f6e1' },
    { key: 'review', color: '#ffcf4b' },
    { key: 'needs_input', color: '#ff9551' },
    { key: 'waiting', color: '#a3afc7' },
    { key: 'waiting_hold', color: '#aab8d6' },
    { key: 'blocked', color: '#ff9c42' },
    { key: 'failed', color: '#ff536d' },
    { key: 'pending', color: 'rgba(148, 163, 184, 0.34)' },
  ];

  function computeCrownCounts(swarm) {
    const nodes = swarm.nodes || [];
    const counts = { done: 0, active: 0, recovering: 0, review: 0, needs_input: 0, waiting: 0, waiting_hold: 0, blocked: 0, failed: 0, pending: 0 };
    if (nodes.length > 0) {
      for (const n of nodes) {
        const st = resolveStatusStyle(n.status).key;
        counts[st] = (counts[st] || 0) + 1;
      }
    } else {
      const s = P.compute_crown_counts_summary(swarm.total_tasks | 0, safeNum(swarm.done_tasks) | 0, safeNum(swarm.active_agents) | 0, safeNum(swarm.effective_pct) | 0);
      Object.assign(counts, s);
    }
    return counts;
  }

  function renderCrownSlices(segWrap, x, y, width, height, swarm) {
    const counts = computeCrownCounts(swarm);
    const total = counts.done + counts.active + counts.recovering + counts.review + counts.needs_input + counts.waiting + counts.waiting_hold + counts.blocked + counts.failed + counts.pending;
    clearChildren(segWrap);
    if (total <= 0) return;
    let cursor = x;
    const gap = 1.5;
    const activeSlices = CROWN_ORDER.filter((o) => counts[o.key] > 0);
    activeSlices.forEach((slice, idx) => {
      const ratio = counts[slice.key] / total;
      const isLast = idx === activeSlices.length - 1;
      const rawW = ratio * width;
      const segW = Math.max(2, isLast ? (x + width - cursor) : (rawW - (activeSlices.length > 1 ? gap : 0)));
      segWrap.appendChild(svgNode('rect', {
        x: cursor.toFixed(1),
        y,
        width: Math.max(1, segW).toFixed(1),
        height,
        fill: slice.color,
      }));
      cursor += rawW;
    });
  }

  function buildProgressCrown(x, y, width, height, swarm, clipId) {
    const g = svgNode('g', { class: 'ws-portal-crown' });
    g.appendChild(svgNode('rect', {
      x,
      y,
      width,
      height,
      rx: Math.max(2, height / 2),
      fill: 'rgba(148, 163, 184, 0.16)',
    }));
    const defs = svgNode('defs');
    const cp = svgNode('clipPath', { id: clipId });
    cp.appendChild(svgNode('rect', { x, y, width, height, rx: Math.max(2, height / 2) }));
    defs.appendChild(cp);
    g.appendChild(defs);

    const segWrap = svgNode('g', { 'clip-path': `url(#${clipId})` });
    renderCrownSlices(segWrap, x, y, width, height, swarm);
    g.appendChild(segWrap);
    g._wsCrownMeta = { segWrap, x, y, width, height, sig: '' };
    return g;
  }

  function updateProgressCrown(g, swarm) {
    const m = g?._wsCrownMeta;
    if (!m || !swarm) return;
    renderCrownSlices(m.segWrap, m.x, m.y, m.width, m.height, swarm);
  }

  function normalizeWorkspaceGraph(raw) {
    const src = (raw && typeof raw === 'object') ? raw : {};
    const wsKey = String(src.ws_key || src.wsKey || '').trim();
    const fallbackName = wsKey && N.fmt?.shortWorkspaceName ? N.fmt.shortWorkspaceName(wsKey) : wsKey;
    const repoName = String(src.repo_name || src.repoName || fallbackName || 'Workspace').trim();

    const rawSwarms = Array.isArray(src.swarms) ? src.swarms : [];
    const swarms = [];
    for (const s of rawSwarms) {
      if (!s || !s.swarm_id) continue;
      const nodes = (Array.isArray(s.nodes) ? s.nodes : [])
        .filter((n) => n && n.name)
        .map((n) => ({
          name: String(n.name),
          label: String(n.label || n.name),
          status: String(n.status || 'pending'),
          assignee: String(n.assignee || ''),
          host: String(n.host || ''),
          wave: Math.max(0, Math.round(safeNum(n.wave, 0))),
          depends_on: Array.isArray(n.depends_on) ? n.depends_on.map(String).filter(Boolean) : [],
          generation: Math.max(0, Math.round(safeNum(n.generation, 0))),
          owned_paths: Array.isArray(n.owned_paths) ? n.owned_paths.map(String).filter(Boolean) : [],
        }));

      const edgeSet = new Set();
      const edges = [];
      for (const e of (Array.isArray(s.edges) ? s.edges : [])) {
        if (!e || !e.from || !e.to) continue;
        const key = `${e.from}->${e.to}`;
        if (!edgeSet.has(key)) {
          edgeSet.add(key);
          edges.push({ from: String(e.from), to: String(e.to) });
        }
      }
      for (const n of nodes) {
        for (const dep of n.depends_on) {
          const key = `${dep}->${n.name}`;
          if (!edgeSet.has(key)) {
            edgeSet.add(key);
            edges.push({ from: dep, to: n.name });
          }
        }
      }

      const normSwarm = {
        swarm_id: String(s.swarm_id),
        parent_swarm_id: String(s.parent_swarm_id || ''),
        title: String(s.title || s.swarm_id),
        goal: String(s.goal || ''),
        status: String(s.status || 'active'),
        branch: String(s.branch || ''),
        isolated_worktree: Boolean(s.isolated_worktree),
        active_agents: Math.max(0, Math.round(safeNum(s.active_agents, 0))),
        total_agents: Math.max(0, Math.round(safeNum(s.total_agents, 0))),
        effective_pct: clamp(Math.round(safeNum(s.effective_pct, 0)), 0, 100),
        done_tasks: Math.max(0, Math.round(safeNum(s.done_tasks, 0))),
        total_tasks: Math.max(0, Math.round(safeNum(s.total_tasks, nodes.length))),
        total_tokens: Math.max(0, Math.round(safeNum(s.total_tokens, 0))),
        dominant_model: String(s.dominant_model || ''),
        element_key: String(s.element_key || ''),
        updated_at: String(s.updated_at || ''),
        nodes,
        edges,
      };
      normSwarm.element = resolveSwarmElement(normSwarm);
      swarms.push(normSwarm);
    }

    const links = (Array.isArray(src.links) ? src.links : [])
      .filter((l) => l && l.from && l.to)
      .map((l) => ({
        from: String(l.from),
        to: String(l.to),
        kind: String(l.kind || 'bus').toLowerCase(),
        intent: String(l.intent || ''),
        label: String(l.label || ''),
        paths: Array.isArray(l.paths) ? l.paths.map(String).filter(Boolean) : [],
        seq: Math.max(0, Math.round(safeNum(l.seq, 0))),
        body: String(l.body || ''),
      }));

    const overlaps = (Array.isArray(src.overlaps) ? src.overlaps : [])
      .filter((o) => o && o.path)
      .map((o) => ({
        path: String(o.path),
        owners: Array.isArray(o.owners) ? o.owners.map(String).filter(Boolean) : [],
        seq: Math.max(0, Math.round(safeNum(o.seq, 0))),
        body: String(o.body || ''),
      }));

    const solos = (Array.isArray(src.solos) ? src.solos : [])
      .filter((s) => s && (s.session_id || s.conv_id || s.label))
      .map((s) => {
        const sid = String(s.session_id || '').trim();
        const cid = String(s.conv_id || '').trim();
        return {
          session_id: sid || cid,
          conv_id: cid,
          label: String(s.label || sid || cid || 'Solo Session'),
          branch: String(s.branch || ''),
          goal: String(s.goal || ''),
          claimed_paths: Array.isArray(s.claimed_paths) ? s.claimed_paths.map(String).filter(Boolean) : [],
        };
      });

    const remotes = (Array.isArray(src.remotes) ? src.remotes : [])
      .filter((r) => r && (r.session_id || r.full_session_id || r.host_label))
      .map((r) => {
        const sid = String(r.session_id || '').trim();
        const pfx = String(r.peer_prefix || '').trim();
        const full = String(r.full_session_id || '').trim() || (pfx && sid ? `peer:${pfx}:${sid}` : sid);
        return {
          session_id: sid || full,
          full_session_id: full,
          peer_prefix: pfx,
          host_label: String(r.host_label || 'remote'),
          title: String(r.title || sid || full || 'Remote Peer'),
          branch: String(r.branch || ''),
          kind: String(r.kind || 'remote'),
        };
      });

    return {
      wsKey,
      repoName,
      branch: String(src.branch || ''),
      headSha: String(src.head_sha || ''),
      version: Math.max(0, Math.round(safeNum(src.version, 0))),
      busSeq: Math.max(0, Math.round(safeNum(src.bus_seq, 0))),
      dirtyUnmerged: Boolean(src.dirty_unmerged),
      generatedAt: String(src.generated_at || ''),
      swarms,
      links,
      overlaps,
      solos,
      remotes,
    };
  }

  function computeFocusState(model, focusId) {
    const cleanFocus = String(focusId || '').trim();
    if (!cleanFocus) {
      return { hasFocus: false, focusId: '', activeSwarms: new Set(), activeLinks: new Set() };
    }
    const knownSwarms = new Set(model.swarms.map((s) => s.swarm_id));
    if (!knownSwarms.has(cleanFocus)) {
      return { hasFocus: false, focusId: '', activeSwarms: new Set(), activeLinks: new Set() };
    }
    const activeSwarms = new Set([cleanFocus]);
    const activeLinks = new Set();
    model.links.forEach((lnk, idx) => {
      if (lnk.from === cleanFocus || lnk.to === cleanFocus) {
        activeLinks.add(idx);
        activeSwarms.add(lnk.from);
        activeSwarms.add(lnk.to);
      }
    });
    return { hasFocus: true, focusId: cleanFocus, activeSwarms, activeLinks };
  }

  const MINI_DAG_TASK_CAP = 24;
  const MINI_DAG_EMPTY_H = 52;
  const MINI_DAG_SUMMARY_H = 106;
  const MINI_DAG_HEADER_H = 22;
  const MINI_DAG_CARD_H = 44;
  const MINI_DAG_ROW_GAP = 10;

  function groupNodesByWave(nodes) {
    const byWave = new Map();
    for (const node of nodes) {
      const w = node.wave;
      let list = byWave.get(w);
      if (!list) {
        list = [];
        byWave.set(w, list);
      }
      list.push(node);
    }
    const waves = Array.from(byWave.keys()).sort((a, b) => a - b);
    return { byWave, waves };
  }

  function measureMiniDagHeight(swarm) {
    const nodes = swarm?.nodes || [];
    if (!nodes.length || nodes.length > MINI_DAG_TASK_CAP) return P.measure_mini_dag_height(nodes.length, 1);
    const waveCounts = new Map();
    let maxRows = 1;
    for (const node of nodes) {
      const c = (waveCounts.get(node.wave) || 0) + 1;
      waveCounts.set(node.wave, c);
      if (c > maxRows) maxRows = c;
    }
    return P.measure_mini_dag_height(nodes.length, maxRows);
  }

  function renderNestedMiniDag(swarm, originX, originY, innerW) {
    const g = svgNode('g', { class: 'ws-mini-dag' });
    if (!swarm.nodes.length) {
      const hint = swarm.goal ? trimText(swarm.goal, 64) : 'No task graph emitted yet';
      g.appendChild(svgNode('rect', {
        x: originX,
        y: originY,
        width: innerW,
        height: 48,
        rx: 10,
        class: 'ws-mini-empty-box',
      }));
      g.appendChild(svgNode('text', {
        x: originX + 14,
        y: originY + 29,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, hint));
      return { group: g, height: MINI_DAG_EMPTY_H };
    }

    const { byWave, waves } = groupNodesByWave(swarm.nodes);
    const waveCount = waves.length;

    if (swarm.nodes.length > MINI_DAG_TASK_CAP) {
      const boxH = MINI_DAG_SUMMARY_H - 6;
      g.appendChild(svgNode('rect', {
        x: originX,
        y: originY,
        width: innerW,
        height: boxH,
        rx: 10,
        class: 'ws-mini-empty-box',
      }));
      const counts = { done: 0, active: 0, blocked: 0, failed: 0, waiting: 0, pending: 0 };
      for (const n of swarm.nodes) {
        const k = resolveStatusStyle(n.status).key;
        if (k === 'done') counts.done += 1;
        else if (k === 'active' || k === 'recovering') counts.active += 1;
        else if (k === 'blocked' || k === 'needs_input') counts.blocked += 1;
        else if (k === 'failed') counts.failed += 1;
        else if (k === 'waiting' || k === 'review' || k === 'waiting_hold') counts.waiting += 1;
        else counts.pending += 1;
      }
      const headLine = `${swarm.nodes.length} tasks · ${waveCount} wave${waveCount === 1 ? '' : 's'} · Open ↗ for full DAG`;
      g.appendChild(svgNode('text', {
        x: originX + 12,
        y: originY + 20,
        class: 'ws-task-title',
        'font-size': 12,
        'font-weight': 600,
      }, trimText(headLine, Math.max(20, Math.floor((innerW - 24) / 6.8)))));

      const pillGap = 8;
      const pillW = 92;
      const pillH = 26;
      const maxSlots = Math.max(1, Math.min(6, Math.floor((innerW - 24 + pillGap) / (pillW + pillGap))));
      const needOverflow = waveCount > maxSlots;
      const shownWaves = needOverflow ? waves.slice(0, Math.max(1, maxSlots - 1)) : waves;
      let px = originX + 12;
      const py = originY + 32;
      for (const w of shownWaves) {
        const wNodes = byWave.get(w) || [];
        let wDone = 0;
        let wFailed = 0;
        let wBlocked = 0;
        let wActive = 0;
        for (const n of wNodes) {
          const sk = resolveStatusStyle(n.status).key;
          if (sk === 'done') wDone += 1;
          else if (sk === 'failed') wFailed += 1;
          else if (sk === 'blocked' || sk === 'needs_input') wBlocked += 1;
          else if (sk === 'active' || sk === 'recovering') wActive += 1;
        }
        const stColor = wFailed ? '#ff536d' : (wBlocked ? '#ff9c42' : (wActive ? '#c097ff' : (wDone === wNodes.length ? '#42ffc0' : '#a3afc7')));
        g.appendChild(svgNode('rect', {
          x: px,
          y: py,
          width: pillW,
          height: pillH,
          rx: 7,
          fill: 'rgba(13, 19, 30, 0.72)',
          stroke: stColor,
          'stroke-opacity': 0.55,
          'stroke-width': 1.1,
        }));
        g.appendChild(svgNode('circle', {
          cx: px + 11,
          cy: py + pillH / 2,
          r: 3.5,
          fill: stColor,
        }));
        g.appendChild(svgNode('text', {
          x: px + 19,
          y: py + 17,
          class: 'ws-task-title',
          'font-size': 12,
          'font-weight': 600,
        }, trimText(`W${w} ${wDone}/${wNodes.length}`, 10)));
        px += pillW + pillGap;
      }
      if (needOverflow) {
        const rem = waveCount - shownWaves.length;
        const remW = Math.max(68, Math.min(pillW, originX + innerW - 12 - px));
        if (remW >= 54) {
          g.appendChild(svgNode('rect', {
            x: px,
            y: py,
            width: remW,
            height: pillH,
            rx: 7,
            fill: 'rgba(148, 163, 184, 0.12)',
            stroke: 'rgba(148, 163, 184, 0.35)',
            'stroke-width': 1,
          }));
          g.appendChild(svgNode('text', {
            x: px + remW / 2,
            y: py + 17,
            'text-anchor': 'middle',
            class: 'ws-svg-muted',
            'font-size': 12,
          }, `+${rem}W`));
        }
      }

      const statusParts = [
        `${counts.done} done`,
        counts.active ? `${counts.active} active` : '',
        counts.waiting ? `${counts.waiting} waiting` : '',
        counts.blocked ? `${counts.blocked} blocked` : '',
        counts.failed ? `${counts.failed} failed` : '',
        counts.pending ? `${counts.pending} pending` : '',
      ].filter(Boolean);
      g.appendChild(svgNode('text', {
        x: originX + 12,
        y: originY + 80,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, trimText(statusParts.join(' · '), Math.max(20, Math.floor((innerW - 24) / 6.7)))));

      return { group: g, height: MINI_DAG_SUMMARY_H };
    }

    const colGap = 24;
    const colW = Math.max(148, Math.floor((innerW - Math.max(0, waveCount - 1) * colGap) / waveCount));
    const cardH = MINI_DAG_CARD_H;
    const rowGap = MINI_DAG_ROW_GAP;
    const headerH = MINI_DAG_HEADER_H;

    const nodeRects = new Map();
    let maxRows = 1;
    waves.forEach((waveNum, colIdx) => {
      const list = byWave.get(waveNum) || [];
      maxRows = Math.max(maxRows, list.length);
      const colX = originX + colIdx * (colW + colGap);
      g.appendChild(svgNode('text', {
        x: colX + 2,
        y: originY + 14,
        class: 'ws-wave-label',
        'font-size': 12,
        'font-weight': 600,
      }, `W${waveNum}`));

      list.forEach((node, rowIdx) => {
        const cardY = originY + headerH + rowIdx * (cardH + rowGap);
        nodeRects.set(node.name, {
          x: colX,
          y: cardY,
          w: colW,
          h: cardH,
          cx: colX + colW / 2,
          cy: cardY + cardH / 2,
          status: resolveStatusStyle(node.status),
        });
      });
    });

    const edgesLayer = svgNode('g', { class: 'ws-mini-edges' });
    const edgeRefs = [];
    for (const edge of swarm.edges) {
      const src = nodeRects.get(edge.from);
      const dst = nodeRects.get(edge.to);
      if (!src || !dst) continue;
      const x1 = src.x + src.w;
      const y1 = src.cy;
      const x2 = dst.x;
      const y2 = dst.cy;
      let d;
      if (x2 >= x1 + 6) {
        const mx = (x1 + x2) / 2;
        d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${mx.toFixed(1)},${y1.toFixed(1)} ${mx.toFixed(1)},${y2.toFixed(1)} ${x2.toFixed(1)},${y2.toFixed(1)}`;
      } else {
        const loopX = Math.max(src.x + src.w, dst.x + dst.w) + 14;
        d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${loopX.toFixed(1)},${y1.toFixed(1)} ${loopX.toFixed(1)},${y2.toFixed(1)} ${(dst.x + dst.w).toFixed(1)},${y2.toFixed(1)}`;
      }
      const pathEl = svgNode('path', {
        d,
        fill: 'none',
        stroke: src.status.color,
        'stroke-opacity': 0.55,
        'stroke-width': 1.6,
        class: 'ws-intra-edge',
      });
      edgesLayer.appendChild(pathEl);
      edgeRefs.push({ from: edge.from, el: pathEl });
    }
    g.appendChild(edgesLayer);

    const cardsLayer = svgNode('g', { class: 'ws-mini-cards' });
    const labelLimit = Math.max(12, Math.floor((colW - 26) / 6.8));
    const cardRefs = new Map();
    for (const waveNum of waves) {
      for (const node of (byWave.get(waveNum) || [])) {
        const box = nodeRects.get(node.name);
        if (!box) continue;
        const card = svgNode('g', { class: 'ws-task-card', 'data-ws-task': node.name });
        const bgEl = svgNode('rect', {
          x: box.x,
          y: box.y,
          width: box.w,
          height: box.h,
          rx: 8,
          fill: 'rgba(13, 19, 30, 0.72)',
          stroke: box.status.color,
          'stroke-opacity': 0.45,
          'stroke-width': 1.2,
          class: 'ws-task-card-bg',
        });
        card.appendChild(bgEl);
        const accentEl = svgNode('rect', {
          x: box.x,
          y: box.y + 4,
          width: 4,
          height: box.h - 8,
          rx: 2,
          fill: box.status.color,
        });
        card.appendChild(accentEl);
        const titleEl = svgNode('text', {
          x: box.x + 12,
          y: box.y + 18,
          class: 'ws-task-title',
          'font-size': 12,
          'font-weight': 600,
        }, trimText(node.label || node.name, labelLimit));
        card.appendChild(titleEl);
        const meta = node.assignee ? `@${node.assignee}` : box.status.label;
        const metaEl = svgNode('text', {
          x: box.x + 12,
          y: box.y + 35,
          fill: box.status.text,
          'font-size': 12,
        }, trimText(meta, labelLimit));
        card.appendChild(metaEl);
        cardsLayer.appendChild(card);
        cardRefs.set(node.name, { bgEl, accentEl, titleEl, metaEl, labelLimit });
      }
    }
    g.appendChild(cardsLayer);

    const height = headerH + maxRows * cardH + Math.max(0, maxRows - 1) * rowGap;
    g._wsMiniRefs = { edgeRefs, cardRefs };
    return { group: g, height };
  }

  function updateNestedMiniDag(g, swarm) {
    const refs = g?._wsMiniRefs;
    if (!refs || !swarm) return;
    const byName = new Map();
    for (const n of (swarm.nodes || [])) {
      const st = resolveStatusStyle(n.status);
      byName.set(n.name, { node: n, st });
      const card = refs.cardRefs.get(n.name);
      if (!card) continue;
      card.bgEl.setAttribute('stroke', st.color);
      card.accentEl.setAttribute('fill', st.color);
      const nextTitle = trimText(n.label || n.name, card.labelLimit);
      if (card.titleEl.textContent !== nextTitle) card.titleEl.textContent = nextTitle;
      const meta = trimText(n.assignee ? `@${n.assignee}` : st.label, card.labelLimit);
      if (card.metaEl.textContent !== meta) card.metaEl.textContent = meta;
      card.metaEl.setAttribute('fill', st.text);
    }
    for (const er of refs.edgeRefs) {
      const src = byName.get(er.from);
      if (src) er.el.setAttribute('stroke', src.st.color);
    }
  }

  function buildPeerDock(model, startX, startY, maxWidth, anchors, mountUid) {
    const dockGroup = svgNode('g', {
      class: 'ws-peer-dock',
      'data-ws-dock': 'true',
    });
    const padX = 16;
    const padY = 14;
    const headerH = 26;
    const chipH = 34;
    const chipGap = 10;
    const rowGap = 10;

    const entries = [];
    for (const s of model.solos) {
      const soloId = s.session_id || s.conv_id;
      const aliases = Array.from(new Set([s.session_id, s.conv_id].filter(Boolean)));
      entries.push({
        type: 'solo',
        id: soloId,
        aliases,
        title: s.label || 'Solo',
        sub: s.claimed_paths.length ? `${s.claimed_paths.length} path${s.claimed_paths.length === 1 ? '' : 's'}` : (s.branch || 'local'),
        raw: s,
      });
    }
    for (const r of model.remotes) {
      const remoteId = r.full_session_id || r.session_id;
      const prefixed = (r.peer_prefix && r.session_id) ? `peer:${r.peer_prefix}:${r.session_id}` : '';
      const aliases = Array.from(new Set([r.full_session_id, r.session_id, prefixed].filter(Boolean)));
      entries.push({
        type: 'remote',
        id: remoteId,
        aliases,
        title: `${r.host_label}: ${r.title}`,
        sub: r.branch || r.kind || 'remote',
        raw: r,
      });
    }
    for (const ov of model.overlaps) {
      const ovId = `ov:${ov.path}`;
      entries.push({
        type: 'overlap',
        id: ovId,
        aliases: [ovId],
        title: trimText(ov.path, 26),
        sub: `${ov.owners.length} owners`,
        raw: ov,
      });
    }

    const WS_PEER_DOCK_CAP = 24;
    const visibleEntries = entries.length > WS_PEER_DOCK_CAP ? entries.slice(0, WS_PEER_DOCK_CAP) : entries;
    const hiddenPeers = entries.length - visibleEntries.length;
    const usableW = Math.max(360, maxWidth);
    let rows = 1;
    let curX = startX + padX;
    let curY = startY + padY + headerH;
    const positioned = [];

    for (const item of visibleEntries) {
      const textMain = trimText(item.title, 26);
      const textSub = trimText(item.sub, 16);
      const chipW = clamp((textMain.length + textSub.length) * 7.1 + 48, 164, 310);
      if (curX > startX + padX && (curX + chipW) > (startX + usableW - padX)) {
        curX = startX + padX;
        curY += chipH + rowGap;
        rows += 1;
      }
      positioned.push({ item, x: curX, y: curY, w: chipW, textMain, textSub });
      if (anchors) {
        const anchorRect = {
          x: curX,
          y: curY,
          w: chipW,
          h: chipH,
          cx: curX + chipW / 2,
          cy: curY + chipH / 2,
          left: { x: curX, y: curY + chipH / 2 },
          right: { x: curX + chipW, y: curY + chipH / 2 },
          top: { x: curX + chipW / 2, y: curY },
          bottom: { x: curX + chipW / 2, y: curY + chipH },
        };
        for (const alias of (item.aliases || [item.id])) {
          if (alias && !anchors.has(alias)) {
            anchors.set(alias, anchorRect);
          }
        }
      }
      curX += chipW + chipGap;
    }
    if (hiddenPeers > 0) {
      const textMain = `+${hiddenPeers} more peers`;
      const chipW = clamp(textMain.length * 7.2 + 38, 136, 220);
      if (curX > startX + padX && (curX + chipW) > (startX + usableW - padX)) {
        curX = startX + padX;
        curY += chipH + rowGap;
        rows += 1;
      }
      positioned.push({ item: { type: 'overflow', id: 'overflow', hidden: hiddenPeers }, x: curX, y: curY, w: chipW, textMain, textSub: '' });
    }

    const contentH = entries.length > 0
      ? (padY * 2 + headerH + rows * chipH + Math.max(0, rows - 1) * rowGap)
      : (padY * 2 + headerH + 34);

    dockGroup.appendChild(svgNode('rect', {
      x: startX,
      y: startY,
      width: usableW,
      height: contentH,
      rx: 14,
      class: 'ws-dock-glass',
    }));
    const countSummary = `Peer Dock · ${model.solos.length} solo · ${model.remotes.length} remote` +
      (model.overlaps.length ? ` · ${model.overlaps.length} overlap` : '');
    dockGroup.appendChild(svgNode('text', {
      x: startX + padX,
      y: startY + padY + 15,
      class: 'ws-dock-title',
      'font-size': 12,
      'font-weight': 700,
    }, countSummary));

    if (!positioned.length) {
      dockGroup.appendChild(svgNode('text', {
        x: startX + padX,
        y: startY + padY + headerH + 20,
        class: 'ws-svg-muted',
        'font-size': 12,
      }, 'No active solo sessions or remote peers'));
      return { group: dockGroup, height: contentH, width: usableW };
    }

    positioned.forEach((p, idx) => {
      const attrs = {
        class: `ws-dock-chip is-${p.item.type}`,
        id: `${mountUid}-dock-${idx}`,
      };
      if (p.item.type === 'solo') {
        attrs['data-ws-solo-id'] = p.item.id;
        attrs['data-ws-conv-id'] = p.item.raw.conv_id || p.item.id;
      } else if (p.item.type === 'remote') {
        attrs['data-ws-remote-id'] = p.item.id;
      } else if (p.item.type === 'overflow') {
        attrs['data-ws-dock-overflow'] = String(p.item.hidden || 0);
      } else {
        attrs['data-ws-overlap-path'] = p.item.raw.path;
      }
      const chip = svgNode('g', attrs);
      const accent = P.dock_chip_accent(cu(p.item.type, 16));
      chip.appendChild(svgNode('rect', {
        x: p.x,
        y: p.y,
        width: p.w,
        height: chipH,
        rx: 10,
        class: 'ws-dock-chip-bg',
        stroke: accent,
        'stroke-opacity': 0.45,
        'stroke-width': 1.2,
      }));
      chip.appendChild(svgNode('circle', {
        cx: p.x + 14,
        cy: p.y + chipH / 2,
        r: 4,
        fill: accent,
      }));
      chip.appendChild(svgNode('text', {
        x: p.x + 24,
        y: p.y + 21,
        class: 'ws-dock-chip-text',
        'font-size': 12,
        'font-weight': 600,
      }, p.textSub ? `${p.textMain} · ${p.textSub}` : p.textMain));
      dockGroup.appendChild(chip);
    });

    return { group: dockGroup, height: contentH, width: usableW };
  }

  function buildCrossLinkArc(link, idx, srcAnchor, dstAnchor, focus, mode, laneSlot, markerIds) {
    const inFocus = Boolean(focus.hasFocus && focus.activeLinks.has(idx));
    const st = P.compute_cross_link_style(cu(link.kind || 'bus', 32), Boolean(focus.hasFocus), inFocus);
    const arc = P.compute_cross_link_arc_coords(
      mode === 'metro', laneSlot | 0,
      srcAnchor.left.x, srcAnchor.right.x, srcAnchor.top.y, srcAnchor.bottom.y, srcAnchor.cx, srcAnchor.cy,
      dstAnchor.left.x, dstAnchor.right.x, dstAnchor.top.y, dstAnchor.bottom.y, dstAnchor.cx, dstAnchor.cy,
      srcAnchor.right.y, dstAnchor.right.y,
    );
    const { kind, color } = st;
    const active = Boolean(focus.hasFocus && inFocus);
    const dimmed = Boolean(focus.hasFocus && !inFocus);
    const { x1, y1, x2, y2, cx1, cy1, cx2, cy2, mid_x: midX, mid_y: midY } = arc;

    const d = `M ${x1.toFixed(1)},${y1.toFixed(1)} C ${cx1.toFixed(1)},${cy1.toFixed(1)} ${cx2.toFixed(1)},${cy2.toFixed(1)} ${x2.toFixed(1)},${y2.toFixed(1)}`;
    const group = svgNode('g', {
      class: `ws-link-arc is-${kind}${active ? ' is-focused' : ''}${dimmed ? ' is-dimmed' : ''}`,
      'data-ws-link-idx': String(idx),
      'data-ws-link-kind': kind,
      'data-ws-from': link.from,
      'data-ws-to': link.to,
    });

    const haloEl = svgNode('path', {
      d, fill: 'none', stroke: color, 'stroke-opacity': st.halo_opacity, 'stroke-width': st.halo_width, class: 'ws-link-halo',
    });
    group.appendChild(haloEl);

    const markerUrl = markerIds[kind] ? `url(#${markerIds[kind]})` : null;
    const flowEl = svgNode('path', {
      d, fill: 'none', stroke: color, 'stroke-opacity': st.flow_opacity, 'stroke-width': st.flow_width,
      'stroke-dasharray': st.dasharray, 'marker-end': markerUrl, class: st.is_lineage ? 'ws-arc-lineage' : 'ws-arc-flow',
    });
    group.appendChild(flowEl);

    const badgeRaw = link.kind === 'overlap'
      ? (link.paths.length ? `overlap: ${trimText(link.paths[0], 18)}${link.paths.length > 1 ? ` +${link.paths.length - 1}` : ''}` : (link.label || 'overlap'))
      : (link.intent || link.label || kind);
    const badgeLabel = trimText(badgeRaw, 26);
    const badgeW = clamp(badgeLabel.length * 7.2 + 20, 64, 210);
    const pill = svgNode('g', { class: 'ws-link-pill' });
    const pillBgEl = svgNode('rect', {
      x: (midX - badgeW / 2).toFixed(1), y: (midY - 12).toFixed(1), width: badgeW.toFixed(1), height: 24, rx: 12,
      fill: 'rgba(11, 16, 26, 0.92)', stroke: color, 'stroke-opacity': st.pill_stroke_opacity, 'stroke-width': 1.2, class: 'ws-link-pill-bg',
    });
    pill.appendChild(pillBgEl);
    pill.appendChild(svgNode('text', {
      x: midX.toFixed(1),
      y: (midY + 4).toFixed(1),
      'text-anchor': 'middle',
      fill: color,
      'font-size': 12,
      'font-weight': 600,
      class: 'ws-link-pill-text',
    }, badgeLabel));
    group.appendChild(pill);
    group._wsLinkRefs = { idx, haloEl, flowEl, pillBgEl };

    return group;
  }

  function appendArrowMarkers(svg, uid) {
    const markerIds = {
      bus: `${uid}-arrow-bus`,
      overlap: `${uid}-arrow-overlap`,
      lineage: `${uid}-arrow-lineage`,
    };
    const specs = [
      { id: markerIds.bus, color: '#7cc7ff' },
      { id: markerIds.overlap, color: '#ff9c42' },
      { id: markerIds.lineage, color: '#df95ff' },
    ];
    const defs = svgNode('defs');
    for (const sp of specs) {
      const m = svgNode('marker', {
        id: sp.id,
        viewBox: '0 0 10 10',
        refX: 8,
        refY: 5,
        markerWidth: 7,
        markerHeight: 7,
        orient: 'auto-start-reverse',
      });
      m.appendChild(svgNode('path', {
        d: 'M 0 1.5 L 9 5 L 0 8.5 z',
        fill: sp.color,
      }));
      defs.appendChild(m);
    }
    svg.appendChild(defs);
    return markerIds;
  }

  N._wsGraphInternals = {
    MINI_DAG_TASK_CAP,
    safeNum, clamp, trimText, formatTok, formatPct,
    svgNode, htmlNode, clearChildren,
    resolveStatusStyle, buildOrbGroup, buildDiveButton, buildProgressCrown, updateProgressCrown,
    normalizeWorkspaceGraph, computeFocusState,
    measureMiniDagHeight, renderNestedMiniDag, updateNestedMiniDag, buildPeerDock, buildCrossLinkArc, appendArrowMarkers,
  };
})(typeof window !== 'undefined' ? window : globalThis);
