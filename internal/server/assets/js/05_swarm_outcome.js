/* BEGIN faric app -experimental-app -profile js -global __nectereSwarmOutcomePolicy 05_swarm_outcome_policy.fari */
// Source SHA256: 15eea4eca48bb53e6346f69a70cb5978229f485a6b9759f232ff9bb589eabea0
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
function _fariSeqSlice(seq, sIdx, eIdx, outMax, mode, errVal) {
  const s = _fariIdx(sIdx, "seq_slice");
  const e = _fariIdx(eIdx, "seq_slice");
  const valid = s >= 0 && e >= s && e <= seq.length && (outMax <= 0 || (e - s) <= outMax);
  if (!valid) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "seq_slice out of bounds [" + s + ":" + e + "] on len " + seq.length);
  }
  const out = seq.slice(s, e);
  return mode === "result" ? _fariOk(out) : out;
}
function _fariSeqAppend(seq, elem, outMax, mode, errVal) {
  if (outMax > 0 && seq.length + 1 > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "seq_append exceeds max capacity " + outMax);
  }
  const out = seq.concat([elem]);
  return mode === "result" ? _fariOk(out) : out;
}
function _fariSeqConcat(a, b, outMax, mode, errVal) {
  if (outMax > 0 && a.length + b.length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "seq_concat exceeds max capacity " + outMax);
  }
  const out = a.concat(b);
  return mode === "result" ? _fariOk(out) : out;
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
function _fariSetIntersect(a, b, outMax, elemSchema) {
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
  return _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
}
function _fariSetDiff(a, b, outMax, elemSchema) {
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
  return _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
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
function _fariStrByteSlice(s, sIdx, eIdx, outMax, mode, errVal) {
  const b = _fariUtf8Encode(s);
  let lo = _fariIdx(sIdx, "byte_slice"), hi = _fariIdx(eIdx, "byte_slice");
  if (lo < 0 || hi < lo) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "byte_slice inverted range [" + lo + ":" + hi + "]");
  }
  if (lo > b.length) lo = b.length;
  if (hi > b.length) hi = b.length;
  if (outMax > 0 && hi - lo > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "byte_slice exceeds max bytes " + outMax);
  }
  const dec = _fariUtf8DecodeStrict(b.slice(lo, hi));
  if (dec === null) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-UTF8", "byte_slice does not fall on valid UTF-8 boundary");
  }
  return mode === "result" ? _fariOk(dec) : dec;
}
function _fariStrScalarSlice(s, sIdx, eIdx, outMax, mode, errVal) {
  const sc = _fariScalars(s);
  let lo = _fariIdx(sIdx, "scalar_slice"), hi = _fariIdx(eIdx, "scalar_slice");
  if (lo < 0 || hi < lo) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "scalar_slice inverted range [" + lo + ":" + hi + "]");
  }
  if (lo > sc.length) lo = sc.length;
  if (hi > sc.length) hi = sc.length;
  const sub = String.fromCodePoint(...sc.slice(lo, hi));
  if (outMax > 0 && _fariUtf8Encode(sub).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "scalar_slice exceeds max UTF-8 bytes " + outMax);
  }
  return mode === "result" ? _fariOk(sub) : sub;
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
function _fariStrJoin(seq, sep, outMax, mode, errVal) {
  const joined = seq.join(sep);
  if (outMax > 0 && _fariUtf8Encode(joined).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_join exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(joined) : joined;
}
function _fariStrConcat(a, b, outMax, mode, errVal) {
  const cat = a + b;
  if (outMax > 0 && _fariUtf8Encode(cat).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_concat exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(cat) : cat;
}
function _fariStrFromBytes(bytes, outMax, errVal) {
  const s = _fariUtf8DecodeStrict(bytes);
  if (s === null) return _fariErr(errVal);
  if (outMax > 0 && bytes.length > outMax) return _fariErr(errVal);
  return _fariOk(s);
}
function _fariBytesAt(b, idx, mode, errVal) {
  const i = _fariIdx(idx, "bytes_at");
  const ok = i >= 0 && i < b.length;
  if (mode === "option") return ok ? _fariSome(b[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(b[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "bytes_at out of bounds: " + i);
  return b[i];
}
function _fariBytesSlice(b, sIdx, eIdx, outMax, mode, errVal) {
  let lo = _fariIdx(sIdx, "bytes_slice"), hi = _fariIdx(eIdx, "bytes_slice");
  if (lo < 0 || hi < lo) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "bytes_slice inverted range");
  }
  if (lo > b.length) lo = b.length;
  if (hi > b.length) hi = b.length;
  if (outMax > 0 && hi - lo > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "bytes_slice exceeds max bytes " + outMax);
  }
  const out = b.slice(lo, hi);
  return mode === "result" ? _fariOk(out) : out;
}
function _fariBytesConcat(a, b, outMax, mode, errVal) {
  if (outMax > 0 && a.length + b.length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "bytes_concat exceeds max bytes");
  }
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return mode === "result" ? _fariOk(out) : out;
}
function _fariBytesHexEncode(b, outMax, mode, errVal) {
  let hex = "";
  for (let i = 0; i < b.length; i++) hex += b[i].toString(16).padStart(2, "0");
  if (outMax > 0 && hex.length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "bytes_hex_encode exceeds max bytes");
  }
  return mode === "result" ? _fariOk(hex) : hex;
}
function _fariBytesHexDecode(s, outMax, errVal) {
  if (typeof s !== "string" || s.length % 2 !== 0) return _fariErr(errVal);
  const out = new Uint8Array(s.length / 2);
  for (let i = 0; i < out.length; i++) {
    const chunk = s.slice(i * 2, i * 2 + 2);
    if (!/^[0-9a-fA-F]{2}$/.test(chunk)) return _fariErr(errVal);
    out[i] = parseInt(chunk, 16);
  }
  if (outMax > 0 && out.length > outMax) return _fariErr(errVal);
  return _fariOk(out);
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
      return _fariBytesHexEncode(val, 0, "plain", null);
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
      const res = _fariBytesHexDecode(ast.value, s.max, "hex");
      if (!res.ok) throw "invalid hex bytes";
      if (res.value.length < s.min) throw "bytes shorter than min";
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

const _FARI_SCH_0 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":512};
const _FARI_SCH_3 = {"kind":"Int32"};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_5 = {"kind":"Utf8","min":0,"max":2048};
const _FARI_SCH_6 = {"kind":"Bool"};
const _FARI_SCH_7 = {"kind":"Utf8","min":0,"max":16};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["StartActionCopy"] = {"kind":"Record","name":"StartActionCopy","fields":[{"name":"button_text","jsonName":"button_text","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"note_text","jsonName":"note_text","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":128}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function is_actionable_kind(kind_lower) {
  kind_lower = _fariValidate(_FARI_SCH_0, kind_lower, "kind_lower");
  const _fari_op_1 = kind_lower;
  let _fari_and_2 = false;
  if (!_fariEqTyped(_FARI_SCH_0, _fari_op_1, "question_answered")) {
    const _fari_op_3 = kind_lower;
    let _fari_or_4 = true;
    if (!(_fariEqTyped(_FARI_SCH_0, _fari_op_3, "pending_permission"))) {
      const _fari_op_5 = kind_lower;
      _fari_or_4 = Boolean(_fari_op_5.includes("question"));
    }
    _fari_and_2 = Boolean(_fari_or_4);
  }
  return _fari_and_2;
}

function readable_key(raw) {
  raw = _fariValidate(_FARI_SCH_1, raw, "raw");
  const _fari_op_6 = raw;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_6, "")) {
    return "unknown";
  }
  const _fari_op_7 = raw;
  const rep = _fariRegexReplace("_", _fari_op_7, " ", 128, 256, 512, "result", null);
  const _fari_ms_8 = rep;
  let _fari_mr_9 = undefined;
  let _fari_mmatched_10 = false;
  if (!_fari_mmatched_10) {
    if (_fari_ms_8 && (_fariBrandOf(_fari_ms_8) === "result" || _fariBrandOf(_fari_ms_8) === undefined) && _fari_ms_8.ok === true) {
      const v = _fari_ms_8.value;
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = v;
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (_fari_ms_8 && (_fariBrandOf(_fari_ms_8) === "result" || _fariBrandOf(_fari_ms_8) === undefined) && _fari_ms_8.ok === false) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = _fariStrConcat("", raw, 512, "plain", null);
      }
    }
  }
  if (!_fari_mmatched_10) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_9;
}

function display_outcome_summary(summary, action_count, work_lower) {
  summary = _fariValidate(_FARI_SCH_2, summary, "summary");
  action_count = _fariValidate(_FARI_SCH_3, action_count, "action_count");
  work_lower = _fariValidate(_FARI_SCH_1, work_lower, "work_lower");
  const _fari_op_11 = summary;
  let _fari_or_12 = true;
  if (!((!(_fari_op_11.startsWith("Needs attention · "))))) {
    const _fari_op_13 = action_count;
    _fari_or_12 = Boolean((_fariCmpTyped(_FARI_SCH_3, _fari_op_13, 0) > 0));
  }
  if (_fari_or_12) {
    return _fariStrConcat("", summary, 560, "plain", null);
  }
  const _fari_op_14 = work_lower;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_14, "completed")) {
    return "Work completed.";
  }
  const _fari_call_15 = readable_key(work_lower);
  const rw = _fari_call_15;
  const pfx = _fariStrConcat("Work ", rw, 520, "plain", null);
  const _fari_op_16 = pfx;
  return _fariStrConcat(_fari_op_16, ".", 560, "plain", null);
}

function draw_outcome_label(action_count, delivery, work, acceptance) {
  action_count = _fariValidate(_FARI_SCH_3, action_count, "action_count");
  delivery = _fariValidate(_FARI_SCH_4, delivery, "delivery");
  work = _fariValidate(_FARI_SCH_1, work, "work");
  acceptance = _fariValidate(_FARI_SCH_1, acceptance, "acceptance");
  const _fari_op_17 = action_count;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_17, 0) > 0)) {
    return "Needs your input";
  }
  const _fari_op_18 = delivery;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_18, "partial")) {
    return "Partial delivery";
  }
  const _fari_op_19 = work;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_19, acceptance)) {
    return "Work summary";
  }
  const _fari_call_20 = readable_key(work);
  return _fari_call_20;
}

function toggle_outcome_label(action_count, work, acceptance) {
  action_count = _fariValidate(_FARI_SCH_3, action_count, "action_count");
  work = _fariValidate(_FARI_SCH_0, work, "work");
  acceptance = _fariValidate(_FARI_SCH_0, acceptance, "acceptance");
  const _fari_op_21 = action_count;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_21, 0) > 0)) {
    return "Needs input";
  }
  const _fari_op_22 = work;
  let _fari_or_23 = true;
  if (!(_fariEqTyped(_FARI_SCH_0, _fari_op_22, "completed"))) {
    const _fari_op_24 = acceptance;
    _fari_or_23 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_24, "accepted"));
  }
  if (_fari_or_23) {
    return "Result";
  }
  return "Progress";
}

function first_request_text(goal_trimmed, profile_id_json, has_profile) {
  goal_trimmed = _fariValidate(_FARI_SCH_5, goal_trimmed, "goal_trimmed");
  profile_id_json = _fariValidate(_FARI_SCH_2, profile_id_json, "profile_id_json");
  has_profile = _fariValidate(_FARI_SCH_6, has_profile, "has_profile");
  const _fari_op_25 = goal_trimmed;
  if (_fariEqTyped(_FARI_SCH_5, _fari_op_25, "")) {
    return "";
  }
  const hdr = _fariStrConcat("/nectere ", goal_trimmed, 2064, "plain", null);
  const body = "\nStart a local swarm with guided_review=true. Enroll one worker and an independent parked verifier, using the role defaults. Preserve any stronger requirements.\nPin the verifier in witnesses, check the result and show the outcome with evidence. If independent review is unavailable, leave the task open.";
  const _fari_op_26 = hdr;
  const base = _fariStrConcat(_fari_op_26, body, 2600, "plain", null);
  if ((!(has_profile))) {
    return _fariStrConcat("", base, 4096, "plain", null);
  }
  const p1 = _fariStrConcat("\nConsider the profile ", profile_id_json, 560, "plain", null);
  const _fari_op_27 = p1;
  const p2 = _fariStrConcat(_fari_op_27, " for its stated role. Check availability, scope and consent before use. Ask before substituting another profile.", 768, "plain", null);
  const _fari_op_28 = base;
  return _fariStrConcat(_fari_op_28, p2, 4096, "plain", null);
}

function compute_start_mode(is_hosted, ls_connected) {
  is_hosted = _fariValidate(_FARI_SCH_6, is_hosted, "is_hosted");
  ls_connected = _fariValidate(_FARI_SCH_6, ls_connected, "ls_connected");
  if (is_hosted) {
    return "host";
  }
  let _fari_if_29;
  if (ls_connected) {
    _fari_if_29 = "start";
  } else {
    _fari_if_29 = "copy";
  }
  return _fari_if_29;
}

function start_action_copy(action, busy, sent_matches) {
  action = _fariValidate(_FARI_SCH_7, action, "action");
  busy = _fariValidate(_FARI_SCH_6, busy, "busy");
  sent_matches = _fariValidate(_FARI_SCH_6, sent_matches, "sent_matches");
  let _fari_if_30;
  if (busy) {
    _fari_if_30 = "Preparing…";
  } else {
    const _fari_ms_31 = action;
    let _fari_mr_32 = undefined;
    let _fari_mmatched_33 = false;
    if (!_fari_mmatched_33) {
      if (_fariEqTyped(_FARI_SCH_7, _fari_ms_31, "host")) {
        if (true) {
          _fari_mmatched_33 = true;
          _fari_mr_32 = "Send to chat";
        }
      }
    }
    if (!_fari_mmatched_33) {
      if (_fariEqTyped(_FARI_SCH_7, _fari_ms_31, "start")) {
        if (true) {
          _fari_mmatched_33 = true;
          _fari_mr_32 = "Start plan";
        }
      }
    }
    if (!_fari_mmatched_33) {
      if (true) {
        if (true) {
          _fari_mmatched_33 = true;
          _fari_mr_32 = "Copy request";
        }
      }
    }
    if (!_fari_mmatched_33) _fariFail("F5-COVER", "non-exhaustive match at runtime");
    _fari_if_30 = _fari_mr_32;
  }
  const btn_txt = _fari_if_30;
  let _fari_if_34;
  if (sent_matches) {
    _fari_if_34 = "Check your coding chat for the request.";
  } else {
    const _fari_ms_35 = action;
    let _fari_mr_36 = undefined;
    let _fari_mmatched_37 = false;
    if (!_fari_mmatched_37) {
      if (_fariEqTyped(_FARI_SCH_7, _fari_ms_35, "host")) {
        if (true) {
          _fari_mmatched_37 = true;
          _fari_mr_36 = "Your coding host handles the request and any approvals.";
        }
      }
    }
    if (!_fari_mmatched_37) {
      if (_fariEqTyped(_FARI_SCH_7, _fari_ms_35, "start")) {
        if (true) {
          _fari_mmatched_37 = true;
          _fari_mr_36 = "Starts a new chat and requests a worker and verifier.";
        }
      }
    }
    if (!_fari_mmatched_37) {
      if (true) {
        if (true) {
          _fari_mmatched_37 = true;
          _fari_mr_36 = "Paste the request in your coding chat to begin.";
        }
      }
    }
    if (!_fari_mmatched_37) _fariFail("F5-COVER", "non-exhaustive match at runtime");
    _fari_if_34 = _fari_mr_36;
  }
  const note_txt = _fari_if_34;
  const _fari_op_38 = btn_txt;
  const _fari_rec_39 = _fariBrand("record", { button_text: _fari_op_38, note_text: note_txt });
  return _fari_rec_39;
}

function is_outcome_enabled(version, scope, pending_deep_link) {
  version = _fariValidate(_FARI_SCH_3, version, "version");
  scope = _fariValidate(_FARI_SCH_4, scope, "scope");
  pending_deep_link = _fariValidate(_FARI_SCH_6, pending_deep_link, "pending_deep_link");
  const _fari_op_40 = version;
  let _fari_and_41 = false;
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_40, 1)) {
    const _fari_op_42 = scope;
    _fari_and_41 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_42, "workspace"));
  }
  let _fari_and_43 = false;
  if (_fari_and_41) {
    _fari_and_43 = Boolean((!(pending_deep_link)));
  }
  return _fari_and_43;
}

function is_patch_inspectable(has_report_ref, has_inspect_action, has_verified_handoff, has_patch_diff_ref) {
  has_report_ref = _fariValidate(_FARI_SCH_6, has_report_ref, "has_report_ref");
  has_inspect_action = _fariValidate(_FARI_SCH_6, has_inspect_action, "has_inspect_action");
  has_verified_handoff = _fariValidate(_FARI_SCH_6, has_verified_handoff, "has_verified_handoff");
  has_patch_diff_ref = _fariValidate(_FARI_SCH_6, has_patch_diff_ref, "has_patch_diff_ref");
  let _fari_and_44 = false;
  if (has_report_ref) {
    _fari_and_44 = Boolean(has_inspect_action);
  }
  let _fari_and_45 = false;
  if (_fari_and_44) {
    _fari_and_45 = Boolean(has_verified_handoff);
  }
  let _fari_and_46 = false;
  if (_fari_and_45) {
    _fari_and_46 = Boolean(has_patch_diff_ref);
  }
  return _fari_and_46;
}

function should_enable_suggest_decline(has_suggested_id, has_required_agent) {
  has_suggested_id = _fariValidate(_FARI_SCH_6, has_suggested_id, "has_suggested_id");
  has_required_agent = _fariValidate(_FARI_SCH_6, has_required_agent, "has_required_agent");
  let _fari_and_47 = false;
  if (has_suggested_id) {
    _fari_and_47 = Boolean((!(has_required_agent)));
  }
  return _fari_and_47;
}

function routing_discuss_label(is_hosted) {
  is_hosted = _fariValidate(_FARI_SCH_6, is_hosted, "is_hosted");
  let _fari_if_48;
  if (is_hosted) {
    _fari_if_48 = "Discuss in chat";
  } else {
    _fari_if_48 = "Copy profile request";
  }
  return _fari_if_48;
}

globalScope["__nectereSwarmOutcomePolicy"] = Object.freeze({
  FariRuntimeError,
  is_actionable_kind,
  readable_key,
  display_outcome_summary,
  draw_outcome_label,
  toggle_outcome_label,
  first_request_text,
  compute_start_mode,
  start_action_copy,
  is_outcome_enabled,
  is_patch_inspectable,
  should_enable_suggest_decline,
  routing_discuss_label,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  const N = root.__nectere;
  const C = N._swarmInternals;
  const P = root.__nectereSwarmOutcomePolicy;
  const { qs, esc } = N.fmt;
  const clampUtf8 = (v, max) => (N.fmt?._clampUtf8 ? N.fmt._clampUtf8(v, max) : String(v ?? '').slice(0, max));
  const show = (el, yes) => el?.classList.toggle('hidden', !yes);
  const readable = (key) => P.readable_key(clampUtf8(key, 128));
  const line = (key, value) => `<div class="work-row"><span>${esc(key)}</span><strong>${esc(value)}</strong></div>`;
  const btn = (label, action) => `<button type="button" class="btn-secondary btn-sm" data-work="${action}">${esc(label)}</button>`;
  const actionableKind = (kind) => P.is_actionable_kind(clampUtf8(String(kind ?? '').trim().toLowerCase(), 64));
  const actionableCount = (o) => (Array.isArray(o?.attention) ? o.attention.filter((a) => a && a.pending !== false && actionableKind(a?.kind)).length : 0);
  const displaySummary = (o) => {
    const raw = String(o?.summary || '');
    if (raw.length > 500 && (!raw.startsWith('Needs attention · ') || actionableCount(o))) return raw;
    return P.display_outcome_summary(clampUtf8(raw, 512), actionableCount(o), clampUtf8(o?.work || 'unknown', 128));
  };
  const OUTCOME_LIST_CAP = 50;
  let current = '', sequence = 0, lastToken = '', opened = false;
  let delivLimit = OUTCOME_LIST_CAP, evidLimit = OUTCOME_LIST_CAP;
  let boundCloseHost = null;

  function outcomeStamp(sw, o) {
    if (!o) return '';
    const decId = sw?.routing?.decisions?.[0]?.id || '';
    if (o.view_token) return `t:${o.view_token}|${decId}`;
    return [
      sw?.swarm_id || '', sw?.board_seq || 0, sw?.updated_at || '',
      o.work || '', o.verification || '', o.acceptance || '', o.delivery || '',
      o.summary || '', o.subject?.task || '', o.subject?.generation || 0, o.subject?.report_ref || '',
      (o.actions || []).join(','), (o.deliveries || []).length, (o.evidence || []).length,
      (o.attention || []).length, decId,
    ].join('|');
  }

  function onOutcomeClosed() {
    lastToken = '';
    opened = false;
    sequence++;
    delivLimit = OUTCOME_LIST_CAP;
    evidLimit = OUTCOME_LIST_CAP;
    const body = qs('sw-outcome-body');
    if (body) {
      C?.domKeyCache?.delete?.(body);
      body.innerHTML = '';
      body.onclick = null;
    }
    const routing = qs('sw-outcome-routing');
    if (routing) {
      C?.domKeyCache?.delete?.(routing);
      routing.innerHTML = '';
      routing.onclick = null;
      show(routing, false);
    }
    qs('sw-outcome-team')?.setAttribute?.('aria-expanded', 'false');
  }

  function attach(data) {
    if (data?.swarm && data.outcome?.version === 1) {
      data.swarm = { ...data.swarm, outcome: data.outcome, routing: data.routing || null };
    }
  }

  function handoff(sw, id) {
    if (C.isRemoteSwarm?.(sw)) return;
    if (!id || current !== sw.swarm_id) return;
    C.handoff(`/nectere Consider the profile ${JSON.stringify(id)} for the relevant step in swarm ${sw.swarm_id}. Verify availability, scope and reviewer independence. Keep required approvals and permissions.`,
      sw.coordinator_conversation_id || N.api.currentConvId(), 'Review specialist choice');
  }

  function renderProfiles(panel, profiles, onSelect, actionLabel) {
    const inputs = panel.querySelector('[data-filter]');
    const list = panel.querySelector('[data-profiles]');
    let limit = OUTCOME_LIST_CAP;
    let lastTerm = '';
    function filter() {
      const term = inputs.value.trim().toLowerCase();
      if (term !== lastTerm) {
        lastTerm = term;
        limit = OUTCOME_LIST_CAP;
      }
      const matches = profiles.filter(p => !term ||
        [p.id, p.label, p.role, p.purpose, ...(p.signals || [])].join(' ').toLowerCase().includes(term));
      const shown = matches.slice(0, limit);
      const rem = matches.length - shown.length;
      list.innerHTML = `<small>${matches.length} of ${profiles.length} profiles</small>` + shown.map(p =>
        `<details class="work-profile"><summary>${esc(p.label || p.id)}
          <small>${esc(p.role)} · ${esc(p.available ? p.status : 'unavailable')}</small></summary>
          <code>${esc(p.id)}</code><p>${esc(p.purpose)}</p><p>${esc(p.limits)}</p>
          <small>${esc(p.signed_extension ? 'Signed extension' : 'Host profile')} · ${esc(p.source_version || 'Version unavailable')}</small>
          ${p.manual_reason ? `<small>${esc(p.manual_reason)}</small>` : ''}
          ${p.available && p.trusted ? `<button type="button" class="btn-secondary btn-sm" data-profile="${esc(p.id)}">${esc(actionLabel)}</button>` : '<small>Check the installed profile and host policy.</small>'}
        </details>`).join('') +
        (rem > 0 ? `<button type="button" class="btn-secondary btn-sm" data-profiles-more="1">Show more (${rem} remaining)</button>` : '');
    }
    let filterTimer = null;
    inputs.oninput = () => {
      if (filterTimer) clearTimeout(filterTimer);
      filterTimer = setTimeout(() => {
        filterTimer = null;
        if (panel && panel.isConnected === false) return;
        filter();
      }, 120);
    };
    list.onclick = e => {
      const moreBtn = e.target.closest('[data-profiles-more]');
      if (moreBtn && moreBtn.dataset && 'profilesMore' in moreBtn.dataset) {
        e.stopPropagation?.();
        if (filterTimer) { clearTimeout(filterTimer); filterTimer = null; }
        limit += OUTCOME_LIST_CAP;
        filter();
        return;
      }
      const id = e.target.closest('[data-profile]')?.dataset.profile;
      const p = id && profiles.find(p => p.id === id && p.trusted && p.available);
      if (p) onSelect(p);
    };
    filter();
  }

  function firstRequest(goal, profile) {
    return P.first_request_text(
      clampUtf8(String(goal || '').trim(), 2048),
      profile ? clampUtf8(JSON.stringify(profile.id), 512) : '',
      Boolean(profile),
    );
  }

  function bindStart() {
    const goal = qs('start-goal'), send = qs('btn-empty-start-swarm');
    if (!goal || !send || !goal.tagName || String(goal.tagName).toLowerCase() !== 'textarea') return;
    const preview = qs('start-text'), note = qs('start-note'), example = qs('start-example');
    const selected = qs('start-selection'), chooser = qs('start-profiles'), panel = qs('start-inventory');
    // A connection change must not convert a copy click into a send.
    const mode = () => P.compute_start_mode(
      Boolean(N.api.isSidecarHosted()),
      (N.store?.getState?.().health?.data?.ls_connected ?? N.state?.health?.ls_connected) === true,
    );
    let action = mode();
    let profile = null, busy = false, loaded = false, sent = '';
    function update() {
      const prompt = firstRequest(goal.value, profile);
      preview.textContent = prompt || 'Enter a goal to preview the request.';
      action = mode();
      send.disabled = !prompt || busy || (action !== 'copy' && prompt === sent);
      const copy = P.start_action_copy(action, busy, Boolean(sent && sent === prompt));
      send.textContent = copy.button_text;
      note.textContent = copy.note_text;
      example.disabled = !!goal.value.trim() || busy;
      show(selected, !!profile);
      selected.querySelector('span').textContent = profile ? `Consider ${profile.label || profile.id}` : '';
    }
    N.outcome.refreshStart = () => { if (!busy && action !== mode()) update(); };
    goal.oninput = update;
    example.onclick = () => {
      if (goal.value.trim()) return;
      goal.value = goal.dataset?.example || goal.placeholder;
      update();
      goal.focus();
    };
    selected.querySelector('button').onclick = () => {
      profile = null;
      update();
      chooser.querySelector('summary').focus();
    };
    const review = qs('start-preview');
    review.ontoggle = () => { if (review.open) chooser.open = false; };
    chooser.ontoggle = async () => {
      if (chooser.open) review.open = false;
      if (!chooser.open || loaded) return;
      loaded = true;
      panel.textContent = 'Checking installed profiles…';
      try {
        const {profiles} = await N.api.fetch('/api/agents/inventory');
        if (!Array.isArray(profiles)) throw Error('missing inventory');
        panel.innerHTML = '<label>Find a profile<input type="search" data-filter placeholder="Search by task, role or ID"></label><div data-profiles></div>';
        renderProfiles(panel, profiles, p => {
          profile = p;
          chooser.open = false;
          update();
          chooser.querySelector('summary').focus();
        }, 'Consider this profile');
      } catch (_) {
        loaded = false;
        panel.textContent = 'Catalog unavailable. Reopen to retry or continue with the two roles.';
      }
    };
    send.onclick = async () => {
      const prompt = firstRequest(goal.value, profile);
      if (busy || !prompt) return;
      // Host discovery can finish after the view mounts. Never turn a copy
      // action into a send without a second click on the updated label.
      if (action !== mode()) {
        update();
        return;
      }
      if (action !== 'copy' && prompt === sent) return;
      const selectedAction = action;
      busy = true;
      update();
      let manual = false;
      try {
        if (selectedAction === 'start') {
          const created = await N.api.postJson('/_sidecar/new-conversation', {
            message:prompt, title:goal.value.trim().slice(0, 90),
            workspaceUris:N.store?.getState?.().workspace?.uris || N.state?.workspaceUris || [],
          });
          manual = !created?.ok || !created.conversationId;
        } else {
          manual = (await C.handoff(prompt, N.api.currentConvId(), 'Start a reviewed task')) === false;
        }
      } catch (_) { manual = true; }
      finally {
        if (selectedAction !== 'copy') sent = prompt;
        busy = false;
        update();
      }
      if (manual) {
        qs('start-preview').open = true;
        note.textContent = 'Check your chat first. If needed, copy the request from the preview.';
        preview.focus();
      }
    };
    update();
  }

  async function inspect(sw) {
    const panel = qs('sw-outcome-routing');
    const seq = ++sequence;
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/routing`;
    panel.innerHTML = '<p>Checking the local catalog…</p>';
    const remote = Boolean(C.isRemoteSwarm?.(sw));
    const [data, inventory] = await Promise.allSettled([
      N.api.fetch(url),
      remote ? Promise.resolve(null) : N.api.fetch('/api/agents/inventory'),
    ]);
    if (!opened || seq !== sequence || current !== sw.swarm_id) return;
    const view = data.value?.routing;
    const rows = view?.decisions || [];
    const obs = view?.observations || [];
    const profiles = inventory.value?.profiles;
    const memberRows = Object.values(sw.members || {}).filter(m => m && m.role !== 'coordinator');
    let decLimit = OUTCOME_LIST_CAP, obsLimit = OUTCOME_LIST_CAP;
    function renderRoutingBody() {
      const shownRows = rows.slice(0, decLimit);
      const remRows = rows.length - shownRows.length;
      const shownObs = obs.slice(0, obsLimit);
      const remObs = obs.length - shownObs.length;
      panel.innerHTML = memberRows.map(m => line(m.agent || m.role, m.model_label || m.model_enum || m.state)).join('') +
        (view ? `<h3>Profile selection · ${esc(readable(view.mode))}</h3>` : '<p>Routing observations unavailable.</p>') +
        shownRows.map(d => `<details class="work-profile"><summary>${esc(d.task)} · ${d.considered} checked</summary>
          <p>${esc(d.declined ? 'Suggestion declined for these inputs.' : d.reason)}</p>
          ${line('Matched profiles', (d.eligible || []).join(', ') || 'None')}
          ${Object.entries(d.exclusions || {}).map(([code,n]) => line(readable(code), String(n))).join('')}</details>`).join('') +
        (remRows > 0 ? `<button type="button" class="btn-secondary btn-sm" data-routing-more="decisions">Show more (${remRows} remaining)</button>` : '') +
        (obs.length ? `<details class="work-profile"><summary>Recent decisions · ${obs.length}</summary>
          ${shownObs.map(r => line(`${r.considered} checked · ${r.state}`, r.selected || r.recommendation || readable(r.reason))).join('')}
          ${remObs > 0 ? `<button type="button" class="btn-secondary btn-sm" data-routing-more="observations">Show more (${remObs} remaining)</button>` : ''}
          <small>Local observations expire after seven days. A recommendation does not confirm a start.</small></details>` : '') +
        (view?.dropped ? `<small>${view.dropped} observations dropped or evicted</small>` : '') +
        (remote ? '<p class="muted-text">Profile search and handoff are unavailable on remote swarms.</p>'
          : (Array.isArray(profiles) ? '<label class="work-search">Find a profile<input type="search" data-filter placeholder="Search by capability, role or ID"></label><div data-profiles></div>'
            : '<p>No installed inventory was returned. Check the host plugin version.</p>'));
      if (!remote && Array.isArray(profiles)) renderProfiles(panel, profiles, p => handoff(sw, p.id), P.routing_discuss_label(Boolean(N.api.isSidecarHosted?.())));
    }
    panel.onclick = e => {
      const more = e.target.closest?.('[data-routing-more]')?.dataset?.routingMore;
      if (more === 'decisions') { e.stopPropagation?.(); decLimit += OUTCOME_LIST_CAP; renderRoutingBody(); }
      else if (more === 'observations') { e.stopPropagation?.(); obsLimit += OUTCOME_LIST_CAP; renderRoutingBody(); }
    };
    renderRoutingBody();
  }

  function evidenceRow(e) {
    const info = [readable(e.kind), e.scope].filter(Boolean).join(' · ');
    const value = readable(e.state) + (Number.isInteger(e.exit_code) ? ` · exit ${e.exit_code}` : '');
    const refs = [['Reference',e.ref],['Input',e.tree_ref],['Command',e.command_ref],['Output',e.output_ref]];
    return line(info, value) + refs.filter(([,v]) => v).map(([k,v]) => `<code>${k} · ${esc(v)}</code>`).join('');
  }

  async function inspectPatch(sw, o, patch, target, panel) {
    const sub = o.subject;
    const offset = Number(target.dataset.offset || 0);
    // Built by hand so the dashboard also runs in hosts without URLSearchParams (gjs test harness).
    const query = Object.entries({task:sub.task, generation:sub.generation, report_ref:sub.report_ref, ref:patch.ref, offset})
      .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v ?? '')}`).join('&');
    target.disabled = true;
    try {
      const page = await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/outcome/patch?${query}`);
      if (!target.isConnected || current !== sw.swarm_id) return;
      if (page.task !== sub.task || page.generation !== sub.generation || page.ref !== patch.ref ||
          page.report_ref !== sub.report_ref || page.offset !== offset || typeof page.content !== 'string') throw Error('Stale');
      panel.hidden = false;
      panel.textContent = page.content;
      panel.scrollTop = 0;
      if (Number.isSafeInteger(page.next_offset) && page.next_offset > offset) {
        target.dataset.offset = page.next_offset;
        target.textContent = 'Next part';
      } else {
        target.dataset.offset = 0;
        target.textContent = 'Read from start';
      }
      panel.focus();
    } catch (_) {
      panel.hidden = false;
      panel.textContent = 'This submitted patch is unavailable. Check the current report and permissions.';
      target.dataset.offset = 0;
      target.textContent = 'Retry';
    } finally { target.disabled = false; }
  }

  function draw(sw, o, body) {
    const patchRec = o.evidence?.find(e => (e.kind === 'patch' || e.kind === 'diff') && e.ref);
    const patch = P.is_patch_inspectable(
      Boolean(o.subject?.report_ref),
      Boolean(o.actions?.includes('inspect_changes')),
      Boolean(o.evidence?.some(e => e.kind === 'task_handoff' && e.state === 'verified')),
      Boolean(patchRec),
    ) ? patchRec : null;
    const task = o.subject?.task;
    const decision = sw.routing?.decisions?.[0];
    const prior = body.dataset.swarm === sw.swarm_id && body.querySelector('details')?.open;
    body.dataset.swarm = sw.swarm_id;
    const focus = body.contains(document.activeElement) && document.activeElement?.dataset?.work;
    const actionCount = actionableCount(o);
    const label = P.draw_outcome_label(actionCount, clampUtf8(o.delivery, 32), clampUtf8(o.work, 128), clampUtf8(o.acceptance, 128));
    const deliveries = Array.isArray(o.deliveries) ? o.deliveries : [];
    const shownDeliv = deliveries.slice(0, delivLimit);
    const remDeliv = deliveries.length - shownDeliv.length;
    const evidence = Array.isArray(o.evidence) ? o.evidence : [];
    const shownEvid = evidence.slice(0, evidLimit);
    const remEvid = evidence.length - shownEvid.length;
    body.innerHTML = `<div class="work-label">${esc(label)}</div>
      <h2>${esc(displaySummary(o))}</h2>
      ${o.subject?.description ? `<p>${esc(o.subject.description)}</p>` : ''}
      ${actionCount ? btn(`Review pending decisions (${actionCount})`, 'attention') : ''}
      ${line('Acceptance', readable(o.acceptance))}${line('Verification', readable(o.verification))}
      ${o.delivery ? line('Delivery', readable(o.delivery)) : ''}
      ${shownDeliv.map(d => line(d.target + (d.required == null ? '' : d.required ? ' · required' : ' · optional'), readable(d.state)) +
        (d.observed_at && d.state === 'observed' ? `<small>${esc(d.observed_at)} · ${d.expected_input_ref ? 'Matched planned input' : 'Destination activity only'}</small>` : '')).join('')}
      ${remDeliv > 0 ? btn(`Show more (${remDeliv} remaining)`, 'more-deliveries') : ''}
      ${evidence.length ? `<details class="work-profile" ${prior ? 'open' : ''}><summary>Evidence for this result</summary>
        ${shownEvid.map(evidenceRow).join('')}
        ${remEvid > 0 ? btn(`Show more (${remEvid} remaining)`, 'more-evidence') : ''}
        ${patch ? '<pre hidden tabindex="0" aria-label="Submitted patch" data-patch></pre>' + btn('Read submitted patch', 'patch') : ''}
        </details>` : ''}
      ${task ? btn(`Inspect ${task}`, 'task') : ''}
      ${decision ? `<div class="work-advice"><strong>${esc(decision.suggested_id || 'Profile unavailable')}</strong>
        <p>${esc(decision.task)} · ${esc(decision.reason)}</p>${!C.isRemoteSwarm?.(sw) && P.should_enable_suggest_decline(Boolean(decision.suggested_id), Boolean(sw.tasks?.[decision.task]?.required_agent))
          ? btn(P.routing_discuss_label(Boolean(N.api.isSidecarHosted?.())), 'suggest') + btn('Keep current team', 'decline') : ''}</div>` : ''}`;
    if (focus) Array.from(body.querySelectorAll('[data-work]')).find(b => b.dataset.work === focus)?.focus();
    body.onclick = async e => {
      const target = e.target.closest('[data-work]');
      if (!target || sw.swarm_id !== current) return;
      switch (target.dataset.work) {
        case 'more-deliveries': e.stopPropagation?.(); delivLimit += OUTCOME_LIST_CAP; draw(sw, o, body); break;
        case 'more-evidence': e.stopPropagation?.(); evidLimit += OUTCOME_LIST_CAP; draw(sw, o, body); break;
        case 'patch': await inspectPatch(sw, o, patch, target, body.querySelector('[data-patch]')); break;
        case 'attention': {
          e.stopPropagation?.();
          qs('sw-outcome').close();
          if (typeof N.ui?.setBlockersPanelOpen === 'function') {
            N.ui.setBlockersPanelOpen(true, { focus: true });
          } else {
            const region = qs('swarm-blockers');
            region?.scrollIntoView({block:'nearest'});
            region?.querySelector('input, button')?.focus();
          }
          break;
        }
        case 'task':
          qs('sw-outcome').close();
          C.selectAndFocusSwarmTask(sw, task);
          break;
        case 'suggest':
          if (C.isRemoteSwarm?.(sw)) return;
          handoff(sw, decision.suggested_id);
          break;
        case 'decline': {
          if (C.isRemoteSwarm?.(sw)) return;
          target.disabled = true;
          try {
            await N.api.fetch(`/api/swarms/${encodeURIComponent(current)}/routing/decline`, {
              method:'POST', body:JSON.stringify({id:decision.id})
            });
          } catch (_) { N.ui?.showToast?.('The recommendation could not be dismissed. Refreshing.', {variant:'warn'}); }
          finally { target.disabled = false; C.refreshSwarmView({abortInFlight:true}); }
        }
      }
    };
  }

  function render(sw, v, scope) {
    const host = qs('sw-outcome'), toggle = qs('sw-outcome-toggle');
    if (!host || !toggle) return;
    if (boundCloseHost !== host) {
      boundCloseHost = host;
      host.addEventListener?.('close', onOutcomeClosed);
    }
    const o = sw?.outcome;
    const id = sw?.swarm_id || '';
    const enabled = P.is_outcome_enabled(Number(o?.version || 0) | 0, clampUtf8(scope, 32), Boolean(v.pendingDeepLinkTask));
    show(toggle, enabled);
    if (current !== id || !enabled) {
      if (host.open) host.close();
      current = id;
      onOutcomeClosed();
    }
    if (!enabled) {
      if (typeof toggle.classList?.remove === 'function') toggle.classList.remove('is-result-ready');
      else toggle.classList?.toggle?.('is-result-ready', false);
      if (toggle.dataset) delete toggle.dataset.outcomeState;
      return;
    }
    const why = qs('sw-outcome-team');
    const label = P.toggle_outcome_label(actionableCount(o), clampUtf8(o.work, 64), clampUtf8(o.acceptance, 64));
    const isResultReady = label === 'Result';
    toggle.textContent = label;
    toggle.classList?.toggle?.('is-result-ready', isResultReady);
    if (toggle.dataset) toggle.dataset.outcomeState = isResultReady ? 'result' : 'progress';
    toggle.title = displaySummary(o) || 'Plan progress';
    toggle.onclick = () => {
      host.showModal();
      const stamp = outcomeStamp(sw, o);
      const body = qs('sw-outcome-body');
      if (body && (stamp !== lastToken || !body.innerHTML)) {
        draw(sw, o, body);
        lastToken = stamp;
      }
    };
    why.onclick = () => {
      opened = !opened;
      why.setAttribute('aria-expanded', String(opened));
      show(qs('sw-outcome-routing'), opened);
      if (opened) inspect(sw);
    };
    if (!host.open) {
      if (lastToken) onOutcomeClosed();
      return;
    }
    const stamp = outcomeStamp(sw, o);
    if (stamp !== lastToken) {
      draw(sw, o, qs('sw-outcome-body'));
      lastToken = stamp;
    }
    show(qs('sw-outcome-routing'), opened);
    why.setAttribute('aria-expanded', String(opened));
  }

  N._outcomeLoaded = true;
  N.outcome = { attach, render, bindStart, onOutcomeClosed };
  if (N.swarm) N.swarm.onOutcomeClosed = onOutcomeClosed;
})(typeof window !== 'undefined' ? window : globalThis);
