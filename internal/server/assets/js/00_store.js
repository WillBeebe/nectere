/* BEGIN faric app -experimental-app -profile js -global __nectereStorePolicy 00_store_policy.fari */
// Source SHA256: 604570662cbd3ad8605a11baa1a9334c17b95e2ab5326e7b031ee918d3c5e3d6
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

const _FARI_SCH_0 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_2 = {"kind":"Bool"};
const _FARI_SCH_3 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_4 = {"kind":"Int32"};

const _FARI_TYPES = Object.create(null);

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function floor_i32(x) {
  const t = _fariCastNumeric(x, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_1 = _fariCastNumeric(t, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  let _fari_if_2;
  if (_fariFloatRel(">", _fari_op_1, x, "canonical")) {
    const _fari_op_3 = t;
    _fari_if_2 = _fariIntSub("Int32", _fari_op_3, 1, "checked");
  } else {
    _fari_if_2 = t;
  }
  return _fari_if_2;
}

function round_pos_i32(x) {
  const _fari_op_4 = x;
  let _fari_if_5;
  if (_fariFloatRel("<=", _fari_op_4, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_5 = 0;
  } else {
    const _fari_op_6 = x;
    const _fari_call_7 = floor_i32(_fariFloatGuard((_fari_op_6) + (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject"));
    _fari_if_5 = _fari_call_7;
  }
  return _fari_if_5;
}

function normalize_subtab(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_8 = clean;
  let _fari_mr_9 = undefined;
  let _fari_mmatched_10 = false;
  if (!_fari_mmatched_10) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_8, "overview")) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "overview";
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_8, "board")) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "board";
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_8, "members")) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "members";
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_8, "proofs")) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "proofs";
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_8, "blackboard")) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "blackboard";
      }
    }
  }
  if (!_fari_mmatched_10) {
    if (true) {
      if (true) {
        _fari_mmatched_10 = true;
        _fari_mr_9 = "overview";
      }
    }
  }
  if (!_fari_mmatched_10) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_9;
}

function normalize_board_kind(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_11 = clean;
  let _fari_mr_12 = undefined;
  let _fari_mmatched_13 = false;
  if (!_fari_mmatched_13) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_11, "all")) {
      if (true) {
        _fari_mmatched_13 = true;
        _fari_mr_12 = "all";
      }
    }
  }
  if (!_fari_mmatched_13) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_11, "commitment")) {
      if (true) {
        _fari_mmatched_13 = true;
        _fari_mr_12 = "commitment";
      }
    }
  }
  if (!_fari_mmatched_13) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_11, "chat")) {
      if (true) {
        _fari_mmatched_13 = true;
        _fari_mr_12 = "chat";
      }
    }
  }
  if (!_fari_mmatched_13) {
    if (true) {
      if (true) {
        _fari_mmatched_13 = true;
        _fari_mr_12 = "all";
      }
    }
  }
  if (!_fari_mmatched_13) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_12;
}

function normalize_bb_kind(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_14 = clean;
  let _fari_mr_15 = undefined;
  let _fari_mmatched_16 = false;
  if (!_fari_mmatched_16) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_14, "contract")) {
      if (true) {
        _fari_mmatched_16 = true;
        _fari_mr_15 = "contract";
      }
    }
  }
  if (!_fari_mmatched_16) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_14, "hazard")) {
      if (true) {
        _fari_mmatched_16 = true;
        _fari_mr_15 = "hazard";
      }
    }
  }
  if (!_fari_mmatched_16) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_14, "finding")) {
      if (true) {
        _fari_mmatched_16 = true;
        _fari_mr_15 = "finding";
      }
    }
  }
  if (!_fari_mmatched_16) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_14, "interface_reservation")) {
      if (true) {
        _fari_mmatched_16 = true;
        _fari_mr_15 = "interface_reservation";
      }
    }
  }
  if (!_fari_mmatched_16) {
    if (true) {
      if (true) {
        _fari_mmatched_16 = true;
        _fari_mr_15 = "";
      }
    }
  }
  if (!_fari_mmatched_16) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_15;
}

function normalize_switcher_filter(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_17 = clean;
  let _fari_mr_18 = undefined;
  let _fari_mmatched_19 = false;
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "all")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "all";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "local")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "local";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "issues")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "issues";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "done")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "done";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "archived")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "archived";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (true) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "all";
      }
    }
  }
  if (!_fari_mmatched_19) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_18;
}

function normalize_graph_scope(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_op_20 = clean;
  let _fari_if_21;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_20, "workspace")) {
    _fari_if_21 = "workspace";
  } else {
    _fari_if_21 = "swarm";
  }
  return _fari_if_21;
}

function normalize_ws_graph_layout(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_op_22 = clean;
  let _fari_if_23;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_22, "metro")) {
    _fari_if_23 = "metro";
  } else {
    _fari_if_23 = "portals";
  }
  return _fari_if_23;
}

function normalize_model_icon_pack(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_24 = clean;
  let _fari_mr_25 = undefined;
  let _fari_mmatched_26 = false;
  if (!_fari_mmatched_26) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_24, "elements")) {
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = "elements";
      }
    }
  }
  if (!_fari_mmatched_26) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_24, "physics")) {
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = "physics";
      }
    }
  }
  if (!_fari_mmatched_26) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_24, "text")) {
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = "text";
      }
    }
  }
  if (!_fari_mmatched_26) {
    if (true) {
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = "physics";
      }
    }
  }
  if (!_fari_mmatched_26) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_25;
}

function normalize_mesh_placement_policy(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_27 = clean;
  let _fari_mr_28 = undefined;
  let _fari_mmatched_29 = false;
  if (!_fari_mmatched_29) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_27, "auto_resource")) {
      if (true) {
        _fari_mmatched_29 = true;
        _fari_mr_28 = "auto_resource";
      }
    }
  }
  if (!_fari_mmatched_29) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_27, "prefer_mesh")) {
      if (true) {
        _fari_mmatched_29 = true;
        _fari_mr_28 = "prefer_mesh";
      }
    }
  }
  if (!_fari_mmatched_29) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_27, "local_only")) {
      if (true) {
        _fari_mmatched_29 = true;
        _fari_mr_28 = "local_only";
      }
    }
  }
  if (!_fari_mmatched_29) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_27, "mesh_only")) {
      if (true) {
        _fari_mmatched_29 = true;
        _fari_mr_28 = "mesh_only";
      }
    }
  }
  if (!_fari_mmatched_29) {
    if (true) {
      if (true) {
        _fari_mmatched_29 = true;
        _fari_mr_28 = "";
      }
    }
  }
  if (!_fari_mmatched_29) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_28;
}

function effective_mesh_placement_policy(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_call_30 = normalize_mesh_placement_policy(clean);
  const norm = _fari_call_30;
  const _fari_op_31 = norm;
  let _fari_if_32;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_31, "")) {
    _fari_if_32 = "auto_resource";
  } else {
    _fari_if_32 = norm;
  }
  return _fari_if_32;
}

function normalize_graph_orientation(upper) {
  upper = _fariValidate(_FARI_SCH_1, upper, "upper");
  const _fari_op_33 = upper;
  let _fari_if_34;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_33, "LR")) {
    _fari_if_34 = "LR";
  } else {
    _fari_if_34 = "TD";
  }
  return _fari_if_34;
}

function normalize_progress_style(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_35 = clean;
  let _fari_mr_36 = undefined;
  let _fari_mmatched_37 = false;
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "studio")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "studio";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "breakout")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "pulse")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "pulse";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "equalizer")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "equalizer";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "hatch")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "hatch";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_35, "charge")) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "charge";
      }
    }
  }
  if (!_fari_mmatched_37) {
    if (true) {
      if (true) {
        _fari_mmatched_37 = true;
        _fari_mr_36 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_37) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_36;
}

function normalize_graph_bg_theme(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_38 = clean;
  let _fari_mr_39 = undefined;
  let _fari_mmatched_40 = false;
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "kr")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "krypton";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "krypton")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "krypton";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "h")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "hydrogen";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "hydrogen")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "hydrogen";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "he")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "helium";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "helium")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "helium";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "ne")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "neon";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "neon")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "neon";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "ti")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "titanium")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "ar")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "argon";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "argon")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "argon";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "off")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "off";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "static")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "off";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_38, "none")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "off";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (true) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_40) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_39;
}

function normalize_graph_bg_texture(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_ms_41 = clean;
  let _fari_mr_42 = undefined;
  let _fari_mmatched_43 = false;
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "strokes")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "default")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "flow")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "ascii")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "ascii";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "braille")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "braille";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "hex")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "hex";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "binary")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "hex";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "katakana")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "katakana";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "matrix")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "katakana";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "circuit")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "circuit";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "halftone")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "halftone";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "dots")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "halftone";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "blocks")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "blocks";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "runes")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "runes";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "topo")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "topo";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "contour")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "topo";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_41, "contours")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "topo";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (true) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "ascii";
      }
    }
  }
  if (!_fari_mmatched_43) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_42;
}

function normalize_graph_state_pools(clean) {
  clean = _fariValidate(_FARI_SCH_1, clean, "clean");
  const _fari_ms_44 = clean;
  let _fari_mr_45 = undefined;
  let _fari_mmatched_46 = false;
  if (!_fari_mmatched_46) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_44, "false")) {
      if (true) {
        _fari_mmatched_46 = true;
        _fari_mr_45 = false;
      }
    }
  }
  if (!_fari_mmatched_46) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_44, "0")) {
      if (true) {
        _fari_mmatched_46 = true;
        _fari_mr_45 = false;
      }
    }
  }
  if (!_fari_mmatched_46) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_44, "off")) {
      if (true) {
        _fari_mmatched_46 = true;
        _fari_mr_45 = false;
      }
    }
  }
  if (!_fari_mmatched_46) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_44, "no")) {
      if (true) {
        _fari_mmatched_46 = true;
        _fari_mr_45 = false;
      }
    }
  }
  if (!_fari_mmatched_46) {
    if (true) {
      if (true) {
        _fari_mmatched_46 = true;
        _fari_mr_45 = true;
      }
    }
  }
  if (!_fari_mmatched_46) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_45;
}

function normalize_plasma_brightness(has_val, n, finite) {
  has_val = _fariValidate(_FARI_SCH_2, has_val, "has_val");
  n = _fariValidate(_FARI_SCH_3, n, "n");
  finite = _fariValidate(_FARI_SCH_2, finite, "finite");
  let _fari_or_47 = true;
  if (!((!(has_val)))) {
    _fari_or_47 = Boolean((!(finite)));
  }
  let _fari_or_48 = true;
  if (!(_fari_or_47)) {
    const _fari_op_49 = n;
    _fari_or_48 = Boolean(_fariFloatRel("<=", _fari_op_49, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  if (_fari_or_48) {
    return 100;
  }
  const _fari_call_50 = round_pos_i32(n);
  const r = _fari_call_50;
  const _fari_op_51 = r;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_51, 20) < 0)) {
    return 20;
  }
  const _fari_op_52 = r;
  if ((_fariCmpTyped(_FARI_SCH_4, _fari_op_52, 200) > 0)) {
    return 200;
  }
  return r;
}

function normalize_ui_scale(clean) {
  clean = _fariValidate(_FARI_SCH_0, clean, "clean");
  const _fari_op_53 = clean;
  let _fari_or_54 = true;
  if (!(_fariEqTyped(_FARI_SCH_0, _fari_op_53, "100"))) {
    const _fari_op_55 = clean;
    _fari_or_54 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_55, "125"));
  }
  let _fari_or_56 = true;
  if (!(_fari_or_54)) {
    const _fari_op_57 = clean;
    _fari_or_56 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_57, "150"));
  }
  if (_fari_or_56) {
    const _fari_op_58 = clean;
    return _fariStrByteSlice(_fari_op_58, 0n, 16n, 0, 16, "plain", null);
  }
  return "auto";
}

globalScope["__nectereStorePolicy"] = Object.freeze({
  FariRuntimeError,
  normalize_subtab,
  normalize_board_kind,
  normalize_bb_kind,
  normalize_switcher_filter,
  normalize_graph_scope,
  normalize_ws_graph_layout,
  normalize_model_icon_pack,
  normalize_mesh_placement_policy,
  effective_mesh_placement_policy,
  normalize_graph_orientation,
  normalize_progress_style,
  normalize_graph_bg_theme,
  normalize_graph_bg_texture,
  normalize_graph_state_pools,
  normalize_plasma_brightness,
  normalize_ui_scale,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const P = root.__nectereStorePolicy;

  const USAGE_CACHE_MAX = 16;
  const USAGE_CACHE_MAX_BYTES = 1 * 1024 * 1024;
  const ACTIVE_CACHE_MAX = 16;
  const ACTIVE_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const CHILD_CACHE_MAX = 16;
  const CHILD_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const BOARD_SWARM_MAX = 8;
  const BOARD_MAX_BYTES = 4 * 1024 * 1024;
  const BLACKBOARD_SWARM_MAX = 8;
  const BLACKBOARD_MAX_BYTES = 2 * 1024 * 1024;
  const PROOFS_SWARM_MAX = 4;
  const PROOFS_MAX_BYTES = 2 * 1024 * 1024;
  const TREE_ROOT_MAX = 8;
  const TREE_ROOT_MAX_BYTES = 1 * 1024 * 1024;
  const BOARD_MAX_ENTRIES = 600;
  const BOARD_MAX_ENTRIES_HARD = 1200;
  const BLACKBOARD_MAX_ENTRIES = 300;
  const WS_EVENTS_MAX = 200;
  const MAX_REENTRANT_PASSES = 64;

  const GRAPH_BG_TEXTURE_STORAGE_KEY = 'nectere.graphBgTexture';
  const GRAPH_STATE_POOLS_STORAGE_KEY = 'nectere.graphStatePools';
  const MIN_PLASMA_BRIGHTNESS = 20;
  const MAX_PLASMA_BRIGHTNESS = 200;
  const DEFAULT_PLASMA_BRIGHTNESS = 100;
  const VALID_SUBTABS = new Set(['overview', 'board', 'members', 'proofs', 'blackboard']);
  const VALID_BOARD_KINDS = new Set(['all', 'commitment', 'chat']);
  const VALID_BB_KINDS = new Set(['', 'contract', 'hazard', 'finding', 'interface_reservation']);
  const VALID_SWITCHER_FILTERS = new Set(['all', 'local', 'issues', 'done', 'archived']);
  const WS_GRAPH_LAYOUT_STORAGE_KEY = 'nectere.wsGraphLayout';

  const EMPTY_ARR = Object.freeze([]);
  const EMPTY_OBJ = Object.freeze({});
  const EMPTY_BOARD = Object.freeze({
    entries: EMPTY_ARR,
    headSeq: 0,
    loaded: false,
    loading: false,
    error: '',
    kind: 'all',
    channel: '',
    thread: '',
    filterText: '',
    showAll: false,
    autoScroll: true,
  });
  const EMPTY_BLACKBOARD = Object.freeze({
    entries: EMPTY_ARR,
    count: null,
    loaded: false,
    loading: false,
    fetchKey: '',
    fetchAt: 0,
    kind: '',
    includeAncestors: null,
    filterText: '',
    expandedIds: EMPTY_ARR,
  });
  const EMPTY_PROOFS = Object.freeze({
    report: null,
    hasRaw: false,
    loading: false,
    error: '',
    expandedIndices: EMPTY_ARR,
  });
  const ZERO_SUBTAB_COUNTS = Object.freeze({ board: 0, members: 0, proofs: 0, blackboard: 0 });

  function hasOwn(obj, key) {
    return Boolean(obj) && Object.prototype.hasOwnProperty.call(obj, key);
  }

  function safeStorageGet(key) {
    try {
      return root.localStorage?.getItem(key) ?? null;
    } catch (_) {
      return null;
    }
  }

  function safeStorageSet(key, val) {
    try {
      if (root.localStorage && typeof root.localStorage.setItem === 'function') {
        root.localStorage.setItem(key, String(val));
      }
    } catch (_) {
      // Ignore storage quota or sandbox errors cleanly.
    }
  }

  const _clampUtf8 = (v, max) => {
    const raw = String(v ?? ''), s = /[\uD800-\uDFFF]/.test(raw) ? raw.replace(/[\uD800-\uDBFF][\uDC00-\uDFFF]|[\uD800-\uDFFF]/g, (m) => (m.length === 2 ? m : '\uFFFD')) : raw;
    if (s.length * 3 <= max) return s;
    let b = 0, i = 0; for (; i < s.length; i++) { const c = s.charCodeAt(i), k = c < 0x80 ? 1 : c < 0x800 ? 2 : (c >= 0xd800 && c <= 0xdbff) ? 4 : 3; if (b + k > max) break; b += k; if (k === 4) i++; } return s.slice(0, i);
  };
  const _lo32 = (v) => _clampUtf8(String(v ?? '').trim().toLowerCase(), 32);
  const normalizeGraphScope = (scope) => P.normalize_graph_scope(_lo32(scope));
  const normalizeWsGraphLayout = (layout) => P.normalize_ws_graph_layout(_lo32(layout));

  function readBootParams() {
    try {
      const sr = (typeof root.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && root.__ANTIGRAVITY_SIDECAR_SEARCH__)
        || root.location?.search || '';
      if (!sr || typeof URLSearchParams !== 'function') {
        return { swarmId: '', subTab: 'overview', taskName: '' };
      }
      const p = new URLSearchParams(sr.startsWith('?') ? sr : `?${sr}`);
      return {
        swarmId: String(p.get('swarm') || p.get('swarm_id') || '').trim(),
        subTab: P.normalize_subtab(_lo32(p.get('subtab') || p.get('tab'))),
        taskName: String(p.get('task') || '').trim(),
      };
    } catch (_) {
      return { swarmId: '', subTab: 'overview', taskName: '' };
    }
  }

  const normalizeModelIconPack = (pack) => P.normalize_model_icon_pack(_lo32(pack));
  const normalizeMeshPlacementPolicy = (policy) => P.normalize_mesh_placement_policy(_lo32(policy));
  const normalizeGraphOrientation = (orient) => P.normalize_graph_orientation(_clampUtf8(String(orient || '').trim().toUpperCase(), 16));
  const normalizeProgressStyle = (style) => P.normalize_progress_style(_lo32(style));
  const normalizeGraphBgTheme = (theme) => P.normalize_graph_bg_theme(_lo32(theme));
  const normalizeGraphBgTexture = (texture) => P.normalize_graph_bg_texture(_lo32(texture));
  function normalizeGraphStatePools(val) {
    if (typeof val === 'boolean') return val;
    if (val === 0) return false;
    return P.normalize_graph_state_pools(_clampUtf8(String(val ?? '').trim().toLowerCase(), 16));
  }
  function normalizePlasmaBrightness(val) {
    const has = val !== null && val !== undefined && val !== '';
    const n = Number(typeof val === 'string' ? val.trim().replace(/%$/, '') : val);
    return P.normalize_plasma_brightness(has, Number.isFinite(n) ? n : 0, Number.isFinite(n));
  }
  const normalizeUIScale = (val) => P.normalize_ui_scale(_clampUtf8(String(val ?? '').trim().toLowerCase().replace(/%$/, '').trim(), 32));

  function shallowEqual(a, b) {
    if (Object.is(a, b)) return true;
    if (typeof a !== 'object' || a === null || typeof b !== 'object' || b === null) return false;
    if (Array.isArray(a) || Array.isArray(b)) {
      if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
      for (let i = 0; i < a.length; i += 1) {
        if (!Object.is(a[i], b[i])) return false;
      }
      return true;
    }
    if (a instanceof Set || b instanceof Set) {
      if (!(a instanceof Set) || !(b instanceof Set) || a.size !== b.size) return false;
      for (const v of a) if (!b.has(v)) return false;
      return true;
    }
    if (a instanceof Map || b instanceof Map) {
      if (!(a instanceof Map) || !(b instanceof Map) || a.size !== b.size) return false;
      for (const [k, v] of a) {
        if (!b.has(k) || !Object.is(v, b.get(k))) return false;
      }
      return true;
    }
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) return false;
    for (let i = 0; i < keysA.length; i += 1) {
      const k = keysA[i];
      if (!hasOwn(b, k) || !Object.is(a[k], b[k])) return false;
    }
    return true;
  }

  function createSelector(inputSelectors, resultFn) {
    const deps = Array.isArray(inputSelectors) ? inputSelectors : [inputSelectors];
    let hasCached = false;
    let lastArgs = null;
    let lastResult = undefined;
    return function memoizedSelector(state, arg) {
      const nextArgs = new Array(deps.length);
      let changed = !hasCached;
      for (let i = 0; i < deps.length; i += 1) {
        const val = deps[i](state, arg);
        nextArgs[i] = val;
        if (!changed && !Object.is(val, lastArgs[i])) changed = true;
      }
      if (!changed) return lastResult;
      lastArgs = nextArgs;
      lastResult = resultFn(...nextArgs);
      hasCached = true;
      return lastResult;
    };
  }

  // --- Action Types & Action Creators ---
  const TYPES = Object.freeze({
    SWARMS_LOADED: 'SWARMS_LOADED',
    SWARM_SUMMARY_PATCHED: 'SWARM_SUMMARY_PATCHED',
    CHILD_SWARM_CACHED: 'CHILD_SWARM_CACHED',
    CHILD_SWARM_CACHE_CLEARED: 'CHILD_SWARM_CACHE_CLEARED',

    SWARM_SELECTED: 'SWARM_SELECTED',
    CHAT_SWARM_RESOLVED: 'CHAT_SWARM_RESOLVED',
    AUTO_FOLLOW_CONV_SET: 'AUTO_FOLLOW_CONV_SET',
    ITEM_SELECTED: 'ITEM_SELECTED',
    DEEP_LINK_TASK_SET: 'DEEP_LINK_TASK_SET',
    DEEP_LINK_TASK_CONSUMED: 'DEEP_LINK_TASK_CONSUMED',

    SWARM_DETAIL_LOADED: 'SWARM_DETAIL_LOADED',
    SWARM_DELTA_APPLIED: 'SWARM_DELTA_APPLIED',
    ACTIVE_SWARM_CLEARED: 'ACTIVE_SWARM_CLEARED',
    COLD_CACHES_PRUNED: 'COLD_CACHES_PRUNED',

    BOARD_LOADED: 'BOARD_LOADED',
    BOARD_DELTA_APPENDED: 'BOARD_DELTA_APPENDED',
    BOARD_FILTER_CHANGED: 'BOARD_FILTER_CHANGED',
    BOARD_CLEARED: 'BOARD_CLEARED',

    BLACKBOARD_LOADING_SET: 'BLACKBOARD_LOADING_SET',
    BLACKBOARD_LOADED: 'BLACKBOARD_LOADED',
    BLACKBOARD_SSE_EVENT: 'BLACKBOARD_SSE_EVENT',
    BLACKBOARD_FILTER_CHANGED: 'BLACKBOARD_FILTER_CHANGED',
    BLACKBOARD_ENTRY_TOGGLED: 'BLACKBOARD_ENTRY_TOGGLED',
    BLACKBOARD_EXPANDED_SET: 'BLACKBOARD_EXPANDED_SET',

    USAGE_LOADED: 'USAGE_LOADED',
    USAGE_CACHE_SET: 'USAGE_CACHE_SET',
    USAGE_CACHE_TOUCH: 'USAGE_CACHE_TOUCH',
    USAGE_CACHE_DELETE: 'USAGE_CACHE_DELETE',
    USAGE_CACHE_CLEAR: 'USAGE_CACHE_CLEAR',
    USAGE_UNSCOPED_SET: 'USAGE_UNSCOPED_SET',

    PROOFS_LOADING_SET: 'PROOFS_LOADING_SET',
    PROOFS_LOADED: 'PROOFS_LOADED',
    PROOFS_CLEARED: 'PROOFS_CLEARED',
    PROOF_EXPANDED_TOGGLED: 'PROOF_EXPANDED_TOGGLED',
    PROOF_EXPANDED_SET: 'PROOF_EXPANDED_SET',

    TREE_LOADED: 'TREE_LOADED',
    TREE_CLEARED: 'TREE_CLEARED',

    WORKSPACE_URIS_SET: 'WORKSPACE_URIS_SET',
    WORKSPACES_LOADED: 'WORKSPACES_LOADED',
    WORKSPACE_ACTIVE_REPORT_SET: 'WORKSPACE_ACTIVE_REPORT_SET',
    WORKSPACE_PEERS_OPEN_SET: 'WORKSPACE_PEERS_OPEN_SET',
    WORKSPACE_EVENTS_LOADED: 'WORKSPACE_EVENTS_LOADED',
    WORKSPACE_GRAPH_LOADING: 'WORKSPACE_GRAPH_LOADING',
    WORKSPACE_GRAPH_LOADED: 'WORKSPACE_GRAPH_LOADED',
    WORKSPACE_GRAPH_FAILED: 'WORKSPACE_GRAPH_FAILED',

    MESH_LOADED: 'MESH_LOADED',
    MESH_ERROR: 'MESH_ERROR',

    HEALTH_LOADED: 'HEALTH_LOADED',
    MODELS_LOADED: 'MODELS_LOADED',
    STREAM_MODE_SET: 'STREAM_MODE_SET',
    SYNC_SUCCEEDED: 'SYNC_SUCCEEDED',
    SYNC_FAILED: 'SYNC_FAILED',
    AUTH_EXPIRED_SET: 'AUTH_EXPIRED_SET',
    OUTAGE_SET: 'OUTAGE_SET',

    PREFS_LOADED: 'PREFS_LOADED',
    PREFS_UPDATED: 'PREFS_UPDATED',
    PREFS_SSE_EVENT: 'PREFS_SSE_EVENT',

    UI_SUBTAB_SET: 'UI_SUBTAB_SET',
    UI_UPDATED: 'UI_UPDATED',
    GRAPH_SCOPE_SET: 'GRAPH_SCOPE_SET',
    WS_GRAPH_LAYOUT_SET: 'WS_GRAPH_LAYOUT_SET',
    WS_GRAPH_FOCUS_SET: 'WS_GRAPH_FOCUS_SET',
    ATTENTION_DRAFT_SET: 'ATTENTION_DRAFT_SET',
    ATTENTION_DRAFT_DELETED: 'ATTENTION_DRAFT_DELETED',
    ATTENTION_DRAFTS_SET: 'ATTENTION_DRAFTS_SET',
    ATTENTION_DRAFTS_PRUNED: 'ATTENTION_DRAFTS_PRUNED',
    MEMBER_EXPANDED_TOGGLED: 'MEMBER_EXPANDED_TOGGLED',
    MEMBER_EXPANDED_SET: 'MEMBER_EXPANDED_SET',
    TREE_NODE_COLLAPSED_TOGGLED: 'TREE_NODE_COLLAPSED_TOGGLED',
    TREE_NODE_COLLAPSED_SET: 'TREE_NODE_COLLAPSED_SET',
    SUBSWARM_EXPANDED_SET: 'SUBSWARM_EXPANDED_SET',
    SUBSWARM_EXPANDED_CLEARED: 'SUBSWARM_EXPANDED_CLEARED',
    LAST_BRANCH_EXPANDED_SET: 'LAST_BRANCH_EXPANDED_SET',
    LAST_BRANCH_EXPANDED_CLEARED: 'LAST_BRANCH_EXPANDED_CLEARED',
    FOLDED_DONE_TOGGLED: 'FOLDED_DONE_TOGGLED',
    FOLDED_DONE_SET: 'FOLDED_DONE_SET',

    HYDRATE_LEGACY_STATE: 'HYDRATE_LEGACY_STATE',
  });

  const actions = {
    types: TYPES,
    ...TYPES,

    swarmsLoaded: (swarms, opts = {}) => ({ type: TYPES.SWARMS_LOADED, swarms, ...opts }),
    swarmSummaryPatched: (swarmId, patch) => ({ type: TYPES.SWARM_SUMMARY_PATCHED, swarmId, patch }),
    childSwarmCached: (childId, entry) => ({ type: TYPES.CHILD_SWARM_CACHED, childId, entry }),
    childSwarmCacheCleared: () => ({ type: TYPES.CHILD_SWARM_CACHE_CLEARED }),

    swarmSelected: (swarmId, opts = {}) => ({ type: TYPES.SWARM_SELECTED, swarmId, ...opts }),
    chatSwarmResolved: (chatSwarmId, opts = {}) => ({ type: TYPES.CHAT_SWARM_RESOLVED, chatSwarmId, ...opts }),
    autoFollowConvSet: (autoFollowConv) => ({ type: TYPES.AUTO_FOLLOW_CONV_SET, autoFollowConv: Boolean(autoFollowConv) }),
    itemSelected: (selectedItem) => ({ type: TYPES.ITEM_SELECTED, selectedItem: selectedItem || null }),
    deepLinkTaskSet: (taskName) => ({ type: TYPES.DEEP_LINK_TASK_SET, taskName: String(taskName || '') }),
    deepLinkTaskConsumed: () => ({ type: TYPES.DEEP_LINK_TASK_CONSUMED }),

    swarmDetailLoaded: (swarm, readyTasks = [], opts = {}) => ({
      type: TYPES.SWARM_DETAIL_LOADED, swarm: swarm || null, readyTasks: Array.isArray(readyTasks) ? readyTasks : [], ...opts,
    }),
    swarmDeltaApplied: (swarmId, delta, meta = {}) => {
      if (swarmId && typeof swarmId === 'object' && !Array.isArray(swarmId)) {
        const d = swarmId;
        const m = (delta && typeof delta === 'object') ? delta : {};
        return { type: TYPES.SWARM_DELTA_APPLIED, swarmId: String(d.swarm_id || m.swarmId || m.swarm_id || ''), delta: d, ...m };
      }
      return { type: TYPES.SWARM_DELTA_APPLIED, swarmId: String(swarmId || delta?.swarm_id || ''), delta: delta || null, ...(meta || {}) };
    },
    activeSwarmCleared: () => ({ type: TYPES.ACTIVE_SWARM_CLEARED }),
    coldCachesPruned: (opts = {}) => ({ type: TYPES.COLD_CACHES_PRUNED, ...(opts || {}) }),

    boardLoaded: (swarmId, entries, headSeq, opts = {}) => ({ type: TYPES.BOARD_LOADED, swarmId, entries, headSeq, ...opts }),
    boardDeltaAppended: (swarmId, entries, headSeq, opts = {}) => ({ type: TYPES.BOARD_DELTA_APPENDED, swarmId, entries, headSeq, ...opts }),
    boardFilterChanged: (swarmId, patch = {}) => ({ type: TYPES.BOARD_FILTER_CHANGED, swarmId, ...patch }),
    boardCleared: (swarmId) => ({ type: TYPES.BOARD_CLEARED, swarmId }),

    blackboardLoadingSet: (swarmId, loading) => ({ type: TYPES.BLACKBOARD_LOADING_SET, swarmId, loading: Boolean(loading) }),
    blackboardLoaded: (swarmId, entries, opts = {}) => ({ type: TYPES.BLACKBOARD_LOADED, swarmId, entries, ...opts }),
    blackboardSseEvent: (payload = {}) => ({ type: TYPES.BLACKBOARD_SSE_EVENT, ...(payload || {}) }),
    blackboardFilterChanged: (swarmId, patch = {}) => ({ type: TYPES.BLACKBOARD_FILTER_CHANGED, swarmId, ...patch }),
    blackboardEntryToggled: (swarmId, key, open) => ({ type: TYPES.BLACKBOARD_ENTRY_TOGGLED, swarmId, key, open }),
    blackboardExpandedSet: (swarmId, expandedIds) => ({ type: TYPES.BLACKBOARD_EXPANDED_SET, swarmId, expandedIds }),

    usageLoaded: (swarmId, data, opts = {}) => ({ type: TYPES.USAGE_LOADED, swarmId, data, ...opts }),
    usageCacheSet: (swarmId, entry) => ({ type: TYPES.USAGE_CACHE_SET, swarmId, entry }),
    usageCacheTouch: (swarmId) => ({ type: TYPES.USAGE_CACHE_TOUCH, swarmId }),
    usageCacheDelete: (swarmId) => ({ type: TYPES.USAGE_CACHE_DELETE, swarmId }),
    usageCacheClear: () => ({ type: TYPES.USAGE_CACHE_CLEAR }),
    usageUnscopedSet: (data) => ({ type: TYPES.USAGE_UNSCOPED_SET, data: data || null }),

    proofsLoadingSet: (swarmId, loading) => ({ type: TYPES.PROOFS_LOADING_SET, swarmId, loading: Boolean(loading) }),
    proofsLoaded: (swarmId, report, opts = {}) => ({ type: TYPES.PROOFS_LOADED, swarmId, report: report || null, ...opts }),
    proofsCleared: (swarmId) => ({ type: TYPES.PROOFS_CLEARED, swarmId }),
    proofExpandedToggled: (swarmId, idx, open) => ({ type: TYPES.PROOF_EXPANDED_TOGGLED, swarmId, idx: Number(idx), open }),
    proofExpandedSet: (swarmId, expandedIndices) => ({ type: TYPES.PROOF_EXPANDED_SET, swarmId, expandedIndices }),

    treeLoaded: (rootId, tree, opts = {}) => ({ type: TYPES.TREE_LOADED, rootId, tree: tree || null, ...opts }),
    treeCleared: (rootId = '') => ({ type: TYPES.TREE_CLEARED, rootId }),

    workspaceUrisSet: (uris) => ({ type: TYPES.WORKSPACE_URIS_SET, uris: Array.isArray(uris) ? uris : [] }),
    workspacesLoaded: (workspaces, opts = {}) => ({
      type: TYPES.WORKSPACES_LOADED, workspaces: Array.isArray(workspaces) ? workspaces : [], ...opts,
    }),
    workspaceActiveReportSet: (activeReport) => ({ type: TYPES.WORKSPACE_ACTIVE_REPORT_SET, activeReport: activeReport || null }),
    workspacePeersOpenSet: (open) => ({ type: TYPES.WORKSPACE_PEERS_OPEN_SET, open: Boolean(open) }),
    workspaceEventsLoaded: (wsKey, events, headSeq, opts = {}) => ({
      type: TYPES.WORKSPACE_EVENTS_LOADED, wsKey, events: Array.isArray(events) ? events : [], headSeq, ...opts,
    }),
    workspaceGraphLoading: (wsKey = '', loading = true) => {
      if (typeof wsKey === 'boolean') {
        return { type: TYPES.WORKSPACE_GRAPH_LOADING, wsKey: '', loading: wsKey };
      }
      return { type: TYPES.WORKSPACE_GRAPH_LOADING, wsKey: String(wsKey || ''), loading: Boolean(loading) };
    },
    workspaceGraphLoaded: (wsKeyOrGraph, maybeGraph, opts = {}) => {
      if (wsKeyOrGraph && typeof wsKeyOrGraph === 'object') {
        const graph = wsKeyOrGraph;
        const opt = (maybeGraph && typeof maybeGraph === 'object') ? maybeGraph : {};
        return {
          type: TYPES.WORKSPACE_GRAPH_LOADED,
          wsKey: String(opt.wsKey || graph.ws_key || ''),
          graph,
          ...opt,
        };
      }
      return {
        type: TYPES.WORKSPACE_GRAPH_LOADED,
        wsKey: String(wsKeyOrGraph || maybeGraph?.ws_key || ''),
        graph: (maybeGraph && typeof maybeGraph === 'object') ? maybeGraph : null,
        ...(opts || {}),
      };
    },
    workspaceGraphFailed: (errOrWsKey, maybeErrOrOpts = {}, maybeOpts = {}) => {
      const isErrObj = (v) => Boolean(v && typeof v === 'object' && ('message' in v || v instanceof Error));
      if (typeof maybeErrOrOpts === 'string' || isErrObj(maybeErrOrOpts)) {
        const errText = isErrObj(maybeErrOrOpts) ? maybeErrOrOpts.message : maybeErrOrOpts;
        return {
          type: TYPES.WORKSPACE_GRAPH_FAILED,
          wsKey: String(errOrWsKey || ''),
          error: String(errText || 'Failed to load workspace graph'),
          ...(maybeOpts && typeof maybeOpts === 'object' ? maybeOpts : {}),
        };
      }
      const opts = (maybeErrOrOpts && typeof maybeErrOrOpts === 'object') ? maybeErrOrOpts : {};
      const errMsg = isErrObj(errOrWsKey) ? errOrWsKey.message : errOrWsKey;
      return {
        type: TYPES.WORKSPACE_GRAPH_FAILED,
        error: String(errMsg || opts.error || 'Failed to load workspace graph'),
        ...opts,
      };
    },

    meshLoaded: (snap, error = '', updatedAt = Date.now()) => ({ type: TYPES.MESH_LOADED, snap: snap || null, error, updatedAt }),
    meshError: (error, opts = {}) => ({ type: TYPES.MESH_ERROR, error: String(error || ''), ...opts }),

    healthLoaded: (data) => ({ type: TYPES.HEALTH_LOADED, data: data || null }),
    modelsLoaded: (models) => ({ type: TYPES.MODELS_LOADED, models: Array.isArray(models) ? models : [] }),
    streamModeSet: (streamMode) => ({ type: TYPES.STREAM_MODE_SET, streamMode: String(streamMode || 'polling') }),
    syncSucceeded: (lastSyncAt = Date.now()) => ({ type: TYPES.SYNC_SUCCEEDED, lastSyncAt }),
    syncFailed: (errorMsg = '') => ({ type: TYPES.SYNC_FAILED, errorMsg: String(errorMsg || '') }),
    authExpiredSet: (authExpired) => ({ type: TYPES.AUTH_EXPIRED_SET, authExpired: Boolean(authExpired) }),
    outageSet: (outageMessage) => ({ type: TYPES.OUTAGE_SET, outageMessage: String(outageMessage || '') }),

    prefsLoaded: (prefs = {}, opts = {}) => ({ type: TYPES.PREFS_LOADED, ...(prefs || {}), fromServer: true, ...opts }),
    prefsUpdated: (prefs = {}, opts = {}) => ({ type: TYPES.PREFS_UPDATED, ...(prefs || {}), ...opts }),
    prefsSseEvent: (payload = {}) => ({ type: TYPES.PREFS_SSE_EVENT, ...(payload || {}), fromServer: true }),

    uiSubtabSet: (subtab) => ({ type: TYPES.UI_SUBTAB_SET, subtab }),
    uiUpdated: (patch = {}) => ({ type: TYPES.UI_UPDATED, patch }),
    graphScopeSet: (scope) => ({ type: TYPES.GRAPH_SCOPE_SET, scope: normalizeGraphScope(scope) }),
    wsGraphLayoutSet: (layout, opts = {}) => {
      const normalized = normalizeWsGraphLayout(layout);
      if (opts?.persist !== false) safeStorageSet(WS_GRAPH_LAYOUT_STORAGE_KEY, normalized);
      return { type: TYPES.WS_GRAPH_LAYOUT_SET, layout: normalized };
    },
    wsGraphFocusSet: (focus) => ({ type: TYPES.WS_GRAPH_FOCUS_SET, focus: String(focus || '').trim() }),
    attentionDraftSet: (eventId, draft) => ({ type: TYPES.ATTENTION_DRAFT_SET, eventId, draft }),
    attentionDraftDeleted: (eventId) => ({ type: TYPES.ATTENTION_DRAFT_DELETED, eventId }),
    attentionDraftsSet: (drafts) => ({ type: TYPES.ATTENTION_DRAFTS_SET, drafts: drafts || {} }),
    attentionDraftsPruned: (activeIds) => ({ type: TYPES.ATTENTION_DRAFTS_PRUNED, activeIds }),
    memberExpandedToggled: (name, open) => ({ type: TYPES.MEMBER_EXPANDED_TOGGLED, name, open }),
    memberExpandedSet: (expandedMembers) => ({ type: TYPES.MEMBER_EXPANDED_SET, expandedMembers }),
    treeNodeCollapsedToggled: (swarmId, collapsed) => ({ type: TYPES.TREE_NODE_COLLAPSED_TOGGLED, swarmId, collapsed }),
    treeNodeCollapsedSet: (collapsedTreeNodes) => ({ type: TYPES.TREE_NODE_COLLAPSED_SET, collapsedTreeNodes }),
    subSwarmExpandedSet: (childId, expanded) => ({ type: TYPES.SUBSWARM_EXPANDED_SET, childId, expanded }),
    subSwarmExpandedCleared: () => ({ type: TYPES.SUBSWARM_EXPANDED_CLEARED }),
    lastBranchExpandedSet: (childId, expanded) => ({ type: TYPES.LAST_BRANCH_EXPANDED_SET, childId, expanded }),
    lastBranchExpandedCleared: () => ({ type: TYPES.LAST_BRANCH_EXPANDED_CLEARED }),
    foldedDoneToggled: (key, expanded) => ({ type: TYPES.FOLDED_DONE_TOGGLED, key, expanded }),
    foldedDoneSet: (foldedDoneExpanded) => ({ type: TYPES.FOLDED_DONE_SET, foldedDoneExpanded }),
  };

  function createInitialState(overrides = {}) {
    const boot = readBootParams();
    const base = {
      swarms: {
        loaded: false,
        ids: [],
        summaryById: {},
        list: [],
        childById: {},
        updatedAt: 0,
      },
      selection: {
        selectedSwarmId: boot.swarmId || null,
        chatSwarmId: null,
        autoFollowConv: !boot.swarmId,
        pendingDeepLinkTask: boot.taskName || '',
        selectedItem: null,
      },
      active: {
        swarm: null,
        readyTasks: [],
        effectiveStats: null,
        orphanHints: [],
        byId: {},
        readyById: {},
        order: [],
      },
      boardBySwarm: {},
      blackboardBySwarm: {},
      usageBySwarm: {
        byId: {},
        order: [],
        maxEntries: USAGE_CACHE_MAX,
        unscoped: null,
      },
      proofsBySwarm: {},
      treeByRoot: {},
      workspace: {
        uris: [],
        workspaces: [],
        activeReport: null,
        peersOpen: false,
        peersAt: 0,
        events: [],
        eventsWsKey: '',
        eventsHeadSeq: 0,
        eventsLoaded: false,
        graph: null,
        graphWsKey: '',
        graphAt: 0,
        graphLoading: false,
        graphError: '',
      },
      mesh: {
        snap: null,
        error: '',
        updatedAt: 0,
      },
      health: {
        data: null,
        models: [],
        streamMode: 'polling',
        lastSyncAt: 0,
        consecutiveErrors: 0,
        authExpired: false,
        outageMessage: '',
      },
      prefs: {
        modelIconPack: normalizeModelIconPack(safeStorageGet('nectere.modelIconPack')),
        meshPlacementPolicy: normalizeMeshPlacementPolicy(safeStorageGet('nectere.meshPlacementPolicy')),
        graphOrientation: normalizeGraphOrientation(safeStorageGet('nectere.graphOrientation')),
        progressStyle: normalizeProgressStyle(safeStorageGet('nectere.progressStyle')),
        graphBgTheme: normalizeGraphBgTheme(safeStorageGet('nectere.graphBgTheme')),
        graphBgTexture: normalizeGraphBgTexture(safeStorageGet(GRAPH_BG_TEXTURE_STORAGE_KEY)),
        graphStatePools: normalizeGraphStatePools(safeStorageGet(GRAPH_STATE_POOLS_STORAGE_KEY)),
        plasmaBrightness: normalizePlasmaBrightness(safeStorageGet('nectere.plasmaBrightness')),
        uiScale: normalizeUIScale(safeStorageGet('nectere.uiScale')),
        epoch: 0,
        meshEpoch: 0,
        brightnessEpoch: 0,
        bgEpoch: 0,
        loaded: false,
      },
      ui: {
        activeSubTab: boot.subTab || 'overview',
        swarmDetailsOpen: false,
        goalExpanded: false,
        overviewMode: 'graph',
        overviewScope: 'all',
        memberStateFilter: 'all',
        memberFilterText: '',
        switcherFilter: 'all',
        boardKind: 'all',
        boardFilterText: '',
        attentionDrafts: {},
        expandedMembers: [],
        collapsedTreeNodes: [],
        subSwarmExpanded: {},
        lastBranchExpanded: {},
        foldedDoneExpanded: [],
        boardTargetSwarmId: null,
        bbTargetSwarmId: null,
        proofTargetSwarmId: null,
        graphScope: 'swarm',
        wsGraphLayout: normalizeWsGraphLayout(safeStorageGet(WS_GRAPH_LAYOUT_STORAGE_KEY)),
        wsGraphFocus: '',
      },
    };
    if (!overrides || typeof overrides !== 'object') return base;
    const out = { ...base };
    for (const k of Object.keys(base)) {
      if (hasOwn(overrides, k) && overrides[k] && typeof overrides[k] === 'object' && !Array.isArray(overrides[k])) {
        out[k] = { ...base[k], ...overrides[k] };
      }
    }
    return out;
  }

  // --- Pure Helpers for Reducers ---

  const approxBytesMap = (N._approxBytesMap = N._approxBytesMap || (typeof WeakMap !== 'undefined' ? new WeakMap() : null));

  function setApproxBytes(obj, bytes) {
    const n = Number(bytes);
    if (!approxBytesMap || !obj || typeof obj !== 'object' || !Number.isFinite(n) || n <= 0) return;
    approxBytesMap.set(obj, Math.round(n));
  }

  function getApproxBytes(obj) {
    if (!approxBytesMap || !obj || typeof obj !== 'object') return 0;
    return approxBytesMap.get(obj) || 0;
  }

  N.setApproxBytes = setApproxBytes;
  N.getApproxBytes = getApproxBytes;

  function estimateObjectBytes(val) {
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return val.length * 2 + 16;
    if (typeof val !== 'object') return 16;
    const budget = { left: 4096 };
    const visiting = new Set();

    function measure(node, depth) {
      if (node === null || node === undefined) return 8;
      if (typeof node === 'string') return node.length * 2 + 16;
      if (typeof node !== 'object') return 16;
      if (ArrayBuffer.isView(node)) return node.byteLength + 32;
      if (node instanceof ArrayBuffer) return node.byteLength + 32;
      if (depth > 0) {
        const cached = getApproxBytes(node);
        if (cached > 0) return cached;
      }
      if (visiting.has(node)) return 16;
      if (depth >= 10) {
        if (Array.isArray(node)) return 32 + node.length * 64;
        return 48 + Object.keys(node).length * 64;
      }
      budget.left -= 1;
      visiting.add(node);
      try {
        if (Array.isArray(node)) {
          const len = node.length;
          const overhead = 32 + len * 8;
          if (len === 0) return overhead;
          const sampleCap = depth <= 3 ? 32 : 16;
          const k = Math.min(len, sampleCap);
          let sampledBytes = 0;
          let actual = 0;
          for (let i = 0; i < k; i += 1) {
            if (i > 0 && budget.left <= 0) break;
            const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
            sampledBytes += measure(node[idx], depth + 1);
            actual += 1;
          }
          const extrapolated = actual > 0 ? Math.round((sampledBytes / actual) * len) : 0;
          const total = overhead + extrapolated;
          if (depth > 0 && budget.left > 0) setApproxBytes(node, total);
          return total;
        }
        const keys = Object.keys(node);
        const len = keys.length;
        const overhead = 48 + len * 24;
        if (len === 0) return overhead;
        const sampleCap = depth === 0 ? 64 : (depth <= 3 ? 32 : 16);
        const k = Math.min(len, sampleCap);
        let sampledBytes = 0;
        let actual = 0;
        for (let i = 0; i < k; i += 1) {
          if (i > 0 && budget.left <= 0) break;
          const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
          const key = keys[idx];
          sampledBytes += key.length * 2 + measure(node[key], depth + 1);
          actual += 1;
        }
        const extrapolated = actual > 0 ? Math.round((sampledBytes / actual) * len) : 0;
        const total = overhead + extrapolated;
        if (depth > 0 && budget.left > 0) setApproxBytes(node, total);
        return total;
      } finally {
        visiting.delete(node);
      }
    }

    return measure(val, 0);
  }
  N._estimateObjectBytes = estimateObjectBytes;

  function estimateCachedBytes(obj) {
    if (!obj || typeof obj !== 'object') return 0;
    const cached = (N.api?.getApproxBytes ? N.api.getApproxBytes(obj) : 0) || getApproxBytes(obj);
    if (cached > 0) return cached;
    const est = estimateObjectBytes(obj);
    setApproxBytes(obj, est);
    return est;
  }

  function estimateSwarmBytes(sw) {
    if (!sw || typeof sw !== 'object') return 0;
    return estimateCachedBytes(sw);
  }

  function estimateChildEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    if (entry.swarm && typeof entry.swarm === 'object') return estimateSwarmBytes(entry.swarm) + 256;
    return estimateCachedBytes(entry);
  }

  function estimateBoardEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const arrBytes = Array.isArray(entry.entries) && entry.entries.length ? estimateCachedBytes(entry.entries) : 0;
    return arrBytes + 256;
  }

  function estimateBlackboardEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const arrBytes = Array.isArray(entry.entries) && entry.entries.length ? estimateCachedBytes(entry.entries) : 0;
    return arrBytes + 256;
  }

  function estimateProofEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const repBytes = entry.report && typeof entry.report === 'object' ? estimateCachedBytes(entry.report) : 0;
    return repBytes + 256;
  }

  function estimateUsageEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const dataBytes = entry.data && typeof entry.data === 'object' ? estimateCachedBytes(entry.data) : 0;
    return dataBytes + 256;
  }

  function estimateTreeEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const treeBytes = entry.tree && typeof entry.tree === 'object' ? estimateCachedBytes(entry.tree) : 0;
    return treeBytes + 256;
  }

  function lruPutRecord(byId, order, id, value, maxEntries, maxBytes = 0, sizeFn = null, minEntries = 0) {
    if (!id) return { byId, order };
    const useBytes = maxBytes > 0 && typeof sizeFn === 'function';
    const valBytes = useBytes ? Number(sizeFn(value) || 0) : 0;
    if (useBytes && minEntries === 0 && valBytes > maxBytes) {
      if (!hasOwn(byId, id)) return { byId, order };
      const nextById = { ...byId };
      delete nextById[id];
      return { byId: nextById, order: order.filter((k) => k !== id) };
    }
    const nextOrder = order.filter((k) => k !== id);
    nextOrder.push(id);
    const nextById = { ...byId, [id]: value };
    let totalBytes = 0;
    if (useBytes) {
      for (let i = 0; i < nextOrder.length; i += 1) totalBytes += Number(sizeFn(nextById[nextOrder[i]]) || 0);
    }
    while (nextOrder.length > maxEntries || (useBytes && totalBytes > maxBytes && nextOrder.length > minEntries)) {
      const evicted = nextOrder.shift();
      if (evicted !== undefined) {
        if (useBytes) totalBytes -= Number(sizeFn(nextById[evicted]) || 0);
        delete nextById[evicted];
      }
    }
    return { byId: nextById, order: nextOrder };
  }

  function lruPutObjectMap(slice, key, value, maxEntries, maxBytes = 0, sizeFn = null, minEntries = 0) {
    if (!key) return slice;
    const useBytes = maxBytes > 0 && typeof sizeFn === 'function';
    const valBytes = useBytes ? Number(sizeFn(value) || 0) : 0;
    if (useBytes && minEntries === 0 && valBytes > maxBytes) {
      if (!hasOwn(slice, key)) return slice;
      const next = { ...slice };
      delete next[key];
      return next;
    }
    const next = { ...slice };
    if (hasOwn(next, key)) delete next[key];
    next[key] = value;
    const keys = Object.keys(next);
    let remaining = keys.length;
    let totalBytes = 0;
    if (useBytes) {
      for (let i = 0; i < keys.length; i += 1) totalBytes += Number(sizeFn(next[keys[i]]) || 0);
    }
    for (let i = 0; i < keys.length && (remaining > maxEntries || (useBytes && totalBytes > maxBytes && remaining > minEntries)); i += 1) {
      const k = keys[i];
      if (k !== key) {
        if (useBytes) totalBytes -= Number(sizeFn(next[k]) || 0);
        delete next[k];
        remaining -= 1;
      }
    }
    return next;
  }

  function hashKeyStr(str) {
    let h1 = 0x811c9dc5;
    let h2 = 0x9e3779b9;
    for (let i = 0; i < str.length; i += 1) {
      const c = str.charCodeAt(i);
      h1 = Math.imul(h1 ^ c, 0x01000193);
      h2 = Math.imul(h2 ^ (c + i), 0x85ebca6b);
    }
    return `~${str.length}:${(h1 >>> 0).toString(36)}:${(h2 >>> 0).toString(36)}`;
  }

  function compactKeyPart(val, maxLen = 48) {
    if (val === null || val === undefined || val === '') return '';
    const s = String(val);
    return s.length <= maxLen ? s : hashKeyStr(s);
  }

  function attentionVersionSig(sw) {
    const attn = sw?.attention;
    if (!Array.isArray(attn) || !attn.length) return '';
    const parts = new Array(attn.length);
    for (let i = 0; i < attn.length; i += 1) {
      const a = attn[i];
      parts[i] = a
        ? `${a.id || ''}:${a.revision || ''}:${a.pending ? 1 : 0}:${a.decision_state || ''}:${a.member_name || ''}:${a.kind || ''}`
        : '';
    }
    return compactKeyPart(parts.join(','), 64);
  }

  function swarmVersionKey(sw) {
    if (!sw || typeof sw !== 'object') return '';
    const seq = sw.board_seq || 0;
    const upd = sw.updated_at || '';
    const vt = sw.outcome?.view_token || '';
    const height = sw.height || 0;
    const planHead = sw.nexum_plan_head || '';
    const stateRoot = sw.state_root || '';
    const routingId = sw.routing?.decisions?.[0]?.id || '';
    const routingLen = sw.routing?.decisions?.length || 0;
    const attnSig = attentionVersionSig(sw);
    if (!seq && !upd && !vt && !height && !planHead && !stateRoot && !routingId && !attnSig) return '';
    const lin = sw.lineage;
    return [
      sw.swarm_id || '', seq, upd, compactKeyPart(vt), sw.status || '', height,
      sw.is_remote ? 1 : 0, sw.origin_host || '', sw.synced_at || '',
      sw.steering_epoch || 0, sw.epoch_height || 0, compactKeyPart(planHead), compactKeyPart(sw.nexum_goal_id),
      compactKeyPart(stateRoot), compactKeyPart(sw.title), compactKeyPart(sw.goal_purpose), compactKeyPart(sw.constraints),
      sw.archived ? 1 : 0, sw.paused ? 1 : 0,
      sw.coordinator_conversation_id || '', sw.goal_store_mode || '', sw.consensus_mode || '',
      sw.protocol_version || 0, sw.permission_policy || '', sw.default_witness_strategy || '',
      sw.default_witness_count || 0, compactKeyPart(sw.workspace_uris?.[0]), sw.attention_total || 0,
      Array.isArray(sw.task_order) ? sw.task_order.length : 0,
      Array.isArray(sw.accord_order) ? sw.accord_order.length : 0,
      routingLen, routingId,
      lin?.parent_swarm_id || '', lin?.root_swarm_id || '', lin?.depth || 0,
      compactKeyPart((lin?.child_swarm_ids || []).join(','), 64),
      attnSig,
    ].join('|');
  }

  function diffFieldBytes(prevVal, nextVal) {
    if (Object.is(prevVal, nextVal)) return 0;
    const prevB = prevVal !== undefined && prevVal !== null
      ? (typeof prevVal === 'object' ? estimateCachedBytes(prevVal) : (typeof prevVal === 'string' ? prevVal.length * 2 + 16 : 16))
      : 0;
    const nextB = nextVal !== undefined && nextVal !== null
      ? (typeof nextVal === 'object' ? estimateCachedBytes(nextVal) : (typeof nextVal === 'string' ? nextVal.length * 2 + 16 : 16))
      : 0;
    return nextB - prevB;
  }

  function diffMapDeltaBytes(prevMap, delArr, upMap) {
    let diff = 0;
    const pMap = prevMap && typeof prevMap === 'object' ? prevMap : null;
    const removed = new Set();
    if (Array.isArray(delArr)) {
      for (let i = 0; i < delArr.length; i += 1) {
        const k = delArr[i];
        if (pMap && hasOwn(pMap, k) && !removed.has(k)) {
          removed.add(k);
          diff -= estimateCachedBytes(pMap[k]) + 24;
        }
      }
    }
    if (upMap && typeof upMap === 'object') {
      for (const k in upMap) {
        if (!hasOwn(upMap, k)) continue;
        if (pMap && hasOwn(pMap, k) && !removed.has(k)) {
          diff -= estimateCachedBytes(pMap[k]);
        } else if (!pMap || !hasOwn(pMap, k) || removed.has(k)) {
          diff += 24;
        }
        diff += estimateCachedBytes(upMap[k]);
      }
    }
    return diff;
  }

  function applySwarmDelta(prevSw, delta) {
    if (!prevSw || typeof prevSw !== 'object' || !delta || typeof delta !== 'object') return null;
    if (delta.swarm_id && prevSw.swarm_id && String(delta.swarm_id) !== String(prevSw.swarm_id)) return null;
    if (delta.from_seq !== undefined && delta.from_seq !== null && Number.isFinite(Number(delta.from_seq))) {
      if (Number(prevSw.board_seq || 0) !== Number(delta.from_seq)) return null;
    }
    const nextSw = { ...prevSw };
    const patch = (delta.patch && typeof delta.patch === 'object') ? delta.patch : null;
    if (patch) Object.assign(nextSw, patch);
    if (delta.board_seq !== undefined && delta.board_seq !== null && Number.isFinite(Number(delta.board_seq))) {
      nextSw.board_seq = Number(delta.board_seq);
    }
    if (delta.updated_at !== undefined && delta.updated_at !== '') nextSw.updated_at = delta.updated_at;
    if (delta.outcome !== undefined) nextSw.outcome = delta.outcome;
    if (delta.routing !== undefined) nextSw.routing = delta.routing;
    if (delta.effective_stats !== undefined) nextSw.effective_stats = delta.effective_stats;
    if (delta.orphan_hints !== undefined) nextSw.orphan_hints = Array.isArray(delta.orphan_hints) ? delta.orphan_hints : EMPTY_ARR;
    if (delta.ready_tasks !== undefined) nextSw.ready_tasks = Array.isArray(delta.ready_tasks) ? delta.ready_tasks : EMPTY_ARR;
    if (delta.blackboard_count !== undefined && delta.blackboard_count !== null && Number.isFinite(Number(delta.blackboard_count))) {
      nextSw.blackboard_count = Math.max(0, Number(delta.blackboard_count));
    }

    const tUp = delta.tasks_upsert && typeof delta.tasks_upsert === 'object' ? delta.tasks_upsert : null;
    const tDel = Array.isArray(delta.tasks_delete) ? delta.tasks_delete : null;
    if ((tUp && Object.keys(tUp).length) || (tDel && tDel.length)) {
      const nextTasks = { ...(prevSw.tasks || {}) };
      const delSet = tDel && tDel.length ? new Set(tDel) : null;
      if (delSet) for (const k of delSet) delete nextTasks[k];
      if (tUp) {
        for (const k of Object.keys(tUp)) nextTasks[k] = tUp[k];
      }
      nextSw.tasks = nextTasks;
      if (!patch || !hasOwn(patch, 'task_order')) {
        const baseOrder = Array.isArray(prevSw.task_order) ? prevSw.task_order : Object.keys(prevSw.tasks || {});
        const nextOrder = delSet ? baseOrder.filter((k) => !delSet.has(k)) : baseOrder.slice();
        if (tUp) {
          const seen = new Set(nextOrder);
          for (const k of Object.keys(tUp)) {
            if (!seen.has(k)) {
              seen.add(k);
              nextOrder.push(k);
            }
          }
        }
        nextSw.task_order = nextOrder;
      }
    }

    const mUp = delta.members_upsert && typeof delta.members_upsert === 'object' ? delta.members_upsert : null;
    const mDel = Array.isArray(delta.members_delete) ? delta.members_delete : null;
    if ((mUp && Object.keys(mUp).length) || (mDel && mDel.length)) {
      const nextMembers = { ...(prevSw.members || {}) };
      if (mDel) for (const k of mDel) delete nextMembers[k];
      if (mUp) {
        for (const k of Object.keys(mUp)) nextMembers[k] = mUp[k];
      }
      nextSw.members = nextMembers;
    }

    const aUp = delta.accords_upsert && typeof delta.accords_upsert === 'object' ? delta.accords_upsert : null;
    const aDel = Array.isArray(delta.accords_delete) ? delta.accords_delete : null;
    if ((aUp && Object.keys(aUp).length) || (aDel && aDel.length)) {
      const nextAccords = { ...(prevSw.accords || {}) };
      const delSet = aDel && aDel.length ? new Set(aDel) : null;
      if (delSet) for (const k of delSet) delete nextAccords[k];
      if (aUp) {
        for (const k of Object.keys(aUp)) nextAccords[k] = aUp[k];
      }
      nextSw.accords = nextAccords;
      if (!patch || !hasOwn(patch, 'accord_order')) {
        const baseOrder = Array.isArray(prevSw.accord_order) ? prevSw.accord_order : Object.keys(prevSw.accords || {});
        const nextOrder = delSet ? baseOrder.filter((k) => !delSet.has(k)) : baseOrder.slice();
        if (aUp) {
          const seen = new Set(nextOrder);
          for (const k of Object.keys(aUp)) {
            if (!seen.has(k)) {
              seen.add(k);
              nextOrder.push(k);
            }
          }
        }
        nextSw.accord_order = nextOrder;
      }
    }

    const prevBytes = getApproxBytes(prevSw);
    if (prevBytes > 0) {
      let bytesDelta = 0;
      if (patch) {
        for (const k in patch) {
          if (hasOwn(patch, k)) bytesDelta += diffFieldBytes(prevSw[k], patch[k]);
        }
      }
      if (delta.outcome !== undefined) bytesDelta += diffFieldBytes(prevSw.outcome, delta.outcome);
      if (delta.routing !== undefined) bytesDelta += diffFieldBytes(prevSw.routing, delta.routing);
      if (delta.effective_stats !== undefined) bytesDelta += diffFieldBytes(prevSw.effective_stats, delta.effective_stats);
      if (delta.orphan_hints !== undefined) bytesDelta += diffFieldBytes(prevSw.orphan_hints, nextSw.orphan_hints);
      if (delta.ready_tasks !== undefined) bytesDelta += diffFieldBytes(prevSw.ready_tasks, nextSw.ready_tasks);
      if (tUp || tDel) bytesDelta += diffMapDeltaBytes(prevSw.tasks, tDel, tUp);
      if (mUp || mDel) bytesDelta += diffMapDeltaBytes(prevSw.members, mDel, mUp);
      if (aUp || aDel) bytesDelta += diffMapDeltaBytes(prevSw.accords, aDel, aUp);
      setApproxBytes(nextSw, Math.max(256, Math.round(prevBytes + bytesDelta)));
    }

    return nextSw;
  }

  function isSortedUniqueEntries(arr) {
    let prevSeq = -Infinity;
    for (let i = 0; i < arr.length; i += 1) {
      const e = arr[i];
      if (!e || typeof e !== 'object') return false;
      const s = Number(e.seq || 0);
      if (s <= prevSeq) return false;
      prevSeq = s;
    }
    return true;
  }

  function mergeBoardEntries(existing, incoming, maxEntries = BOARD_MAX_ENTRIES) {
    const cap = Number.isFinite(maxEntries) && maxEntries > 0
      ? Math.min(Math.floor(maxEntries), BOARD_MAX_ENTRIES_HARD)
      : BOARD_MAX_ENTRIES;
    const ex = Array.isArray(existing) ? existing : [];
    const inc = Array.isArray(incoming) ? incoming : [];
    if (!inc.length) {
      return ex.length > cap ? ex.slice(-cap) : ex;
    }
    if (!ex.length && isSortedUniqueEntries(inc)) {
      return inc.length > cap ? inc.slice(-cap) : inc.slice();
    }
    if (ex.length && isSortedUniqueEntries(ex) && isSortedUniqueEntries(inc)) {
      const lastExSeq = Number(ex[ex.length - 1].seq || 0);
      const firstIncSeq = Number(inc[0].seq || 0);
      if (firstIncSeq > lastExSeq) {
        const total = ex.length + inc.length;
        if (total <= cap) return ex.concat(inc);
        if (inc.length >= cap) return inc.slice(-cap);
        return ex.slice(-(cap - inc.length)).concat(inc);
      }
    }
    const bySeq = new Map();
    for (let i = 0; i < ex.length; i += 1) {
      const e = ex[i];
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    for (let i = 0; i < inc.length; i += 1) {
      const e = inc[i];
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    const merged = Array.from(bySeq.values()).sort((a, b) => Number(a.seq || 0) - Number(b.seq || 0));
    return merged.length > cap ? merged.slice(-cap) : merged;
  }

  function capBlackboardEntries(entries, maxEntries = BLACKBOARD_MAX_ENTRIES) {
    const list = Array.isArray(entries) ? entries.slice() : [];
    if (list.length <= maxEntries) return list;
    const indexed = list.map((e, i) => ({ e, i, seq: Number(e?.seq || 0) }));
    indexed.sort((a, b) => (a.seq !== b.seq ? a.seq - b.seq : a.i - b.i));
    return indexed.slice(-maxEntries).map((x) => x.e);
  }

  function upsertBlackboardEntries(existing, entry) {
    if (!entry || typeof entry !== 'object') return capBlackboardEntries(existing || [], BLACKBOARD_MAX_ENTRIES);
    const list = Array.isArray(existing) ? existing.slice() : [];
    const idx = list.findIndex((e) => e && ((entry.id && e.id === entry.id && (!entry.swarm_id || e.swarm_id === entry.swarm_id))
      || (entry.seq && e.seq === entry.seq && e.swarm_id === entry.swarm_id)));
    if (idx >= 0) list[idx] = entry;
    else list.push(entry);
    return capBlackboardEntries(list, BLACKBOARD_MAX_ENTRIES);
  }

  function toggleArrayItem(arr, item, explicitOpen) {
    const list = Array.isArray(arr) ? arr : [];
    const exists = list.includes(item);
    const want = explicitOpen !== undefined ? Boolean(explicitOpen) : !exists;
    if (want === exists) return list;
    return want ? [...list, item] : list.filter((x) => x !== item);
  }

  function setSwarmBoardEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_BOARD;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, BOARD_SWARM_MAX, BOARD_MAX_BYTES, estimateBoardEntryBytes);
  }

  function setSwarmBlackboardEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_BLACKBOARD;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, BLACKBOARD_SWARM_MAX, BLACKBOARD_MAX_BYTES, estimateBlackboardEntryBytes);
  }

  function setSwarmProofEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_PROOFS;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, PROOFS_SWARM_MAX, PROOFS_MAX_BYTES, estimateProofEntryBytes);
  }

  function extractSwarmId(payload) {
    return String(payload?.swarmId || payload?.swarm_id || '').trim();
  }

  function currentActiveIdFromState(state) {
    return state?.selection?.selectedSwarmId || state?.active?.swarm?.swarm_id || null;
  }

  function hydrateTargetSwarmId(raw, explicitKey, rootState) {
    if (raw[explicitKey]) return String(raw[explicitKey]);
    if (hasOwn(raw, 'selectedSwarmId')) return raw.selectedSwarmId ? String(raw.selectedSwarmId) : (raw.activeSwarm?.swarm_id || null);
    return raw.activeSwarm?.swarm_id || currentActiveIdFromState(rootState);
  }


  N._storeInternals = {
    USAGE_CACHE_MAX, USAGE_CACHE_MAX_BYTES, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES,
    CHILD_CACHE_MAX, CHILD_CACHE_MAX_BYTES,
    BOARD_SWARM_MAX, BOARD_MAX_BYTES,
    BLACKBOARD_SWARM_MAX, BLACKBOARD_MAX_BYTES,
    PROOFS_SWARM_MAX, PROOFS_MAX_BYTES,
    TREE_ROOT_MAX, TREE_ROOT_MAX_BYTES,
    BOARD_MAX_ENTRIES, BOARD_MAX_ENTRIES_HARD, BLACKBOARD_MAX_ENTRIES,
    WS_EVENTS_MAX, MAX_REENTRANT_PASSES,
    VALID_SUBTABS, VALID_BOARD_KINDS, VALID_BB_KINDS, VALID_SWITCHER_FILTERS,
    GRAPH_BG_TEXTURE_STORAGE_KEY, GRAPH_STATE_POOLS_STORAGE_KEY,
    EMPTY_ARR, EMPTY_BOARD, EMPTY_BLACKBOARD, EMPTY_PROOFS, ZERO_SUBTAB_COUNTS,
    hasOwn, safeStorageSet, normalizeGraphScope, normalizeWsGraphLayout,
    normalizeModelIconPack, normalizeMeshPlacementPolicy, normalizeGraphOrientation,
    normalizeProgressStyle, normalizeGraphBgTheme, normalizeGraphBgTexture,
    normalizeGraphStatePools, normalizePlasmaBrightness, normalizeUIScale,
    shallowEqual, createSelector, swarmVersionKey, TYPES, actions, createInitialState,
    setApproxBytes, getApproxBytes, estimateObjectBytes, estimateCachedBytes,
    estimateSwarmBytes, estimateChildEntryBytes, estimateBoardEntryBytes,
    estimateBlackboardEntryBytes, estimateProofEntryBytes,
    estimateUsageEntryBytes, estimateTreeEntryBytes,
    applySwarmDelta, lruPutRecord, lruPutObjectMap,
    mergeBoardEntries, capBlackboardEntries, upsertBlackboardEntries, toggleArrayItem,
    setSwarmBoardEntry, setSwarmBlackboardEntry, setSwarmProofEntry,
    extractSwarmId, currentActiveIdFromState, hydrateTargetSwarmId,
  };
})(typeof window !== 'undefined' ? window : globalThis);
