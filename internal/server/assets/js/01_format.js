/* BEGIN faric app -experimental-app -profile js -global __nectereFormatPolicy 01_format_policy.fari */
// Source SHA256: 77b551d7c6e3a2aba5280177153a0ce217d0849edc393633a22fbb56222bdcdf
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
const _FARI_SCH_1 = {"kind":"Int32"};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_3 = {"kind":"Bool"};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_5 = {"kind":"Utf8","min":0,"max":512};
const _FARI_SCH_6 = {"kind":"Utf8","min":0,"max":256};
const _FARI_SCH_7 = {"kind":"UInt64"};
const _FARI_SCH_8 = {"kind":"Utf8","min":0,"max":1027};
const _FARI_SCH_9 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_10 = {"kind":"Utf8","min":0,"max":4096};
const _FARI_SCH_11 = {"kind":"Utf8","min":0,"max":16};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["BucketStyle"] = {"kind":"Record","name":"BucketStyle","fields":[{"name":"glyph_id","jsonName":"glyph_id","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"tone_class","jsonName":"tone_class","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"pill_class","jsonName":"pill_class","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}}]};
_FARI_TYPES["PlasmaSpec"] = {"kind":"Record","name":"PlasmaSpec","fields":[{"name":"found","jsonName":"found","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"z","jsonName":"z","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"shells","jsonName":"shells","omitIfMissing":false,"type":{"kind":"Seq","min":0,"max":8,"elem":{"kind":"Int32"}}},{"name":"core","jsonName":"core","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"celestial","jsonName":"celestial","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"cathedral","jsonName":"cathedral","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"emblem","jsonName":"emblem","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"c0","jsonName":"c0","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"c1","jsonName":"c1","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"c2","jsonName":"c2","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};
_FARI_TYPES["ModelBadgeEntry"] = {"kind":"Record","name":"ModelBadgeEntry","fields":[{"name":"found","jsonName":"found","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"key","jsonName":"key","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"tone","jsonName":"tone","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"symbol","jsonName":"symbol","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":8}},{"name":"atomic_num","jsonName":"atomic_num","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};
_FARI_TYPES["PlasmaDomVars"] = {"kind":"Record","name":"PlasmaDomVars","fields":[{"name":"brightness","jsonName":"brightness","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"badge_bright","jsonName":"badge_bright","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"badge_sat","jsonName":"badge_sat","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"glow_active","jsonName":"glow_active","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"glow_blur_x100","jsonName":"glow_blur_x100","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"glow_mix_pct","jsonName":"glow_mix_pct","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"mist_op","jsonName":"mist_op","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"boost","jsonName":"boost","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["BytesCompactParts"] = {"kind":"Record","name":"BytesCompactParts","fields":[{"name":"unit","jsonName":"unit","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":4}},{"name":"val_tenths","jsonName":"val_tenths","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"use_tenths","jsonName":"use_tenths","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["FedSummaryFlags"] = {"kind":"Record","name":"FedSummaryFlags","fields":[{"name":"is_connecting","jsonName":"is_connecting","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"is_reconnecting","jsonName":"is_reconnecting","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"is_unavailable","jsonName":"is_unavailable","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"has_auth_error","jsonName":"has_auth_error","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"has_ineligible_online","jsonName":"has_ineligible_online","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"has_offline_or_degraded","jsonName":"has_offline_or_degraded","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"degraded","jsonName":"degraded","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"needs_cred_refresh","jsonName":"needs_cred_refresh","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["DurationParts"] = {"kind":"Record","name":"DurationParts","fields":[{"name":"kind","jsonName":"kind","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":8}},{"name":"major","jsonName":"major","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"minor","jsonName":"minor","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["TokenFormatParts"] = {"kind":"Record","name":"TokenFormatParts","fields":[{"name":"formatted","jsonName":"formatted","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"major","jsonName":"major","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"minor","jsonName":"minor","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"minor_digits","jsonName":"minor_digits","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"suffix","jsonName":"suffix","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":4}}]};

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

function format_duration_parts(ms) {
  ms = _fariValidate(_FARI_SCH_0, ms, "ms");
  const _fari_op_8 = ms;
  let _fari_if_9;
  if (_fariFloatRel("<=", _fari_op_8, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_9 = _fariFloatGuard(0, "canonical", "reject");
  } else {
    const _fari_op_10 = ms;
    _fari_if_9 = _fariFloatDiv(_fari_op_10, _fariFloatGuard(1000, "canonical", "reject"), "canonical", "reject");
  }
  const clamped = _fari_if_9;
  const sec = _fariCastNumeric(clamped, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_11 = sec;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_11, 60) < 0)) {
    const _fari_op_12 = sec;
    const _fari_rec_13 = _fariBrand("record", { kind: "s", major: _fari_op_12, minor: 0 });
    return _fari_rec_13;
  }
  const _fari_op_14 = sec;
  const mins = _fariIntDiv("Int32", _fari_op_14, 60, "checked");
  const _fari_op_15 = sec;
  const rem_s = _fariIntMod("Int32", _fari_op_15, 60, "checked");
  const _fari_op_16 = mins;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_16, 60) < 0)) {
    const _fari_op_17 = mins;
    const _fari_rec_18 = _fariBrand("record", { kind: "m", major: _fari_op_17, minor: rem_s });
    return _fari_rec_18;
  }
  const _fari_op_19 = mins;
  const hrs = _fariIntDiv("Int32", _fari_op_19, 60, "checked");
  const _fari_op_20 = mins;
  const rem_m = _fariIntMod("Int32", _fari_op_20, 60, "checked");
  const _fari_op_21 = hrs;
  const _fari_rec_22 = _fariBrand("record", { kind: "h", major: _fari_op_21, minor: rem_m });
  return _fari_rec_22;
}

function format_relative_age_bucket(sec) {
  sec = _fariValidate(_FARI_SCH_1, sec, "sec");
  const _fari_op_23 = sec;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_23, 3) < 0)) {
    const _fari_rec_24 = _fariBrand("record", { kind: "live", major: 0, minor: 0 });
    return _fari_rec_24;
  }
  const _fari_op_25 = sec;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_25, 60) < 0)) {
    const _fari_op_26 = sec;
    const _fari_rec_27 = _fariBrand("record", { kind: "s", major: _fari_op_26, minor: 0 });
    return _fari_rec_27;
  }
  const _fari_op_28 = sec;
  const _fari_op_29 = _fariIntDiv("Int32", _fari_op_28, 60, "checked");
  const _fari_rec_30 = _fariBrand("record", { kind: "m", major: _fari_op_29, minor: 0 });
  return _fari_rec_30;
}

function is_ghost_task_status(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_op_31 = lower;
  let _fari_or_32 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_31, "skipped"))) {
    const _fari_op_33 = lower;
    _fari_or_32 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_33, "cancelled"));
  }
  let _fari_or_34 = true;
  if (!(_fari_or_32)) {
    const _fari_op_35 = lower;
    _fari_or_34 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_35, "superseded"));
  }
  let _fari_or_36 = true;
  if (!(_fari_or_34)) {
    const _fari_op_37 = lower;
    _fari_or_36 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_37, "bypassed"));
  }
  return _fari_or_36;
}

function status_override(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_ms_38 = lower;
  let _fari_mr_39 = undefined;
  let _fari_mmatched_40 = false;
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "waiting_deps")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Waiting";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "waiting_gate")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Waiting on gate";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "waiting_hold")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "On hold";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "reported")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "In review";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "cancelling")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Stopping";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "killed")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Removed";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "skipped")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Skipped";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "cancelled")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Cancelled";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "superseded")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Superseded";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_38, "bypassed")) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "Bypassed";
      }
    }
  }
  if (!_fari_mmatched_40) {
    if (true) {
      if (true) {
        _fari_mmatched_40 = true;
        _fari_mr_39 = "";
      }
    }
  }
  if (!_fari_mmatched_40) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_39;
}

function action_override(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_ms_41 = lower;
  let _fari_mr_42 = undefined;
  let _fari_mmatched_43 = false;
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "accord_proposed")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Option proposed";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "accord_voted")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Vote cast";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "accord_sealed_voted")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Sealed vote";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "accord_vetoed")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Veto cast";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "accord_resolved")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Accord decided";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "model_cascaded")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Quota fallback";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "member_killed")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Member removed";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_41, "member_spawned")) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "Member joined";
      }
    }
  }
  if (!_fari_mmatched_43) {
    if (true) {
      if (true) {
        _fari_mmatched_43 = true;
        _fari_mr_42 = "";
      }
    }
  }
  if (!_fari_mmatched_43) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_42;
}

function is_actionable_attention_kind(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_op_44 = lower;
  let _fari_and_45 = false;
  if (!_fariEqTyped(_FARI_SCH_2, _fari_op_44, "question_answered")) {
    const _fari_op_46 = lower;
    let _fari_or_47 = true;
    if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_46, "pending_permission"))) {
      const _fari_op_48 = lower;
      _fari_or_47 = Boolean(_fari_op_48.includes("question"));
    }
    _fari_and_45 = Boolean(_fari_or_47);
  }
  return _fari_and_45;
}

function classify_task_bucket(lower, has_pending_attn, has_blocking_dissent) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  has_pending_attn = _fariValidate(_FARI_SCH_3, has_pending_attn, "has_pending_attn");
  has_blocking_dissent = _fariValidate(_FARI_SCH_3, has_blocking_dissent, "has_blocking_dissent");
  const _fari_op_49 = lower;
  let _fari_or_50 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_49, "reported"))) {
    const _fari_op_51 = lower;
    _fari_or_50 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_51, "reviewed"));
  }
  let _fari_and_52 = false;
  if (_fari_or_50) {
    _fari_and_52 = Boolean(has_blocking_dissent);
  }
  const review_dissent = _fari_and_52;
  const _fari_op_53 = lower;
  let _fari_or_54 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_53, "rejected"))) {
    const _fari_op_55 = lower;
    _fari_or_54 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_55, "breached"));
  }
  let _fari_or_56 = true;
  if (!(_fari_or_54)) {
    _fari_or_56 = Boolean(review_dissent);
  }
  if (_fari_or_56) {
    return "failed";
  }
  if (has_pending_attn) {
    return "blocked";
  }
  const _fari_ms_57 = lower;
  let _fari_mr_58 = undefined;
  let _fari_mmatched_59 = false;
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "skipped")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "skipped";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "cancelled")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "cancelled";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "pruned")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "cancelled";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "superseded")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "superseded";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "bypassed")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "bypassed";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "blocked")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "blocked";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "incomplete")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "blocked";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "active")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "running";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "waiting_hold")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "waiting_hold";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "reported")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "waiting";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "reviewed")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "waiting";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "waiting_gate")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "waiting";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_57, "accepted")) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "ok";
      }
    }
  }
  if (!_fari_mmatched_59) {
    if (true) {
      if (true) {
        _fari_mmatched_59 = true;
        _fari_mr_58 = "pending";
      }
    }
  }
  if (!_fari_mmatched_59) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_58;
}

function classify_accord_bucket(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_op_60 = lower;
  let _fari_or_61 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_60, "decided"))) {
    const _fari_op_62 = lower;
    _fari_or_61 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_62, "resolved"));
  }
  let _fari_if_63;
  if (_fari_or_61) {
    _fari_if_63 = "ok";
  } else {
    const _fari_op_64 = lower;
    let _fari_or_65 = true;
    if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_64, "deadlocked"))) {
      const _fari_op_66 = lower;
      _fari_or_65 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_66, "expired"));
    }
    let _fari_or_67 = true;
    if (!(_fari_or_65)) {
      const _fari_op_68 = lower;
      _fari_or_67 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_68, "failed"));
    }
    let _fari_if_69;
    if (_fari_or_67) {
      _fari_if_69 = "failed";
    } else {
      _fari_if_69 = "waiting";
    }
    _fari_if_63 = _fari_if_69;
  }
  return _fari_if_63;
}

function bucket_style(b, is_cluster, is_sealed, is_accord) {
  b = _fariValidate(_FARI_SCH_2, b, "b");
  is_cluster = _fariValidate(_FARI_SCH_3, is_cluster, "is_cluster");
  is_sealed = _fariValidate(_FARI_SCH_3, is_sealed, "is_sealed");
  is_accord = _fariValidate(_FARI_SCH_3, is_accord, "is_accord");
  const _fari_ms_70 = b;
  let _fari_mr_71 = undefined;
  let _fari_mmatched_72 = false;
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "running")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_73 = _fariBrand("record", { glyph_id: "g-running", tone_class: "tone-active", pill_class: "pill-active" });
        _fari_mr_71 = _fari_rec_73;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "ok")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_74 = _fariBrand("record", { glyph_id: "g-ok", tone_class: "tone-ok", pill_class: "pill-ok" });
        _fari_mr_71 = _fari_rec_74;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "review")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_75 = _fariBrand("record", { glyph_id: "g-waiting", tone_class: "tone-review", pill_class: "pill-review" });
        _fari_mr_71 = _fari_rec_75;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "waiting")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_76 = _fariBrand("record", { glyph_id: "g-waiting", tone_class: "tone-waiting", pill_class: "pill-waiting" });
        _fari_mr_71 = _fari_rec_76;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "waiting_hold")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_77 = _fariBrand("record", { glyph_id: "g-hold", tone_class: "tone-hold", pill_class: "pill-hold" });
        _fari_mr_71 = _fari_rec_77;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "hold")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_78 = _fariBrand("record", { glyph_id: "g-hold", tone_class: "tone-hold", pill_class: "pill-hold" });
        _fari_mr_71 = _fari_rec_78;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "needs_input")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_79 = _fariBrand("record", { glyph_id: "g-warn", tone_class: "tone-input", pill_class: "pill-input" });
        _fari_mr_71 = _fari_rec_79;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "input")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_80 = _fariBrand("record", { glyph_id: "g-warn", tone_class: "tone-input", pill_class: "pill-input" });
        _fari_mr_71 = _fari_rec_80;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "recovering")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_81 = _fariBrand("record", { glyph_id: "g-running", tone_class: "tone-recover", pill_class: "pill-recover" });
        _fari_mr_71 = _fari_rec_81;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "recover")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_82 = _fariBrand("record", { glyph_id: "g-running", tone_class: "tone-recover", pill_class: "pill-recover" });
        _fari_mr_71 = _fari_rec_82;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "blocked")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_83 = _fariBrand("record", { glyph_id: "g-warn", tone_class: "tone-warn", pill_class: "pill-warn" });
        _fari_mr_71 = _fari_rec_83;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "failed")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_84 = _fariBrand("record", { glyph_id: "g-err", tone_class: "tone-err", pill_class: "pill-err" });
        _fari_mr_71 = _fari_rec_84;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "skipped")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_85 = _fariBrand("record", { glyph_id: "g-skipped", tone_class: "tone-muted", pill_class: "pill-skipped" });
        _fari_mr_71 = _fari_rec_85;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "cancelled")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_86 = _fariBrand("record", { glyph_id: "g-cancelled", tone_class: "tone-muted", pill_class: "pill-cancelled" });
        _fari_mr_71 = _fari_rec_86;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "superseded")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_87 = _fariBrand("record", { glyph_id: "g-superseded", tone_class: "tone-superseded", pill_class: "pill-superseded" });
        _fari_mr_71 = _fari_rec_87;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_70, "bypassed")) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_88 = _fariBrand("record", { glyph_id: "g-skipped", tone_class: "tone-muted", pill_class: "pill-bypassed" });
        _fari_mr_71 = _fari_rec_88;
      }
    }
  }
  if (!_fari_mmatched_72) {
    if (true) {
      if (true) {
        _fari_mmatched_72 = true;
        const _fari_rec_89 = _fariBrand("record", { glyph_id: "g-pending", tone_class: "tone-muted", pill_class: "" });
        _fari_mr_71 = _fari_rec_89;
      }
    }
  }
  if (!_fari_mmatched_72) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  const base = _fari_mr_71;
  let _fari_and_90 = false;
  if (is_sealed) {
    const _fari_op_91 = b;
    _fari_and_90 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_91, "waiting"));
  }
  const seal_wait = _fari_and_90;
  let _fari_and_92 = false;
  if (is_accord) {
    const _fari_op_93 = b;
    _fari_and_92 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_93, "waiting"));
  }
  const acc_wait = _fari_and_92;
  let _fari_if_94;
  if (is_cluster) {
    _fari_if_94 = "g-cluster";
  } else {
    let _fari_if_95;
    if (seal_wait) {
      _fari_if_95 = "g-lock";
    } else {
      _fari_if_95 = base.glyph_id;
    }
    _fari_if_94 = _fari_if_95;
  }
  const g0 = _fari_if_94;
  let _fari_if_96;
  if (seal_wait) {
    _fari_if_96 = "tone-sealed";
  } else {
    let _fari_if_97;
    if (acc_wait) {
      _fari_if_97 = "tone-warn";
    } else {
      _fari_if_97 = base.tone_class;
    }
    _fari_if_96 = _fari_if_97;
  }
  const t0 = _fari_if_96;
  let _fari_if_98;
  if (seal_wait) {
    _fari_if_98 = "pill-sealed";
  } else {
    let _fari_if_99;
    if (acc_wait) {
      _fari_if_99 = "pill-warn";
    } else {
      _fari_if_99 = base.pill_class;
    }
    _fari_if_98 = _fari_if_99;
  }
  const p0 = _fari_if_98;
  const _fari_op_100 = g0;
  const _fari_op_101 = t0;
  const _fari_rec_102 = _fariBrand("record", { glyph_id: _fari_op_100, tone_class: _fari_op_101, pill_class: p0 });
  return _fari_rec_102;
}

function canonical_icon_key(lower) {
  lower = _fariValidate(_FARI_SCH_2, lower, "lower");
  const _fari_ms_103 = lower;
  let _fari_mr_104 = undefined;
  let _fari_mmatched_105 = false;
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_103, "star-rose")) {
      if (true) {
        _fari_mmatched_105 = true;
        _fari_mr_104 = "octagram";
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_103, "rose")) {
      if (true) {
        _fari_mmatched_105 = true;
        _fari_mr_104 = "opus";
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_103, "trefoil")) {
      if (true) {
        _fari_mmatched_105 = true;
        _fari_mr_104 = "sonnet";
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_103, "oculus")) {
      if (true) {
        _fari_mmatched_105 = true;
        _fari_mr_104 = "haiku";
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (true) {
      if (true) {
        _fari_mmatched_105 = true;
        _fari_mr_104 = lower;
      }
    }
  }
  if (!_fari_mmatched_105) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_104;
}

function lookup_element_plasma(key) {
  key = _fariValidate(_FARI_SCH_4, key, "key");
  const _fari_ms_106 = key;
  let _fari_mr_107 = undefined;
  let _fari_mmatched_108 = false;
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "h")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_109 = [1];
        const _fari_op_110 = _fari_seq_109;
        const _fari_rec_111 = _fariBrand("record", { found: true, z: 1, shells: _fari_op_110, core: "", celestial: false, cathedral: false, emblem: false, c0: "#f43f5e", c1: "#38bdf8", c2: "#ffe4e6" });
        _fari_mr_107 = _fari_rec_111;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "he")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_112 = [2];
        const _fari_op_113 = _fari_seq_112;
        const _fari_rec_114 = _fariBrand("record", { found: true, z: 2, shells: _fari_op_113, core: "", celestial: false, cathedral: false, emblem: false, c0: "#fbbf24", c1: "#fb923c", c2: "#fef3c7" });
        _fari_mr_107 = _fari_rec_114;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "li")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_115 = [2, 1];
        const _fari_op_116 = _fari_seq_115;
        const _fari_rec_117 = _fariBrand("record", { found: true, z: 3, shells: _fari_op_116, core: "", celestial: false, cathedral: false, emblem: false, c0: "#e11d48", c1: "#fb7185", c2: "#ffe4e6" });
        _fari_mr_107 = _fari_rec_117;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "b")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_118 = [2, 3];
        const _fari_op_119 = _fari_seq_118;
        const _fari_rec_120 = _fariBrand("record", { found: true, z: 5, shells: _fari_op_119, core: "", celestial: false, cathedral: false, emblem: false, c0: "#22c55e", c1: "#4ade80", c2: "#dcfce7" });
        _fari_mr_107 = _fari_rec_120;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "c")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_121 = [2, 4];
        const _fari_op_122 = _fari_seq_121;
        const _fari_rec_123 = _fariBrand("record", { found: true, z: 6, shells: _fari_op_122, core: "", celestial: false, cathedral: false, emblem: false, c0: "#2dd4bf", c1: "#38bdf8", c2: "#ccfbf1" });
        _fari_mr_107 = _fari_rec_123;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "ne")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_124 = [2, 8];
        const _fari_op_125 = _fari_seq_124;
        const _fari_rec_126 = _fariBrand("record", { found: true, z: 10, shells: _fari_op_125, core: "", celestial: false, cathedral: false, emblem: false, c0: "#ff5722", c1: "#ff9800", c2: "#fff3c4" });
        _fari_mr_107 = _fari_rec_126;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "si")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_127 = [2, 8, 4];
        const _fari_op_128 = _fari_seq_127;
        const _fari_rec_129 = _fariBrand("record", { found: true, z: 14, shells: _fari_op_128, core: "", celestial: false, cathedral: false, emblem: false, c0: "#93c5fd", c1: "#818cf8", c2: "#eff6ff" });
        _fari_mr_107 = _fari_rec_129;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "ar")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_130 = [2, 8, 8];
        const _fari_op_131 = _fari_seq_130;
        const _fari_rec_132 = _fariBrand("record", { found: true, z: 18, shells: _fari_op_131, core: "", celestial: false, cathedral: false, emblem: false, c0: "#a855f7", c1: "#6366f1", c2: "#f3e8ff" });
        _fari_mr_107 = _fari_rec_132;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "ti")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_133 = [2, 8, 10, 2];
        const _fari_op_134 = _fari_seq_133;
        const _fari_rec_135 = _fariBrand("record", { found: true, z: 22, shells: _fari_op_134, core: "", celestial: false, cathedral: false, emblem: false, c0: "#60a5fa", c1: "#38bdf8", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_135;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "ga")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_136 = [2, 8, 18, 3];
        const _fari_op_137 = _fari_seq_136;
        const _fari_rec_138 = _fariBrand("record", { found: true, z: 31, shells: _fari_op_137, core: "", celestial: false, cathedral: false, emblem: false, c0: "#8b5cf6", c1: "#c084fc", c2: "#ede9fe" });
        _fari_mr_107 = _fari_rec_138;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "kr")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_139 = [2, 8, 18, 8];
        const _fari_op_140 = _fari_seq_139;
        const _fari_rec_141 = _fariBrand("record", { found: true, z: 36, shells: _fari_op_140, core: "", celestial: false, cathedral: false, emblem: false, c0: "#34d399", c1: "#c084fc", c2: "#f0fdf4" });
        _fari_mr_107 = _fari_rec_141;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "xe")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_142 = [2, 8, 18, 18, 8];
        const _fari_op_143 = _fari_seq_142;
        const _fari_rec_144 = _fariBrand("record", { found: true, z: 54, shells: _fari_op_143, core: "", celestial: false, cathedral: false, emblem: false, c0: "#818cf8", c1: "#38bdf8", c2: "#eef2ff" });
        _fari_mr_107 = _fari_rec_144;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "pro-next")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_145 = [4];
        const _fari_op_146 = _fari_seq_145;
        const _fari_rec_147 = _fariBrand("record", { found: true, z: 4, shells: _fari_op_146, core: "nova", celestial: false, cathedral: false, emblem: false, c0: "#f59e0b", c1: "#fde047", c2: "#fffbeb" });
        _fari_mr_107 = _fari_rec_147;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "flash-next")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_148 = [5];
        const _fari_op_149 = _fari_seq_148;
        const _fari_rec_150 = _fariBrand("record", { found: true, z: 5, shells: _fari_op_149, core: "bolt", celestial: false, cathedral: false, emblem: false, c0: "#fb923c", c1: "#fde047", c2: "#fffbeb" });
        _fari_mr_107 = _fari_rec_150;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "flash-lite")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_151 = [1];
        const _fari_op_152 = _fari_seq_151;
        const _fari_rec_153 = _fariBrand("record", { found: true, z: 1, shells: _fari_op_152, core: "bolt", celestial: false, cathedral: false, emblem: false, c0: "#14b8a6", c1: "#5eead4", c2: "#f0fdfa" });
        _fari_mr_107 = _fari_rec_153;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "3p")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_154 = [6];
        const _fari_op_155 = _fari_seq_154;
        const _fari_rec_156 = _fariBrand("record", { found: true, z: 6, shells: _fari_op_155, core: "starburst", celestial: false, cathedral: false, emblem: false, c0: "#94a3b8", c1: "#cbd5e1", c2: "#e2e8f0" });
        _fari_mr_107 = _fari_rec_156;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "astra")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_157 = [7];
        const _fari_op_158 = _fari_seq_157;
        const _fari_rec_159 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_158, core: "", celestial: true, cathedral: false, emblem: false, c0: "#38bdf8", c1: "#818cf8", c2: "#e0f2fe" });
        _fari_mr_107 = _fari_rec_159;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "sol")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_160 = [4];
        const _fari_op_161 = _fari_seq_160;
        const _fari_rec_162 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_161, core: "", celestial: true, cathedral: false, emblem: false, c0: "#fbbf24", c1: "#f97316", c2: "#fef9c3" });
        _fari_mr_107 = _fari_rec_162;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "terra")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_163 = [1];
        const _fari_op_164 = _fari_seq_163;
        const _fari_rec_165 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_164, core: "", celestial: true, cathedral: false, emblem: false, c0: "#3b82f6", c1: "#2dd4bf", c2: "#e0f2fe" });
        _fari_mr_107 = _fari_rec_165;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "luna")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_166 = [1];
        const _fari_op_167 = _fari_seq_166;
        const _fari_rec_168 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_167, core: "", celestial: true, cathedral: false, emblem: false, c0: "#94a3b8", c1: "#7dd3fc", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_168;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "octagram")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_169 = [8];
        const _fari_op_170 = _fari_seq_169;
        const _fari_rec_171 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_170, core: "", celestial: false, cathedral: true, emblem: false, c0: "#a855f7", c1: "#facc15", c2: "#fef3c7" });
        _fari_mr_107 = _fari_rec_171;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "opus")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_172 = [12];
        const _fari_op_173 = _fari_seq_172;
        const _fari_rec_174 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_173, core: "", celestial: false, cathedral: true, emblem: false, c0: "#f97316", c1: "#fbbf24", c2: "#fef3c7" });
        _fari_mr_107 = _fari_rec_174;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "lancet")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_175 = [6];
        const _fari_op_176 = _fari_seq_175;
        const _fari_rec_177 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_176, core: "", celestial: false, cathedral: true, emblem: false, c0: "#f472b6", c1: "#c084fc", c2: "#fdf2f8" });
        _fari_mr_107 = _fari_rec_177;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "sonnet")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_178 = [3];
        const _fari_op_179 = _fari_seq_178;
        const _fari_rec_180 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_179, core: "", celestial: false, cathedral: true, emblem: false, c0: "#fb923c", c1: "#fdba74", c2: "#fff7ed" });
        _fari_mr_107 = _fari_rec_180;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "haiku")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_181 = [3];
        const _fari_op_182 = _fari_seq_181;
        const _fari_rec_183 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_182, core: "", celestial: false, cathedral: true, emblem: false, c0: "#2dd4bf", c1: "#a7f3d0", c2: "#ccfbf1" });
        _fari_mr_107 = _fari_rec_183;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "grok")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_184 = [1];
        const _fari_op_185 = _fari_seq_184;
        const _fari_rec_186 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_185, core: "", celestial: false, cathedral: false, emblem: true, c0: "#e2e8f0", c1: "#cbd5e1", c2: "#ffffff" });
        _fari_mr_107 = _fari_rec_186;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "grok-heavy")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_187 = [2];
        const _fari_op_188 = _fari_seq_187;
        const _fari_rec_189 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_188, core: "", celestial: false, cathedral: false, emblem: true, c0: "#c7d2fe", c1: "#a5b4fc", c2: "#ffffff" });
        _fari_mr_107 = _fari_rec_189;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "grok-fast")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_190 = [1];
        const _fari_op_191 = _fari_seq_190;
        const _fari_rec_192 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_191, core: "", celestial: false, cathedral: false, emblem: true, c0: "#cbd5e1", c1: "#94a3b8", c2: "#ffffff" });
        _fari_mr_107 = _fari_rec_192;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "composer")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_193 = [3];
        const _fari_op_194 = _fari_seq_193;
        const _fari_rec_195 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_194, core: "", celestial: false, cathedral: false, emblem: true, c0: "#93c5fd", c1: "#60a5fa", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_195;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "composer-fast")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_196 = [3];
        const _fari_op_197 = _fari_seq_196;
        const _fari_rec_198 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_197, core: "", celestial: false, cathedral: false, emblem: true, c0: "#67e8f9", c1: "#22d3ee", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_198;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "deepseek")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_199 = [2];
        const _fari_op_200 = _fari_seq_199;
        const _fari_rec_201 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_200, core: "", celestial: false, cathedral: false, emblem: true, c0: "#4d6bfe", c1: "#60a5fa", c2: "#bae6fd" });
        _fari_mr_107 = _fari_rec_201;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "deepseek-fast")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_202 = [1];
        const _fari_op_203 = _fari_seq_202;
        const _fari_rec_204 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_203, core: "", celestial: false, cathedral: false, emblem: true, c0: "#38bdf8", c1: "#3b82f6", c2: "#bae6fd" });
        _fari_mr_107 = _fari_rec_204;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "qwen")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_205 = [6];
        const _fari_op_206 = _fari_seq_205;
        const _fari_rec_207 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_206, core: "", celestial: false, cathedral: false, emblem: true, c0: "#7c6cff", c1: "#a855f7", c2: "#e9d5ff" });
        _fari_mr_107 = _fari_rec_207;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "kimi")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_208 = [1];
        const _fari_op_209 = _fari_seq_208;
        const _fari_rec_210 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_209, core: "", celestial: false, cathedral: false, emblem: true, c0: "#38bdf8", c1: "#7dd3fc", c2: "#f1f5f9" });
        _fari_mr_107 = _fari_rec_210;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "glm")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_211 = [3];
        const _fari_op_212 = _fari_seq_211;
        const _fari_rec_213 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_212, core: "", celestial: false, cathedral: false, emblem: true, c0: "#10b981", c1: "#6ee7b7", c2: "#ecfdf5" });
        _fari_mr_107 = _fari_rec_213;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "minimax")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_214 = [5];
        const _fari_op_215 = _fari_seq_214;
        const _fari_rec_216 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_215, core: "", celestial: false, cathedral: false, emblem: true, c0: "#f43f5e", c1: "#fb7185", c2: "#fecdd3" });
        _fari_mr_107 = _fari_rec_216;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "mistral")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_217 = [5];
        const _fari_op_218 = _fari_seq_217;
        const _fari_rec_219 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_218, core: "", celestial: false, cathedral: false, emblem: true, c0: "#ff8205", c1: "#ffaf00", c2: "#fff7ed" });
        _fari_mr_107 = _fari_rec_219;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "llama")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_220 = [2];
        const _fari_op_221 = _fari_seq_220;
        const _fari_rec_222 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_221, core: "", celestial: false, cathedral: false, emblem: true, c0: "#0082fb", c1: "#38bdf8", c2: "#e0f2fe" });
        _fari_mr_107 = _fari_rec_222;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "gemma")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_223 = [6];
        const _fari_op_224 = _fari_seq_223;
        const _fari_rec_225 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_224, core: "", celestial: false, cathedral: false, emblem: true, c0: "#67e8f9", c1: "#60a5fa", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_225;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "gpt-oss")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_226 = [3];
        const _fari_op_227 = _fari_seq_226;
        const _fari_rec_228 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_227, core: "", celestial: false, cathedral: false, emblem: true, c0: "#2dd4bf", c1: "#5eead4", c2: "#f8fafc" });
        _fari_mr_107 = _fari_rec_228;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_106, "nemotron")) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_229 = [2];
        const _fari_op_230 = _fari_seq_229;
        const _fari_rec_231 = _fariBrand("record", { found: true, z: 0, shells: _fari_op_230, core: "", celestial: false, cathedral: false, emblem: true, c0: "#76b900", c1: "#a3e635", c2: "#ecfccb" });
        _fari_mr_107 = _fari_rec_231;
      }
    }
  }
  if (!_fari_mmatched_108) {
    if (true) {
      if (true) {
        _fari_mmatched_108 = true;
        const _fari_seq_232 = [];
        const _fari_op_233 = _fari_seq_232;
        const _fari_rec_234 = _fariBrand("record", { found: false, z: 0, shells: _fari_op_233, core: "", celestial: false, cathedral: false, emblem: false, c0: "", c1: "", c2: "" });
        _fari_mr_107 = _fari_rec_234;
      }
    }
  }
  if (!_fari_mmatched_108) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_107;
}

function lookup_element_model_entry(key) {
  key = _fariValidate(_FARI_SCH_4, key, "key");
  const _fari_ms_235 = key;
  let _fari_mr_236 = undefined;
  let _fari_mmatched_237 = false;
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "h")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_238 = _fariBrand("record", { found: true, key: "h", tone: "h", symbol: "H", atomic_num: "1" });
        _fari_mr_236 = _fari_rec_238;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "he")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_239 = _fariBrand("record", { found: true, key: "he", tone: "he", symbol: "He", atomic_num: "2" });
        _fari_mr_236 = _fari_rec_239;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "li")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_240 = _fariBrand("record", { found: true, key: "li", tone: "li", symbol: "Li", atomic_num: "3" });
        _fari_mr_236 = _fari_rec_240;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "b")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_241 = _fariBrand("record", { found: true, key: "b", tone: "b", symbol: "B", atomic_num: "5" });
        _fari_mr_236 = _fari_rec_241;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "c")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_242 = _fariBrand("record", { found: true, key: "c", tone: "c", symbol: "C", atomic_num: "6" });
        _fari_mr_236 = _fari_rec_242;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "ne")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_243 = _fariBrand("record", { found: true, key: "ne", tone: "ne", symbol: "Ne", atomic_num: "10" });
        _fari_mr_236 = _fari_rec_243;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "si")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_244 = _fariBrand("record", { found: true, key: "si", tone: "si", symbol: "Si", atomic_num: "14" });
        _fari_mr_236 = _fari_rec_244;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "ar")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_245 = _fariBrand("record", { found: true, key: "ar", tone: "ar", symbol: "Ar", atomic_num: "18" });
        _fari_mr_236 = _fari_rec_245;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "ti")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_246 = _fariBrand("record", { found: true, key: "ti", tone: "ti", symbol: "Ti", atomic_num: "22" });
        _fari_mr_236 = _fari_rec_246;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "ga")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_247 = _fariBrand("record", { found: true, key: "ga", tone: "ga", symbol: "Ga", atomic_num: "31" });
        _fari_mr_236 = _fari_rec_247;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "kr")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_248 = _fariBrand("record", { found: true, key: "kr", tone: "kr", symbol: "Kr", atomic_num: "36" });
        _fari_mr_236 = _fari_rec_248;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "xe")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_249 = _fariBrand("record", { found: true, key: "xe", tone: "xe", symbol: "Xe", atomic_num: "54" });
        _fari_mr_236 = _fari_rec_249;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "flash-lite")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_250 = _fariBrand("record", { found: true, key: "flash-next", tone: "lite", symbol: "⚡", atomic_num: "" });
        _fari_mr_236 = _fari_rec_250;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "flash-next")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_251 = _fariBrand("record", { found: true, key: "flash-next", tone: "flash", symbol: "⚡", atomic_num: "" });
        _fari_mr_236 = _fari_rec_251;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "flash")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_252 = _fariBrand("record", { found: true, key: "flash-next", tone: "flash", symbol: "⚡", atomic_num: "" });
        _fari_mr_236 = _fari_rec_252;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "pro-next")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_253 = _fariBrand("record", { found: true, key: "pro-next", tone: "pro", symbol: "✦", atomic_num: "" });
        _fari_mr_236 = _fari_rec_253;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "pro-max")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_254 = _fariBrand("record", { found: true, key: "pro-next", tone: "pro", symbol: "✦", atomic_num: "" });
        _fari_mr_236 = _fari_rec_254;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "pro")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_255 = _fariBrand("record", { found: true, key: "pro-next", tone: "pro", symbol: "✦", atomic_num: "" });
        _fari_mr_236 = _fari_rec_255;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "astra")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_256 = _fariBrand("record", { found: true, key: "astra", tone: "astra", symbol: "✧", atomic_num: "" });
        _fari_mr_236 = _fari_rec_256;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "sol")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_257 = _fariBrand("record", { found: true, key: "sol", tone: "sol", symbol: "☉", atomic_num: "" });
        _fari_mr_236 = _fari_rec_257;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "terra")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_258 = _fariBrand("record", { found: true, key: "terra", tone: "terra", symbol: "⊕", atomic_num: "" });
        _fari_mr_236 = _fari_rec_258;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "luna")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_259 = _fariBrand("record", { found: true, key: "luna", tone: "luna", symbol: "☾", atomic_num: "" });
        _fari_mr_236 = _fari_rec_259;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "octagram")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_260 = _fariBrand("record", { found: true, key: "octagram", tone: "octagram", symbol: "Oc", atomic_num: "" });
        _fari_mr_236 = _fari_rec_260;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "opus")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_261 = _fariBrand("record", { found: true, key: "opus", tone: "opus", symbol: "Op", atomic_num: "" });
        _fari_mr_236 = _fari_rec_261;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "lancet")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_262 = _fariBrand("record", { found: true, key: "lancet", tone: "lancet", symbol: "La", atomic_num: "" });
        _fari_mr_236 = _fari_rec_262;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "sonnet")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_263 = _fariBrand("record", { found: true, key: "sonnet", tone: "sonnet", symbol: "So", atomic_num: "" });
        _fari_mr_236 = _fari_rec_263;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "haiku")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_264 = _fariBrand("record", { found: true, key: "haiku", tone: "haiku", symbol: "Ha", atomic_num: "" });
        _fari_mr_236 = _fari_rec_264;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "grok")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_265 = _fariBrand("record", { found: true, key: "grok", tone: "grok", symbol: "Gk", atomic_num: "" });
        _fari_mr_236 = _fari_rec_265;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "grok-heavy")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_266 = _fariBrand("record", { found: true, key: "grok-heavy", tone: "grok-heavy", symbol: "GH", atomic_num: "" });
        _fari_mr_236 = _fari_rec_266;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "grok-fast")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_267 = _fariBrand("record", { found: true, key: "grok-fast", tone: "grok-fast", symbol: "Gf", atomic_num: "" });
        _fari_mr_236 = _fari_rec_267;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "composer")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_268 = _fariBrand("record", { found: true, key: "composer", tone: "composer", symbol: "Cm", atomic_num: "" });
        _fari_mr_236 = _fari_rec_268;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "composer-fast")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_269 = _fariBrand("record", { found: true, key: "composer-fast", tone: "composer-fast", symbol: "Cf", atomic_num: "" });
        _fari_mr_236 = _fari_rec_269;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "deepseek")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_270 = _fariBrand("record", { found: true, key: "deepseek", tone: "deepseek", symbol: "DS", atomic_num: "" });
        _fari_mr_236 = _fari_rec_270;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "deepseek-fast")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_271 = _fariBrand("record", { found: true, key: "deepseek-fast", tone: "deepseek-fast", symbol: "DF", atomic_num: "" });
        _fari_mr_236 = _fari_rec_271;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "qwen")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_272 = _fariBrand("record", { found: true, key: "qwen", tone: "qwen", symbol: "Qw", atomic_num: "" });
        _fari_mr_236 = _fari_rec_272;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "kimi")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_273 = _fariBrand("record", { found: true, key: "kimi", tone: "kimi", symbol: "Km", atomic_num: "" });
        _fari_mr_236 = _fari_rec_273;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "glm")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_274 = _fariBrand("record", { found: true, key: "glm", tone: "glm", symbol: "Gl", atomic_num: "" });
        _fari_mr_236 = _fari_rec_274;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "minimax")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_275 = _fariBrand("record", { found: true, key: "minimax", tone: "minimax", symbol: "MM", atomic_num: "" });
        _fari_mr_236 = _fari_rec_275;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "mistral")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_276 = _fariBrand("record", { found: true, key: "mistral", tone: "mistral", symbol: "Mi", atomic_num: "" });
        _fari_mr_236 = _fari_rec_276;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "llama")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_277 = _fariBrand("record", { found: true, key: "llama", tone: "llama", symbol: "Ll", atomic_num: "" });
        _fari_mr_236 = _fari_rec_277;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "gemma")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_278 = _fariBrand("record", { found: true, key: "gemma", tone: "gemma", symbol: "Gm", atomic_num: "" });
        _fari_mr_236 = _fari_rec_278;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "gpt-oss")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_279 = _fariBrand("record", { found: true, key: "gpt-oss", tone: "gpt-oss", symbol: "GO", atomic_num: "" });
        _fari_mr_236 = _fari_rec_279;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_235, "nemotron")) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_280 = _fariBrand("record", { found: true, key: "nemotron", tone: "nemotron", symbol: "Nm", atomic_num: "" });
        _fari_mr_236 = _fari_rec_280;
      }
    }
  }
  if (!_fari_mmatched_237) {
    if (true) {
      if (true) {
        _fari_mmatched_237 = true;
        const _fari_rec_281 = _fariBrand("record", { found: false, key: "", tone: "", symbol: "", atomic_num: "" });
        _fari_mr_236 = _fari_rec_281;
      }
    }
  }
  if (!_fari_mmatched_237) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_236;
}

function third_party_symbol(hay_lower) {
  hay_lower = _fariValidate(_FARI_SCH_5, hay_lower, "hay_lower");
  if (_fariRegexMatch("\\bopus\\b", hay_lower, 512, 1024)) {
    return "Op";
  }
  if (_fariRegexMatch("\\bsonnet\\b", hay_lower, 512, 1024)) {
    return "So";
  }
  if (_fariRegexMatch("\\bhaiku\\b", hay_lower, 512, 1024)) {
    return "Ha";
  }
  if (_fariRegexMatch("\\bclaude\\b|\\banthropic\\b", hay_lower, 512, 1024)) {
    return "Cl";
  }
  if (_fariRegexMatch("\\bcodex\\b", hay_lower, 512, 1024)) {
    return "Cx";
  }
  if (_fariRegexMatch("\\bgpt[\\u{9}-\\u{a}\\u{c}-\\u{d} ]+oss\\b", hay_lower, 512, 1024)) {
    return "GO";
  }
  if (_fariRegexMatch("\\bgpt\\b|\\bopenai\\b|\\bo[13-4](?:-|\\b)", hay_lower, 512, 1024)) {
    return "GP";
  }
  if (_fariRegexMatch("\\bcomposer[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Cm";
  }
  if (_fariRegexMatch("\\bgrok[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Gk";
  }
  if (_fariRegexMatch("\\bdeepseek[0-9]*\\b", hay_lower, 512, 1024)) {
    return "DS";
  }
  if (_fariRegexMatch("\\bqwen[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Qw";
  }
  if (_fariRegexMatch("\\bkimi[0-9]*\\b|\\bmoonshot\\b", hay_lower, 512, 1024)) {
    return "Km";
  }
  if (_fariRegexMatch("\\bglm[0-9]*\\b|\\bchatglm[0-9]*\\b|\\bzhipu\\b|\\bz\\.ai\\b", hay_lower, 512, 1024)) {
    return "Gl";
  }
  if (_fariRegexMatch("\\bminimax[0-9]*\\b", hay_lower, 512, 1024)) {
    return "MM";
  }
  if (_fariRegexMatch("\\b(?:mi(?:stral|xtral)|codestral|devstral|m(?:agistral|inistral))[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Mi";
  }
  if (_fariRegexMatch("\\b(?:code)?llama[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Ll";
  }
  if (_fariRegexMatch("\\b(?:code)?gemma[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Gm";
  }
  if (_fariRegexMatch("\\bnemotron[0-9]*\\b", hay_lower, 512, 1024)) {
    return "Nm";
  }
  return "3P";
}

function match_known_model_entry(hay_lower) {
  hay_lower = _fariValidate(_FARI_SCH_5, hay_lower, "hay_lower");
  if (_fariRegexMatch("\\bastra\\b", hay_lower, 512, 1024)) {
    const _fari_call_282 = lookup_element_model_entry("astra");
    return _fari_call_282;
  }
  if (_fariRegexMatch("\\bsol\\b", hay_lower, 512, 1024)) {
    const _fari_call_283 = lookup_element_model_entry("sol");
    return _fari_call_283;
  }
  if (_fariRegexMatch("\\bterra\\b", hay_lower, 512, 1024)) {
    const _fari_call_284 = lookup_element_model_entry("terra");
    return _fari_call_284;
  }
  if (_fariRegexMatch("\\bluna\\b", hay_lower, 512, 1024)) {
    const _fari_call_285 = lookup_element_model_entry("luna");
    return _fari_call_285;
  }
  if (_fariRegexMatch("\\bopus\\b", hay_lower, 512, 1024)) {
    const _fari_call_286 = lookup_element_model_entry("opus");
    return _fari_call_286;
  }
  if (_fariRegexMatch("\\bsonnet\\b", hay_lower, 512, 1024)) {
    const _fari_call_287 = lookup_element_model_entry("sonnet");
    return _fari_call_287;
  }
  if (_fariRegexMatch("\\bhaiku\\b", hay_lower, 512, 1024)) {
    const _fari_call_288 = lookup_element_model_entry("haiku");
    return _fari_call_288;
  }
  if (_fariRegexMatch("\\bcomposer[0-9]*\\b", hay_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:fast|mini|lite|turbo)\\b", hay_lower, 512, 1024)) {
      const _fari_call_289 = lookup_element_model_entry("composer-fast");
      return _fari_call_289;
    }
    const _fari_call_290 = lookup_element_model_entry("composer");
    return _fari_call_290;
  }
  if (_fariRegexMatch("\\bgrok[0-9]*\\b", hay_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:heavy|max|ultra)\\b", hay_lower, 512, 1024)) {
      const _fari_call_291 = lookup_element_model_entry("grok-heavy");
      return _fari_call_291;
    }
    if (_fariRegexMatch("\\b(?:fast|mini|lite|turbo|flash)\\b", hay_lower, 512, 1024)) {
      const _fari_call_292 = lookup_element_model_entry("grok-fast");
      return _fari_call_292;
    }
    const _fari_call_293 = lookup_element_model_entry("grok");
    return _fari_call_293;
  }
  if (_fariRegexMatch("\\bdeepseek[0-9]*\\b", hay_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:f(?:ast|lash)|lite|mini|turbo)\\b", hay_lower, 512, 1024)) {
      const _fari_call_294 = lookup_element_model_entry("deepseek-fast");
      return _fari_call_294;
    }
    const _fari_call_295 = lookup_element_model_entry("deepseek");
    return _fari_call_295;
  }
  if (_fariRegexMatch("\\bgpt[\\u{9}-\\u{a}\\u{c}-\\u{d} ]+oss\\b", hay_lower, 512, 1024)) {
    const _fari_call_296 = lookup_element_model_entry("gpt-oss");
    return _fari_call_296;
  }
  if (_fariRegexMatch("\\bqwen[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_297 = lookup_element_model_entry("qwen");
    return _fari_call_297;
  }
  if (_fariRegexMatch("\\bkimi[0-9]*\\b|\\bmoonshot\\b", hay_lower, 512, 1024)) {
    const _fari_call_298 = lookup_element_model_entry("kimi");
    return _fari_call_298;
  }
  if (_fariRegexMatch("\\bglm[0-9]*\\b|\\bchatglm[0-9]*\\b|\\bzhipu\\b", hay_lower, 512, 1024)) {
    const _fari_call_299 = lookup_element_model_entry("glm");
    return _fari_call_299;
  }
  if (_fariRegexMatch("\\bminimax[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_300 = lookup_element_model_entry("minimax");
    return _fari_call_300;
  }
  if (_fariRegexMatch("\\b(?:mi(?:stral|xtral)|codestral|devstral|m(?:agistral|inistral))[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_301 = lookup_element_model_entry("mistral");
    return _fari_call_301;
  }
  if (_fariRegexMatch("\\b(?:code)?llama[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_302 = lookup_element_model_entry("llama");
    return _fari_call_302;
  }
  if (_fariRegexMatch("\\b(?:code)?gemma[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_303 = lookup_element_model_entry("gemma");
    return _fari_call_303;
  }
  if (_fariRegexMatch("\\bnemotron[0-9]*\\b", hay_lower, 512, 1024)) {
    const _fari_call_304 = lookup_element_model_entry("nemotron");
    return _fari_call_304;
  }
  if (_fariRegexMatch("\\b(?:claude|anthropic|openai|gpt|codex|xai|ollama|lmstudio|3p)\\b|\\bo[13-4](?:-|\\b)", hay_lower, 512, 1024)) {
    const _fari_call_305 = third_party_symbol(hay_lower);
    const _fari_op_306 = _fari_call_305;
    const _fari_rec_307 = _fariBrand("record", { found: true, key: "3p", tone: "3p", symbol: _fari_op_306, atomic_num: "" });
    return _fari_rec_307;
  }
  if (_fariRegexMatch("\\b(?:flash[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*)?lite\\b|\\btrivial\\b", hay_lower, 512, 1024)) {
    const _fari_call_308 = lookup_element_model_entry("flash-lite");
    return _fari_call_308;
  }
  if (_fariRegexMatch("\\bpro[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*(?:max|next|high|ultra)?\\b|\\bcritical\\b", hay_lower, 512, 1024)) {
    const _fari_call_309 = lookup_element_model_entry("pro-next");
    return _fari_call_309;
  }
  if (_fariRegexMatch("\\bflash(?:[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*(?:next|high|standard))?\\b|\\bstandard\\b", hay_lower, 512, 1024)) {
    const _fari_call_310 = lookup_element_model_entry("flash-next");
    return _fari_call_310;
  }
  const _fari_rec_311 = _fariBrand("record", { found: false, key: "", tone: "", symbol: "", atomic_num: "" });
  return _fari_rec_311;
}

function compact_model_tag_rule(norm_lower) {
  norm_lower = _fariValidate(_FARI_SCH_5, norm_lower, "norm_lower");
  if (_fariRegexMatch("\\bastra\\b", norm_lower, 512, 1024)) {
    return "astra";
  }
  if (_fariRegexMatch("\\bsol\\b", norm_lower, 512, 1024)) {
    return "sol";
  }
  if (_fariRegexMatch("\\bterra\\b", norm_lower, 512, 1024)) {
    return "terra";
  }
  if (_fariRegexMatch("\\bluna\\b", norm_lower, 512, 1024)) {
    return "luna";
  }
  if (_fariRegexMatch("\\bcomposer[0-9]*\\b", norm_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:fast|mini|lite|turbo)\\b", norm_lower, 512, 1024)) {
      return "comp-f";
    }
    return "comp";
  }
  if (_fariRegexMatch("\\bgrok[0-9]*\\b", norm_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:heavy|max|ultra)\\b", norm_lower, 512, 1024)) {
      return "grok-h";
    }
    if (_fariRegexMatch("\\b(?:fast|mini|lite|turbo|flash)\\b", norm_lower, 512, 1024)) {
      return "grok-f";
    }
    return "grok";
  }
  if (_fariRegexMatch("\\bdeepseek[0-9]*\\b", norm_lower, 512, 1024)) {
    if (_fariRegexMatch("\\b(?:f(?:ast|lash)|lite|mini|turbo)\\b", norm_lower, 512, 1024)) {
      return "ds-fast";
    }
    return "ds";
  }
  if (_fariRegexMatch("\\bgpt[\\u{9}-\\u{a}\\u{c}-\\u{d} ]+oss\\b", norm_lower, 512, 1024)) {
    return "gpt-oss";
  }
  if (_fariRegexMatch("\\bqwen[0-9]*\\b", norm_lower, 512, 1024)) {
    return "qwen";
  }
  if (_fariRegexMatch("\\bkimi[0-9]*\\b|\\bmoonshot\\b", norm_lower, 512, 1024)) {
    return "kimi";
  }
  if (_fariRegexMatch("\\bglm[0-9]*\\b|\\bchatglm[0-9]*\\b|\\bzhipu\\b", norm_lower, 512, 1024)) {
    return "glm";
  }
  if (_fariRegexMatch("\\bminimax[0-9]*\\b", norm_lower, 512, 1024)) {
    return "minimax";
  }
  if (_fariRegexMatch("\\b(?:mi(?:stral|xtral)|codestral|devstral|m(?:agistral|inistral))[0-9]*\\b", norm_lower, 512, 1024)) {
    return "mistral";
  }
  if (_fariRegexMatch("\\b(?:code)?llama[0-9]*\\b", norm_lower, 512, 1024)) {
    return "llama";
  }
  if (_fariRegexMatch("\\b(?:code)?gemma[0-9]*\\b", norm_lower, 512, 1024)) {
    return "gemma";
  }
  if (_fariRegexMatch("\\bnemotron[0-9]*\\b", norm_lower, 512, 1024)) {
    return "nemo";
  }
  if (_fariRegexMatch("\\b(?:flash[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*)?lite\\b", norm_lower, 512, 1024)) {
    return "lite";
  }
  if (_fariRegexMatch("\\bflash\\b", norm_lower, 512, 1024)) {
    return "flash";
  }
  if (_fariRegexMatch("\\bpro[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*max\\b", norm_lower, 512, 1024)) {
    return "pro-max";
  }
  if (_fariRegexMatch("\\bpro\\b", norm_lower, 512, 1024)) {
    return "pro";
  }
  if (_fariRegexMatch("\\bopus\\b", norm_lower, 512, 1024)) {
    return "opus";
  }
  if (_fariRegexMatch("\\bsonnet\\b", norm_lower, 512, 1024)) {
    return "sonnet";
  }
  if (_fariRegexMatch("\\bhaiku\\b", norm_lower, 512, 1024)) {
    return "haiku";
  }
  if (_fariRegexMatch("\\bcodex\\b", norm_lower, 512, 1024)) {
    return "codex";
  }
  return "";
}

function hash_palette_key(stem_lower) {
  stem_lower = _fariValidate(_FARI_SCH_6, stem_lower, "stem_lower");
  const bs = _fariUtf8Encode(stem_lower);
  const n = _fariCastNumeric(BigInt(bs.length), "UInt64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  let i = 0;
  let h = 2166136261n;
  let _fari_rep_res_312 = null;
  let _fari_rep_brk_313 = false;
  _fari_rep_1: for (let _fari_rit_314 = 0n; _fari_rit_314 < 260n; _fari_rit_314++) {
    const _fari_op_315 = i;
    if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_315, n) >= 0)) {
      _fari_rep_res_312 = h;
      _fari_rep_brk_313 = true;
      break _fari_rep_1;
    }
    const _fari_op_316 = bs;
    const _fari_op_317 = _fariBytesAt(_fari_op_316, _fariCastNumeric(i, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
    let _fari_uwo_318;
    if (_fari_op_317 && (_fariBrandOf(_fari_op_317) === "option" || _fariBrandOf(_fari_op_317) === undefined) && _fari_op_317.tag === "some") {
      _fari_uwo_318 = _fari_op_317.value;
    } else {
      _fari_uwo_318 = 0;
    }
    const c = _fariCastNumeric(_fari_uwo_318, "UInt8", "UInt64", 0, 0, "half_even", "checked", "reject", "reject");
    const _fari_op_319 = h;
    const _fari_op_320 = _fariBitXor("UInt64", _fari_op_319, c);
    const _fari_op_321 = _fariIntMul("UInt64", _fari_op_320, 16777619n, "checked");
    const next_h = _fariBitAnd("UInt64", _fari_op_321, 4294967295n);
    const _fari_op_322 = i;
    const _fari_cont_323 = _fariIntAdd("Int32", _fari_op_322, 1, "checked");
    const _fari_cont_324 = next_h;
    i = _fari_cont_323;
    h = _fari_cont_324;
    continue _fari_rep_1;
  }
  if (!_fari_rep_brk_313) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  const h_final = _fari_rep_res_312;
  const _fari_op_325 = h_final;
  const idx = _fariCastNumeric(_fariIntMod("UInt64", _fari_op_325, 12n, "checked"), "UInt64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_ms_326 = idx;
  let _fari_mr_327 = undefined;
  let _fari_mmatched_328 = false;
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 0)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "ti";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 1)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "kr";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 2)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "ar";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 3)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "xe";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 4)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "c";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 5)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "b";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 6)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "si";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 7)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "ga";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 8)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "he";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 9)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "li";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_326, 10)) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "h";
      }
    }
  }
  if (!_fari_mmatched_328) {
    if (true) {
      if (true) {
        _fari_mmatched_328 = true;
        _fari_mr_327 = "ne";
      }
    }
  }
  if (!_fari_mmatched_328) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_327;
}

function resolve_gyro_key(key, tone, is_next) {
  key = _fariValidate(_FARI_SCH_4, key, "key");
  tone = _fariValidate(_FARI_SCH_4, tone, "tone");
  is_next = _fariValidate(_FARI_SCH_3, is_next, "is_next");
  const _fari_op_329 = key;
  let _fari_and_330 = false;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_329, "flash-next")) {
    const _fari_op_331 = tone;
    _fari_and_330 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_331, "lite"));
  }
  let _fari_if_332;
  if (_fari_and_330) {
    _fari_if_332 = "flash-lite";
  } else {
    _fari_if_332 = key;
  }
  const base = _fari_if_332;
  const _fari_op_333 = base;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_333, "")) {
    return "";
  }
  if (is_next) {
    const _fari_op_334 = base;
    return _fariStrConcat(_fari_op_334, ":next", 0, 64, "plain", null);
  }
  return base;
}

function short_bucket_label(raw_lower) {
  raw_lower = _fariValidate(_FARI_SCH_6, raw_lower, "raw_lower");
  const _fari_op_335 = raw_lower;
  if (_fariEqTyped(_FARI_SCH_6, _fari_op_335, "")) {
    return "";
  }
  const _fari_op_336 = raw_lower;
  if (_fari_op_336.startsWith("cluster:")) {
    return "cluster";
  }
  const _fari_op_337 = raw_lower;
  if (_fari_op_337.startsWith("unmapped:")) {
    const segs_opt = _fariRegexCapture("^unmapped:[^\\n]*?:([\\u{0}-9;-\\u{d7ff}\\u{e000}-\\u{10ffff}]+):*$", raw_lower, 256, 512, 32, 256, true, false, "plain", null);
    const _fari_ms_338 = segs_opt;
    let _fari_mr_339 = undefined;
    let _fari_mmatched_340 = false;
    if (!_fari_mmatched_340) {
      if (_fari_ms_338 && (_fariBrandOf(_fari_ms_338) === "option" || _fariBrandOf(_fari_ms_338) === undefined) && _fari_ms_338.tag === "some") {
        const segs = _fari_ms_338.value;
        if (true) {
          _fari_mmatched_340 = true;
          const _fari_op_341 = BigInt(segs.length);
          let _fari_if_342;
          if ((_fariCmpTyped(_FARI_SCH_7, _fari_op_341, 1n) > 0)) {
            const _fari_op_343 = segs;
            const _fari_op_344 = _fariSeqGet(_fari_op_343, 1n, "option", null);
            let _fari_uwo_345;
            if (_fari_op_344 && (_fariBrandOf(_fari_op_344) === "option" || _fariBrandOf(_fari_op_344) === undefined) && _fari_op_344.tag === "some") {
              _fari_uwo_345 = _fari_op_344.value;
            } else {
              _fari_uwo_345 = "unmapped";
            }
            const s0 = _fari_uwo_345;
            const _fari_op_346 = s0;
            _fari_if_342 = _fariStrConcat(_fari_op_346, "", 0, 512, "plain", null);
          } else {
            _fari_if_342 = "unmapped";
          }
          _fari_mr_339 = _fari_if_342;
        }
      }
    }
    if (!_fari_mmatched_340) {
      if (_fari_ms_338 && (_fariBrandOf(_fari_ms_338) === "option" || _fariBrandOf(_fari_ms_338) === undefined) && _fari_ms_338.tag === "none") {
        if (true) {
          _fari_mmatched_340 = true;
          _fari_mr_339 = "unmapped";
        }
      }
    }
    if (!_fari_mmatched_340) _fariFail("F5-COVER", "non-exhaustive match at runtime");
    return _fari_mr_339;
  }
  const _fari_op_347 = raw_lower;
  const s1 = _fariRegexReplace("^(?:g(?:oogle|emini)|anthropic|openai)-", _fari_op_347, "", 256, 512, 513, "plain", null);
  const _fari_op_348 = s1;
  const s2 = _fariRegexReplace("-(?:d(?:aily|ropdown|ynamic)|v[0-9]+)$", _fari_op_348, "", 513, 1024, 1027, "plain", null);
  const _fari_op_349 = s2;
  if (_fariEqTyped(_FARI_SCH_8, _fari_op_349, "")) {
    return raw_lower;
  }
  const _fari_op_350 = s2;
  return _fariStrByteSlice(_fari_op_350, 0n, 512n, 0, 512, "plain", null);
}

function format_tokens_parts(num) {
  num = _fariValidate(_FARI_SCH_0, num, "num");
  const _fari_op_351 = num;
  if (_fariFloatRel(">=", _fari_op_351, _fariFloatGuard(1e+07, "canonical", "reject"), "canonical")) {
    const _fari_op_352 = num;
    const _fari_call_353 = round_pos_i32(_fariFloatDiv(_fari_op_352, _fariFloatGuard(100000, "canonical", "reject"), "canonical", "reject"));
    const tenths = _fari_call_353;
    const _fari_op_354 = tenths;
    const _fari_op_355 = _fariIntDiv("Int32", _fari_op_354, 10, "checked");
    const _fari_op_356 = tenths;
    const _fari_op_357 = _fariIntMod("Int32", _fari_op_356, 10, "checked");
    const _fari_rec_358 = _fariBrand("record", { formatted: true, major: _fari_op_355, minor: _fari_op_357, minor_digits: 1, suffix: "M" });
    return _fari_rec_358;
  }
  const _fari_op_359 = num;
  if (_fariFloatRel(">=", _fari_op_359, _fariFloatGuard(1e+06, "canonical", "reject"), "canonical")) {
    const _fari_op_360 = num;
    const _fari_call_361 = round_pos_i32(_fariFloatDiv(_fari_op_360, _fariFloatGuard(10000, "canonical", "reject"), "canonical", "reject"));
    const hundredths = _fari_call_361;
    const _fari_op_362 = hundredths;
    const _fari_op_363 = _fariIntDiv("Int32", _fari_op_362, 100, "checked");
    const _fari_op_364 = hundredths;
    const _fari_op_365 = _fariIntMod("Int32", _fari_op_364, 100, "checked");
    const _fari_rec_366 = _fariBrand("record", { formatted: true, major: _fari_op_363, minor: _fari_op_365, minor_digits: 2, suffix: "M" });
    return _fari_rec_366;
  }
  const _fari_op_367 = num;
  if (_fariFloatRel(">=", _fari_op_367, _fariFloatGuard(100000, "canonical", "reject"), "canonical")) {
    const _fari_op_368 = num;
    const _fari_call_369 = round_pos_i32(_fariFloatDiv(_fari_op_368, _fariFloatGuard(1000, "canonical", "reject"), "canonical", "reject"));
    const ks = _fari_call_369;
    const _fari_op_370 = ks;
    const _fari_rec_371 = _fariBrand("record", { formatted: true, major: _fari_op_370, minor: 0, minor_digits: 0, suffix: "k" });
    return _fari_rec_371;
  }
  const _fari_op_372 = num;
  if (_fariFloatRel(">=", _fari_op_372, _fariFloatGuard(1000, "canonical", "reject"), "canonical")) {
    const _fari_op_373 = num;
    const _fari_call_374 = round_pos_i32(_fariFloatDiv(_fari_op_373, _fariFloatGuard(100, "canonical", "reject"), "canonical", "reject"));
    const kt = _fari_call_374;
    const _fari_op_375 = kt;
    const _fari_op_376 = _fariIntDiv("Int32", _fari_op_375, 10, "checked");
    const _fari_op_377 = kt;
    const _fari_op_378 = _fariIntMod("Int32", _fari_op_377, 10, "checked");
    const _fari_rec_379 = _fariBrand("record", { formatted: true, major: _fari_op_376, minor: _fari_op_378, minor_digits: 1, suffix: "k" });
    return _fari_rec_379;
  }
  const _fari_rec_380 = _fariBrand("record", { formatted: false, major: 0, minor: 0, minor_digits: 0, suffix: "" });
  return _fari_rec_380;
}

function glyph_inner_svg(glyph_id) {
  glyph_id = _fariValidate(_FARI_SCH_2, glyph_id, "glyph_id");
  const _fari_ms_381 = glyph_id;
  let _fari_mr_382 = undefined;
  let _fari_mmatched_383 = false;
  if (!_fari_mmatched_383) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_381, "g-running")) {
      if (true) {
        _fari_mmatched_383 = true;
        _fari_mr_382 = "<circle cx=\"6\" cy=\"6\" r=\"4.1\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.35\" opacity=\"0.24\"/><path class=\"glyph-spinner-arc\" d=\"M6 1.9A4.1 4.1 0 1 1 2.2 7.5\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.6\" stroke-linecap=\"round\"/><circle class=\"glyph-spinner-static\" cx=\"6\" cy=\"6\" r=\"1.8\" fill=\"currentColor\"/>";
      }
    }
  }
  if (!_fari_mmatched_383) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_381, "g-superseded")) {
      if (true) {
        _fari_mmatched_383 = true;
        _fari_mr_382 = "<path d=\"M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\" stroke-linejoin=\"round\"/><path d=\"M7.1 5.8L9.5 8L7.1 10.2\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\" stroke-linejoin=\"round\"/>";
      }
    }
  }
  if (!_fari_mmatched_383) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_381, "g-hold")) {
      if (true) {
        _fari_mmatched_383 = true;
        _fari_mr_382 = "<circle cx=\"6\" cy=\"6\" r=\"4.3\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.25\" opacity=\"0.55\"/><line x1=\"4.6\" y1=\"4.1\" x2=\"4.6\" y2=\"7.9\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\"/><line x1=\"7.4\" y1=\"4.1\" x2=\"7.4\" y2=\"7.9\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\"/>";
      }
    }
  }
  if (!_fari_mmatched_383) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_381, "g-pause")) {
      if (true) {
        _fari_mmatched_383 = true;
        _fari_mr_382 = "<circle cx=\"6\" cy=\"6\" r=\"4.3\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.25\" opacity=\"0.55\"/><line x1=\"4.6\" y1=\"4.1\" x2=\"4.6\" y2=\"7.9\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\"/><line x1=\"7.4\" y1=\"4.1\" x2=\"7.4\" y2=\"7.9\" stroke=\"currentColor\" stroke-width=\"1.45\" stroke-linecap=\"round\"/>";
      }
    }
  }
  if (!_fari_mmatched_383) {
    if (true) {
      if (true) {
        _fari_mmatched_383 = true;
        const _fari_op_384 = _fariStrConcat("<use href=\"#", glyph_id, 0, 76, "plain", null);
        _fari_mr_382 = _fariStrConcat(_fari_op_384, "\"/>", 0, 512, "plain", null);
      }
    }
  }
  if (!_fari_mmatched_383) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_382;
}

function classify_model_status_tag(disabled, frozen, verifier_res, cong_lower, cong_stale) {
  disabled = _fariValidate(_FARI_SCH_3, disabled, "disabled");
  frozen = _fariValidate(_FARI_SCH_3, frozen, "frozen");
  verifier_res = _fariValidate(_FARI_SCH_3, verifier_res, "verifier_res");
  cong_lower = _fariValidate(_FARI_SCH_4, cong_lower, "cong_lower");
  cong_stale = _fariValidate(_FARI_SCH_3, cong_stale, "cong_stale");
  let _fari_if_385;
  if (disabled) {
    _fari_if_385 = "DISABLED";
  } else {
    let _fari_if_386;
    if (frozen) {
      _fari_if_386 = "FROZEN";
    } else {
      let _fari_if_387;
      if (verifier_res) {
        _fari_if_387 = "40% RES";
      } else {
        _fari_if_387 = "";
      }
      _fari_if_386 = _fari_if_387;
    }
    _fari_if_385 = _fari_if_386;
  }
  const st = _fari_if_385;
  let _fari_and_388 = false;
  if ((!(cong_stale))) {
    const _fari_op_389 = cong_lower;
    let _fari_or_390 = true;
    if (!(_fariEqTyped(_FARI_SCH_4, _fari_op_389, "degraded"))) {
      const _fari_op_391 = cong_lower;
      _fari_or_390 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_391, "slow"));
    }
    _fari_and_388 = Boolean(_fari_or_390);
  }
  let _fari_if_392;
  if (_fari_and_388) {
    _fari_if_392 = cong_lower;
  } else {
    _fari_if_392 = "";
  }
  const cg = _fari_if_392;
  const _fari_op_393 = st;
  const _fari_tup_394 = [_fari_op_393, cg];
  return _fari_tup_394;
}

function format_model_unit_label(bucket_label, unit_upper) {
  bucket_label = _fariValidate(_FARI_SCH_9, bucket_label, "bucket_label");
  unit_upper = _fariValidate(_FARI_SCH_4, unit_upper, "unit_upper");
  const _fari_op_395 = bucket_label;
  if (!_fariEqTyped(_FARI_SCH_9, _fari_op_395, "")) {
    const _fari_op_396 = unit_upper;
    if (_fariEqTyped(_FARI_SCH_4, _fari_op_396, "WTU")) {
      const _fari_op_397 = bucket_label;
      return _fariStrConcat(_fari_op_397, " WTU", 0, 256, "plain", null);
    }
    return bucket_label;
  }
  const _fari_op_398 = unit_upper;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_398, "WTU")) {
    return "WTU";
  }
  return "";
}

function is_default_model_text(lower) {
  lower = _fariValidate(_FARI_SCH_9, lower, "lower");
  return _fariRegexMatch("^(?:(?:)|default(?: model)?|agent default|unknown)$", lower, 128, 256);
}

function is_tier_token(lower) {
  lower = _fariValidate(_FARI_SCH_4, lower, "lower");
  const _fari_op_399 = lower;
  let _fari_or_400 = true;
  if (!(_fariEqTyped(_FARI_SCH_4, _fari_op_399, "low"))) {
    const _fari_op_401 = lower;
    _fari_or_400 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_401, "medium"));
  }
  let _fari_or_402 = true;
  if (!(_fari_or_400)) {
    const _fari_op_403 = lower;
    _fari_or_402 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_403, "med"));
  }
  let _fari_or_404 = true;
  if (!(_fari_or_402)) {
    const _fari_op_405 = lower;
    _fari_or_404 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_405, "high"));
  }
  let _fari_or_406 = true;
  if (!(_fari_or_404)) {
    const _fari_op_407 = lower;
    _fari_or_406 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_407, "xhigh"));
  }
  let _fari_or_408 = true;
  if (!(_fari_or_406)) {
    const _fari_op_409 = lower;
    _fari_or_408 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_409, "max"));
  }
  let _fari_or_410 = true;
  if (!(_fari_or_408)) {
    const _fari_op_411 = lower;
    _fari_or_410 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_411, "highest"));
  }
  return _fari_or_410;
}

function format_tier_label(lower) {
  lower = _fariValidate(_FARI_SCH_4, lower, "lower");
  const _fari_ms_412 = lower;
  let _fari_mr_413 = undefined;
  let _fari_mmatched_414 = false;
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "xhigh")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "XHigh";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "med")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "Medium";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "low")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "Low";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "medium")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "Medium";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "high")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "High";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "max")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "Max";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_412, "highest")) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = "Highest";
      }
    }
  }
  if (!_fari_mmatched_414) {
    if (true) {
      if (true) {
        _fari_mmatched_414 = true;
        _fari_mr_413 = lower;
      }
    }
  }
  if (!_fari_mmatched_414) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_413;
}

function is_acronym_token(lower) {
  lower = _fariValidate(_FARI_SCH_4, lower, "lower");
  const _fari_op_415 = lower;
  let _fari_or_416 = true;
  if (!(_fariEqTyped(_FARI_SCH_4, _fari_op_415, "gpt"))) {
    const _fari_op_417 = lower;
    _fari_or_416 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_417, "ai"));
  }
  let _fari_or_418 = true;
  if (!(_fari_or_416)) {
    const _fari_op_419 = lower;
    _fari_or_418 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_419, "v2"));
  }
  let _fari_or_420 = true;
  if (!(_fari_or_418)) {
    const _fari_op_421 = lower;
    _fari_or_420 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_421, "v3"));
  }
  return _fari_or_420;
}

function redact_workspace_uris(raw) {
  raw = _fariValidate(_FARI_SCH_10, raw, "raw");
  const _fari_op_422 = raw;
  return _fariRegexReplace("\\/[\\--.0-9A-Z_a-z]+\\/src\\/cloud\\/[\\u{0}-\\u{8}\\u{b}\\u{e}-\\u{1f}!#-&(*-+\\--9;-\\u{d7ff}\\u{e000}-\\u{10ffff}]+", _fari_op_422, "…", 4096, 8192, 16387, "plain", null);
}

function normalize_model_icon_pack(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_423 = clean;
  let _fari_mr_424 = undefined;
  let _fari_mmatched_425 = false;
  if (!_fari_mmatched_425) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_423, "elements")) {
      if (true) {
        _fari_mmatched_425 = true;
        _fari_mr_424 = "elements";
      }
    }
  }
  if (!_fari_mmatched_425) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_423, "physics")) {
      if (true) {
        _fari_mmatched_425 = true;
        _fari_mr_424 = "physics";
      }
    }
  }
  if (!_fari_mmatched_425) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_423, "text")) {
      if (true) {
        _fari_mmatched_425 = true;
        _fari_mr_424 = "text";
      }
    }
  }
  if (!_fari_mmatched_425) {
    if (true) {
      if (true) {
        _fari_mmatched_425 = true;
        _fari_mr_424 = "physics";
      }
    }
  }
  if (!_fari_mmatched_425) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_424;
}

function normalize_mesh_placement_policy(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_426 = clean;
  let _fari_mr_427 = undefined;
  let _fari_mmatched_428 = false;
  if (!_fari_mmatched_428) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_426, "auto_resource")) {
      if (true) {
        _fari_mmatched_428 = true;
        _fari_mr_427 = "auto_resource";
      }
    }
  }
  if (!_fari_mmatched_428) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_426, "prefer_mesh")) {
      if (true) {
        _fari_mmatched_428 = true;
        _fari_mr_427 = "prefer_mesh";
      }
    }
  }
  if (!_fari_mmatched_428) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_426, "local_only")) {
      if (true) {
        _fari_mmatched_428 = true;
        _fari_mr_427 = "local_only";
      }
    }
  }
  if (!_fari_mmatched_428) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_426, "mesh_only")) {
      if (true) {
        _fari_mmatched_428 = true;
        _fari_mr_427 = "mesh_only";
      }
    }
  }
  if (!_fari_mmatched_428) {
    if (true) {
      if (true) {
        _fari_mmatched_428 = true;
        _fari_mr_427 = "";
      }
    }
  }
  if (!_fari_mmatched_428) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_427;
}

function effective_mesh_placement_policy(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_call_429 = normalize_mesh_placement_policy(clean);
  const norm = _fari_call_429;
  const _fari_op_430 = norm;
  let _fari_if_431;
  if (_fariEqTyped(_FARI_SCH_11, _fari_op_430, "")) {
    _fari_if_431 = "auto_resource";
  } else {
    _fari_if_431 = norm;
  }
  return _fari_if_431;
}

function normalize_graph_orientation(upper) {
  upper = _fariValidate(_FARI_SCH_11, upper, "upper");
  const _fari_op_432 = upper;
  let _fari_if_433;
  if (_fariEqTyped(_FARI_SCH_11, _fari_op_432, "LR")) {
    _fari_if_433 = "LR";
  } else {
    _fari_if_433 = "TD";
  }
  return _fari_if_433;
}

function normalize_progress_style(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_434 = clean;
  let _fari_mr_435 = undefined;
  let _fari_mmatched_436 = false;
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "studio")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "studio";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "breakout")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "pulse")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "pulse";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "equalizer")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "equalizer";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "hatch")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "hatch";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_434, "charge")) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "charge";
      }
    }
  }
  if (!_fari_mmatched_436) {
    if (true) {
      if (true) {
        _fari_mmatched_436 = true;
        _fari_mr_435 = "breakout";
      }
    }
  }
  if (!_fari_mmatched_436) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_435;
}

function normalize_graph_bg_theme(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_437 = clean;
  let _fari_mr_438 = undefined;
  let _fari_mmatched_439 = false;
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "kr")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "krypton";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "krypton")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "krypton";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "h")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "hydrogen";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "hydrogen")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "hydrogen";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "he")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "helium";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "helium")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "helium";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "ne")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "neon";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "neon")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "neon";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "ti")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "titanium")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "ar")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "argon";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "argon")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "argon";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "off")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "off";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "static")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "off";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_437, "none")) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "off";
      }
    }
  }
  if (!_fari_mmatched_439) {
    if (true) {
      if (true) {
        _fari_mmatched_439 = true;
        _fari_mr_438 = "titanium";
      }
    }
  }
  if (!_fari_mmatched_439) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_438;
}

function normalize_graph_bg_texture(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_440 = clean;
  let _fari_mr_441 = undefined;
  let _fari_mmatched_442 = false;
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "strokes")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "default")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "flow")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "strokes";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "ascii")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "ascii";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "braille")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "braille";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "hex")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "hex";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "binary")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "hex";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "katakana")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "katakana";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "matrix")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "katakana";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "circuit")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "circuit";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "halftone")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "halftone";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "dots")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "halftone";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "blocks")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "blocks";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "runes")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "runes";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "topo")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "topo";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "contour")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "topo";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_440, "contours")) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "topo";
      }
    }
  }
  if (!_fari_mmatched_442) {
    if (true) {
      if (true) {
        _fari_mmatched_442 = true;
        _fari_mr_441 = "ascii";
      }
    }
  }
  if (!_fari_mmatched_442) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_441;
}

function normalize_graph_state_pools(clean) {
  clean = _fariValidate(_FARI_SCH_11, clean, "clean");
  const _fari_ms_443 = clean;
  let _fari_mr_444 = undefined;
  let _fari_mmatched_445 = false;
  if (!_fari_mmatched_445) {
    if (_fariEqTyped(_FARI_SCH_11, _fari_ms_443, "false")) {
      if (true) {
        _fari_mmatched_445 = true;
        _fari_mr_444 = false;
      }
    }
  }
  if (!_fari_mmatched_445) {
    if (_fariEqTyped(_FARI_SCH_11, _fari_ms_443, "0")) {
      if (true) {
        _fari_mmatched_445 = true;
        _fari_mr_444 = false;
      }
    }
  }
  if (!_fari_mmatched_445) {
    if (_fariEqTyped(_FARI_SCH_11, _fari_ms_443, "off")) {
      if (true) {
        _fari_mmatched_445 = true;
        _fari_mr_444 = false;
      }
    }
  }
  if (!_fari_mmatched_445) {
    if (_fariEqTyped(_FARI_SCH_11, _fari_ms_443, "no")) {
      if (true) {
        _fari_mmatched_445 = true;
        _fari_mr_444 = false;
      }
    }
  }
  if (!_fari_mmatched_445) {
    if (true) {
      if (true) {
        _fari_mmatched_445 = true;
        _fari_mr_444 = true;
      }
    }
  }
  if (!_fari_mmatched_445) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_444;
}

function normalize_plasma_brightness(has_val, n, finite) {
  has_val = _fariValidate(_FARI_SCH_3, has_val, "has_val");
  n = _fariValidate(_FARI_SCH_0, n, "n");
  finite = _fariValidate(_FARI_SCH_3, finite, "finite");
  let _fari_or_446 = true;
  if (!((!(has_val)))) {
    _fari_or_446 = Boolean((!(finite)));
  }
  let _fari_or_447 = true;
  if (!(_fari_or_446)) {
    const _fari_op_448 = n;
    _fari_or_447 = Boolean(_fariFloatRel("<=", _fari_op_448, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  if (_fari_or_447) {
    return 100;
  }
  const _fari_call_449 = round_pos_i32(n);
  const r = _fari_call_449;
  const _fari_op_450 = r;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_450, 20) < 0)) {
    return 20;
  }
  const _fari_op_451 = r;
  if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_451, 200) > 0)) {
    return 200;
  }
  return r;
}

function normalize_ui_scale(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_op_452 = clean;
  let _fari_or_453 = true;
  if (!(_fariEqTyped(_FARI_SCH_4, _fari_op_452, "100"))) {
    const _fari_op_454 = clean;
    _fari_or_453 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_454, "125"));
  }
  let _fari_or_455 = true;
  if (!(_fari_or_453)) {
    const _fari_op_456 = clean;
    _fari_or_455 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_456, "150"));
  }
  if (_fari_or_455) {
    const _fari_op_457 = clean;
    return _fariStrByteSlice(_fari_op_457, 0n, 16n, 0, 16, "plain", null);
  }
  return "auto";
}

function graph_bg_slider_hue(clean) {
  clean = _fariValidate(_FARI_SCH_4, clean, "clean");
  const _fari_ms_458 = clean;
  let _fari_mr_459 = undefined;
  let _fari_mmatched_460 = false;
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "krypton")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#34d399";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "hydrogen")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#f43f5e";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "helium")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#fbbf24";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "neon")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#ff5722";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "titanium")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#60a5fa";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (_fariEqTyped(_FARI_SCH_4, _fari_ms_458, "argon")) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "#a855f7";
      }
    }
  }
  if (!_fari_mmatched_460) {
    if (true) {
      if (true) {
        _fari_mmatched_460 = true;
        _fari_mr_459 = "";
      }
    }
  }
  if (!_fari_mmatched_460) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_459;
}

function compute_plasma_dom_vars(pct) {
  pct = _fariValidate(_FARI_SCH_1, pct, "pct");
  const _fari_op_461 = _fariCastNumeric(pct, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const b = _fariFloatDiv(_fari_op_461, _fariFloatGuard(100, "canonical", "reject"), "canonical", "reject");
  const _fari_op_462 = b;
  let _fari_if_463;
  if (_fariFloatRel("<=", _fari_op_462, _fariFloatGuard(1, "canonical", "reject"), "canonical")) {
    const _fari_op_464 = _fariFloatGuard(0.45, "canonical", "reject");
    const _fari_op_465 = _fariFloatGuard(0.55, "canonical", "reject");
    _fari_if_463 = _fariFloatGuard((_fari_op_464) + (_fariFloatGuard((_fari_op_465) * (b), "canonical", "reject")), "canonical", "reject");
  } else {
    const _fari_op_466 = _fariFloatGuard(1, "canonical", "reject");
    const _fari_op_467 = b;
    const _fari_op_468 = _fariFloatGuard((_fari_op_467) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
    _fari_if_463 = _fariFloatGuard((_fari_op_466) + (_fariFloatGuard((_fari_op_468) * (_fariFloatGuard(0.48, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  }
  const badge_bright = _fari_if_463;
  const _fari_op_469 = b;
  let _fari_if_470;
  if (_fariFloatRel("<=", _fari_op_469, _fariFloatGuard(1, "canonical", "reject"), "canonical")) {
    const _fari_op_471 = _fariFloatGuard(0.25, "canonical", "reject");
    const _fari_op_472 = _fariFloatGuard(0.75, "canonical", "reject");
    _fari_if_470 = _fariFloatGuard((_fari_op_471) + (_fariFloatGuard((_fari_op_472) * (b), "canonical", "reject")), "canonical", "reject");
  } else {
    const _fari_op_473 = _fariFloatGuard(1, "canonical", "reject");
    const _fari_op_474 = b;
    const _fari_op_475 = _fariFloatGuard((_fari_op_474) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
    _fari_if_470 = _fariFloatGuard((_fari_op_473) + (_fariFloatGuard((_fari_op_475) * (_fariFloatGuard(0.65, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  }
  const badge_sat = _fari_if_470;
  const _fari_op_476 = b;
  const hi_raw = _fariFloatGuard((_fari_op_476) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
  const _fari_op_477 = hi_raw;
  let _fari_if_478;
  if (_fariFloatRel(">", _fari_op_477, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_478 = hi_raw;
  } else {
    _fari_if_478 = _fariFloatGuard(0, "canonical", "reject");
  }
  const hi = _fari_if_478;
  const _fari_op_479 = hi;
  const glow_active = _fariFloatRel(">", _fari_op_479, _fariFloatGuard(0.01, "canonical", "reject"), "canonical");
  const _fari_op_480 = b;
  let _fari_if_481;
  if (_fariFloatRel("<=", _fari_op_480, _fariFloatGuard(1, "canonical", "reject"), "canonical")) {
    const _fari_op_482 = _fariFloatGuard(0.25, "canonical", "reject");
    const _fari_op_483 = _fariFloatGuard(0.75, "canonical", "reject");
    _fari_if_481 = _fariFloatGuard((_fari_op_482) + (_fariFloatGuard((_fari_op_483) * (b), "canonical", "reject")), "canonical", "reject");
  } else {
    const _fari_op_484 = _fariFloatGuard(1, "canonical", "reject");
    const _fari_op_485 = hi;
    _fari_if_481 = _fariFloatGuard((_fari_op_484) + (_fariFloatGuard((_fari_op_485) * (_fariFloatGuard(0.65, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  }
  const mist_raw = _fari_if_481;
  const _fari_op_486 = mist_raw;
  let _fari_if_487;
  if (_fariFloatRel(">", _fari_op_486, _fariFloatGuard(0.25, "canonical", "reject"), "canonical")) {
    _fari_if_487 = mist_raw;
  } else {
    _fari_if_487 = _fariFloatGuard(0.25, "canonical", "reject");
  }
  const mist_c0 = _fari_if_487;
  const _fari_op_488 = mist_c0;
  let _fari_if_489;
  if (_fariFloatRel("<", _fari_op_488, _fariFloatGuard(1.65, "canonical", "reject"), "canonical")) {
    _fari_if_489 = mist_c0;
  } else {
    _fari_if_489 = _fariFloatGuard(1.65, "canonical", "reject");
  }
  const mist_op = _fari_if_489;
  const _fari_op_490 = b;
  const _fari_op_491 = badge_bright;
  const _fari_op_492 = badge_sat;
  const _fari_op_493 = glow_active;
  let _fari_if_494;
  if (glow_active) {
    const _fari_op_495 = hi;
    const _fari_op_496 = _fariFloatGuard((_fari_op_495) * (_fariFloatGuard(7.5, "canonical", "reject")), "canonical", "reject");
    const _fari_call_497 = round_pos_i32(_fariFloatGuard((_fari_op_496) * (_fariFloatGuard(100, "canonical", "reject")), "canonical", "reject"));
    _fari_if_494 = _fari_call_497;
  } else {
    _fari_if_494 = 0;
  }
  const _fari_op_498 = _fari_if_494;
  let _fari_if_499;
  if (glow_active) {
    const _fari_op_500 = hi;
    const _fari_call_501 = round_pos_i32(_fariFloatGuard((_fari_op_500) * (_fariFloatGuard(58, "canonical", "reject")), "canonical", "reject"));
    _fari_if_499 = _fari_call_501;
  } else {
    _fari_if_499 = 0;
  }
  const _fari_op_502 = _fari_if_499;
  const _fari_op_503 = mist_op;
  const _fari_op_504 = pct;
  const _fari_rec_505 = _fariBrand("record", { brightness: _fari_op_490, badge_bright: _fari_op_491, badge_sat: _fari_op_492, glow_active: _fari_op_493, glow_blur_x100: _fari_op_498, glow_mix_pct: _fari_op_502, mist_op: _fari_op_503, boost: !_fariEqTyped(_FARI_SCH_1, _fari_op_504, 100) });
  return _fari_rec_505;
}

function is_credential_error_text(text) {
  text = _fariValidate(_FARI_SCH_5, text, "text");
  const _fari_op_506 = text;
  if (_fariEqTyped(_FARI_SCH_5, _fari_op_506, "")) {
    return false;
  }
  return _fariRegexMatch("[Aa][Uu][Tt][Hh][\\-_]?[Ee][Rr][Rr]|[Uu][Nn][Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz]|[Cc][Rr][Ee][Dd]|[Tt][Oo][Kk\\u{212a}][Ee][Nn]|[Cc][Ee][Rr][Tt]|[Ee][Xx][Pp][Ii][Rr][Ee][Dd]|[Hh][Ee][Ll][Ll][Oo]_[Uu][Nn][Vv][Ee][Rr][Ii][Ff][Ii][Ee][Dd]|[Pp][Ee][Rr][Mm][Ii][Ss\\u{17f}][Ss\\u{17f}][Ii][Oo][Nn][\\u{9}-\\u{a}\\u{c}-\\u{d} ]*[Dd][Ee][Nn][Ii][Ee][Dd]|\\b401\\b|\\b403\\b", text, 512, 1024);
}

function is_peer_online(online, state_lower) {
  online = _fariValidate(_FARI_SCH_3, online, "online");
  state_lower = _fariValidate(_FARI_SCH_2, state_lower, "state_lower");
  let _fari_or_507 = true;
  if (!(online)) {
    const _fari_op_508 = state_lower;
    _fari_or_507 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_508, "online"));
  }
  return _fari_or_507;
}

function is_peer_auth_error(online, hello_verified, state, reason, err) {
  online = _fariValidate(_FARI_SCH_3, online, "online");
  hello_verified = _fariValidate(_FARI_SCH_3, hello_verified, "hello_verified");
  state = _fariValidate(_FARI_SCH_6, state, "state");
  reason = _fariValidate(_FARI_SCH_6, reason, "reason");
  err = _fariValidate(_FARI_SCH_6, err, "err");
  const _fari_call_509 = is_credential_error_text(state);
  let _fari_or_510 = true;
  if (!(_fari_call_509)) {
    const _fari_call_511 = is_credential_error_text(reason);
    _fari_or_510 = Boolean(_fari_call_511);
  }
  let _fari_or_512 = true;
  if (!(_fari_or_510)) {
    const _fari_call_513 = is_credential_error_text(err);
    _fari_or_512 = Boolean(_fari_call_513);
  }
  if (_fari_or_512) {
    return true;
  }
  let _fari_and_514 = false;
  if (online) {
    _fari_and_514 = Boolean((!(hello_verified)));
  }
  return _fari_and_514;
}

function is_peer_degraded(online, has_auth_err, state_lower, reason_lower) {
  online = _fariValidate(_FARI_SCH_3, online, "online");
  has_auth_err = _fariValidate(_FARI_SCH_3, has_auth_err, "has_auth_err");
  state_lower = _fariValidate(_FARI_SCH_2, state_lower, "state_lower");
  reason_lower = _fariValidate(_FARI_SCH_2, reason_lower, "reason_lower");
  let _fari_or_515 = true;
  if (!((!(online)))) {
    _fari_or_515 = Boolean(has_auth_err);
  }
  if (_fari_or_515) {
    return true;
  }
  const _fari_op_516 = state_lower;
  let _fari_and_517 = false;
  if (!_fariEqTyped(_FARI_SCH_2, _fari_op_516, "")) {
    const _fari_op_518 = state_lower;
    _fari_and_517 = Boolean(!_fariEqTyped(_FARI_SCH_2, _fari_op_518, "online"));
  }
  if (_fari_and_517) {
    return true;
  }
  const _fari_op_519 = reason_lower;
  let _fari_or_520 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_519, "stale_capacity"))) {
    const _fari_op_521 = reason_lower;
    _fari_or_520 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_521, "hello_unverified"));
  }
  let _fari_or_522 = true;
  if (!(_fari_or_520)) {
    const _fari_op_523 = reason_lower;
    _fari_or_522 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_523, "no_circuit"));
  }
  let _fari_or_524 = true;
  if (!(_fari_or_522)) {
    const _fari_op_525 = reason_lower;
    _fari_or_524 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_525, "inbound_unallowlisted"));
  }
  let _fari_or_526 = true;
  if (!(_fari_or_524)) {
    const _fari_op_527 = reason_lower;
    _fari_or_526 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_527, "workspace_only_peer"));
  }
  let _fari_or_528 = true;
  if (!(_fari_or_526)) {
    const _fari_op_529 = reason_lower;
    _fari_or_528 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_529, "peer_rejects_self"));
  }
  if (_fari_or_528) {
    return true;
  }
  const _fari_op_530 = reason_lower;
  let _fari_or_531 = true;
  if (!(_fari_op_530.startsWith("circuit_"))) {
    const _fari_op_532 = reason_lower;
    _fari_or_531 = Boolean(_fari_op_532.startsWith("proto_"));
  }
  return _fari_or_531;
}

function format_bytes_compact_parts(raw) {
  raw = _fariValidate(_FARI_SCH_0, raw, "raw");
  const _fari_op_533 = raw;
  if (_fariFloatRel("<=", _fari_op_533, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    const _fari_rec_534 = _fariBrand("record", { unit: "B", val_tenths: 0, use_tenths: false });
    return _fari_rec_534;
  }
  const gib = _fariFloatGuard(1.073741824e+09, "canonical", "reject");
  const mib = _fariFloatGuard(1.048576e+06, "canonical", "reject");
  const _fari_op_535 = raw;
  const _fari_op_536 = _fariFloatGuard(10, "canonical", "reject");
  if (_fariFloatRel(">=", _fari_op_535, _fariFloatGuard((_fari_op_536) * (gib), "canonical", "reject"), "canonical")) {
    const _fari_op_537 = raw;
    const _fari_call_538 = round_pos_i32(_fariFloatDiv(_fari_op_537, gib, "canonical", "reject"));
    const _fari_op_539 = _fari_call_538;
    const _fari_rec_540 = _fariBrand("record", { unit: "G", val_tenths: _fari_op_539, use_tenths: false });
    return _fari_rec_540;
  }
  const _fari_op_541 = raw;
  if (_fariFloatRel(">=", _fari_op_541, gib, "canonical")) {
    const _fari_op_542 = raw;
    const _fari_op_543 = _fariFloatGuard((_fari_op_542) * (_fariFloatGuard(10, "canonical", "reject")), "canonical", "reject");
    const _fari_call_544 = round_pos_i32(_fariFloatDiv(_fari_op_543, gib, "canonical", "reject"));
    const _fari_op_545 = _fari_call_544;
    const _fari_rec_546 = _fariBrand("record", { unit: "G", val_tenths: _fari_op_545, use_tenths: true });
    return _fari_rec_546;
  }
  const _fari_op_547 = raw;
  if (_fariFloatRel(">=", _fari_op_547, mib, "canonical")) {
    const _fari_op_548 = raw;
    const _fari_call_549 = round_pos_i32(_fariFloatDiv(_fari_op_548, mib, "canonical", "reject"));
    const _fari_op_550 = _fari_call_549;
    const _fari_rec_551 = _fariBrand("record", { unit: "M", val_tenths: _fari_op_550, use_tenths: false });
    return _fari_rec_551;
  }
  const _fari_op_552 = raw;
  const _fari_call_553 = round_pos_i32(_fariFloatDiv(_fari_op_552, _fariFloatGuard(1024, "canonical", "reject"), "canonical", "reject"));
  const _fari_op_554 = _fari_call_553;
  const _fari_rec_555 = _fariBrand("record", { unit: "K", val_tenths: _fari_op_554, use_tenths: false });
  return _fari_rec_555;
}

function is_bridge_lifecycle_state(st) {
  st = _fariValidate(_FARI_SCH_4, st, "st");
  const _fari_op_556 = st;
  let _fari_or_557 = true;
  if (!(_fariEqTyped(_FARI_SCH_4, _fari_op_556, "connecting"))) {
    const _fari_op_558 = st;
    _fari_or_557 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_558, "reconnecting"));
  }
  let _fari_or_559 = true;
  if (!(_fari_or_557)) {
    const _fari_op_560 = st;
    _fari_or_559 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_560, "unavailable"));
  }
  return _fari_or_559;
}

function classify_federation_flags(configured, auth_expired, bridge_state, total_count, online_count, eligible_count, degraded_len, has_peer_auth_err, err_text, last_err) {
  configured = _fariValidate(_FARI_SCH_3, configured, "configured");
  auth_expired = _fariValidate(_FARI_SCH_3, auth_expired, "auth_expired");
  bridge_state = _fariValidate(_FARI_SCH_4, bridge_state, "bridge_state");
  total_count = _fariValidate(_FARI_SCH_1, total_count, "total_count");
  online_count = _fariValidate(_FARI_SCH_1, online_count, "online_count");
  eligible_count = _fariValidate(_FARI_SCH_1, eligible_count, "eligible_count");
  degraded_len = _fariValidate(_FARI_SCH_1, degraded_len, "degraded_len");
  has_peer_auth_err = _fariValidate(_FARI_SCH_3, has_peer_auth_err, "has_peer_auth_err");
  err_text = _fariValidate(_FARI_SCH_6, err_text, "err_text");
  last_err = _fariValidate(_FARI_SCH_6, last_err, "last_err");
  const _fari_op_561 = bridge_state;
  const is_conn = _fariEqTyped(_FARI_SCH_4, _fari_op_561, "connecting");
  const _fari_op_562 = bridge_state;
  const is_reconn = _fariEqTyped(_FARI_SCH_4, _fari_op_562, "reconnecting");
  const _fari_op_563 = bridge_state;
  const is_unavail = _fariEqTyped(_FARI_SCH_4, _fari_op_563, "unavailable");
  const _fari_call_564 = is_credential_error_text(err_text);
  let _fari_or_565 = true;
  if (!(_fari_call_564)) {
    const _fari_call_566 = is_credential_error_text(last_err);
    _fari_or_565 = Boolean(_fari_call_566);
  }
  let _fari_or_567 = true;
  if (!(_fari_or_565)) {
    _fari_or_567 = Boolean(has_peer_auth_err);
  }
  const has_auth = _fari_or_567;
  let _fari_and_568 = false;
  if (configured) {
    const _fari_op_569 = online_count;
    _fari_and_568 = Boolean((_fariCmpTyped(_FARI_SCH_1, _fari_op_569, 0) > 0));
  }
  let _fari_and_570 = false;
  if (_fari_and_568) {
    const _fari_op_571 = eligible_count;
    _fari_and_570 = Boolean((_fariCmpTyped(_FARI_SCH_1, _fari_op_571, online_count) < 0));
  }
  const has_in = _fari_and_570;
  let _fari_and_572 = false;
  if (configured) {
    const _fari_op_573 = total_count;
    let _fari_and_574 = false;
    if ((_fariCmpTyped(_FARI_SCH_1, _fari_op_573, 0) > 0)) {
      const _fari_op_575 = online_count;
      _fari_and_574 = Boolean((_fariCmpTyped(_FARI_SCH_1, _fari_op_575, total_count) < 0));
    }
    let _fari_or_576 = true;
    if (!(_fari_and_574)) {
      const _fari_op_577 = degraded_len;
      _fari_or_576 = Boolean((_fariCmpTyped(_FARI_SCH_1, _fari_op_577, 0) > 0));
    }
    let _fari_or_578 = true;
    if (!(_fari_or_576)) {
      _fari_or_578 = Boolean(has_in);
    }
    _fari_and_572 = Boolean(_fari_or_578);
  }
  const has_off = _fari_and_572;
  let _fari_and_579 = false;
  if (configured) {
    let _fari_or_580 = true;
    if (!(has_auth)) {
      _fari_or_580 = Boolean(has_off);
    }
    let _fari_or_581 = true;
    if (!(_fari_or_580)) {
      const _fari_op_582 = err_text;
      _fari_or_581 = Boolean(!_fariEqTyped(_FARI_SCH_6, _fari_op_582, ""));
    }
    let _fari_or_583 = true;
    if (!(_fari_or_581)) {
      _fari_or_583 = Boolean(is_reconn);
    }
    let _fari_or_584 = true;
    if (!(_fari_or_583)) {
      _fari_or_584 = Boolean(is_unavail);
    }
    _fari_and_579 = Boolean(_fari_or_584);
  }
  const deg = _fari_and_579;
  let _fari_or_585 = true;
  if (!(auth_expired)) {
    let _fari_and_586 = false;
    if (configured) {
      _fari_and_586 = Boolean(has_auth);
    }
    _fari_or_585 = Boolean(_fari_and_586);
  }
  let _fari_or_587 = true;
  if (!(_fari_or_585)) {
    let _fari_and_588 = false;
    if ((!(configured))) {
      const _fari_call_589 = is_credential_error_text(err_text);
      _fari_and_588 = Boolean(_fari_call_589);
    }
    _fari_or_587 = Boolean(_fari_and_588);
  }
  const need_cred = _fari_or_587;
  const _fari_op_590 = is_conn;
  const _fari_op_591 = is_reconn;
  const _fari_op_592 = is_unavail;
  const _fari_op_593 = has_auth;
  const _fari_op_594 = has_in;
  const _fari_op_595 = has_off;
  const _fari_op_596 = deg;
  const _fari_rec_597 = _fariBrand("record", { is_connecting: _fari_op_590, is_reconnecting: _fari_op_591, is_unavailable: _fari_op_592, has_auth_error: _fari_op_593, has_ineligible_online: _fari_op_594, has_offline_or_degraded: _fari_op_595, degraded: _fari_op_596, needs_cred_refresh: need_cred });
  return _fari_rec_597;
}

globalScope["__nectereFormatPolicy"] = Object.freeze({
  FariRuntimeError,
  format_duration_parts,
  format_relative_age_bucket,
  is_ghost_task_status,
  status_override,
  action_override,
  is_actionable_attention_kind,
  classify_task_bucket,
  classify_accord_bucket,
  bucket_style,
  canonical_icon_key,
  lookup_element_plasma,
  lookup_element_model_entry,
  third_party_symbol,
  match_known_model_entry,
  compact_model_tag_rule,
  hash_palette_key,
  resolve_gyro_key,
  short_bucket_label,
  format_tokens_parts,
  glyph_inner_svg,
  classify_model_status_tag,
  format_model_unit_label,
  is_default_model_text,
  is_tier_token,
  format_tier_label,
  is_acronym_token,
  redact_workspace_uris,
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
  graph_bg_slider_hue,
  compute_plasma_dom_vars,
  is_credential_error_text,
  is_peer_online,
  is_peer_auth_error,
  is_peer_degraded,
  format_bytes_compact_parts,
  is_bridge_lifecycle_state,
  classify_federation_flags,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const P = (typeof globalThis !== 'undefined' ? globalThis : root).__nectereFormatPolicy;
  const clampUtf8 = (v, max = 512) => {
    const raw = String(v ?? ''), s = /[\uD800-\uDFFF]/.test(raw) ? raw.replace(/[\uD800-\uDBFF][\uDC00-\uDFFF]|[\uD800-\uDFFF]/g, (m) => (m.length === 2 ? m : '\uFFFD')) : raw;
    if (s.length * 3 <= max) return s;
    let b = 0, i = 0; for (; i < s.length; i++) { const c = s.charCodeAt(i), k = c < 0x80 ? 1 : c < 0x800 ? 2 : (c >= 0xd800 && c <= 0xdbff) ? 4 : 3; if (b + k > max) break; b += k; if (k === 4) i++; } return s.slice(0, i);
  };

  const qs = (id) => document.getElementById(id);
  const pad2 = (n) => String(n).padStart(2, '0');
  const ESC_HTML = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ESC_HTML[c]);
  const trim = (s, max) => {
    const str = String(s || '');
    return str.length > max ? str.slice(0, Math.max(1, max - 1)) + '…' : str;
  };
  const sentenceCase = (s) => {
    const raw = String(s || '').replace(/[_-]+/g, ' ').trim().toLowerCase();
    return raw ? raw.charAt(0).toUpperCase() + raw.slice(1) : '';
  };

  const isGhostTaskStatus = (status) => {
    const raw = (status && typeof status === 'object') ? status.status : status;
    return P.is_ghost_task_status(clampUtf8(String(raw ?? '').trim().toLowerCase(), 64));
  };
  const formatStatusLabel = (s) => P.status_override(clampUtf8(String(s ?? '').toLowerCase(), 64)) || sentenceCase(s);
  const formatActionLabel = (a) => !a ? 'Commitment' : (P.action_override(clampUtf8(String(a ?? '').toLowerCase(), 64)) || sentenceCase(a));

  function formatShortTime(ts) {
    if (!ts) return '';
    const d = new Date(ts);
    if (!Number.isNaN(d.getTime())) return [d.getHours(), d.getMinutes(), d.getSeconds()].map(pad2).join(':');
    const s = String(ts);
    return s.length >= 19 ? s.slice(11, 19) : s;
  }
  function formatDateTime(ts) {
    if (!ts) return '—';
    const d = new Date(ts);
    const iso = !Number.isNaN(d.getTime()) ? d.toISOString() : String(ts);
    return iso.length >= 19 ? `${iso.slice(0, 19).replace('T', ' ')} UTC` : iso;
  }
  function formatDurationMs(ms) {
    const n = Number(ms || 0);
    const p = P.format_duration_parts(Number.isFinite(n) ? n : 0);
    if (p.kind === 's') return `${p.major}s`;
    if (p.kind === 'm') return `${p.major}m ${pad2(p.minor)}s`;
    return `${p.major}h ${pad2(p.minor)}m`;
  }
  function elapsedBetween(startTs, endTs) {
    if (!startTs) return '';
    const s = Date.parse(startTs);
    const e = endTs ? Date.parse(endTs) : Date.now();
    return Number.isNaN(s) || Number.isNaN(e) ? '' : formatDurationMs(e - s);
  }
  function formatRelativeAge(epochMs) {
    if (!epochMs) return 'Connecting…';
    const sec = Math.max(0, Math.floor((Date.now() - epochMs) / 1000));
    const b = P.format_relative_age_bucket(Math.min(sec, 2147483647));
    if (b.kind === 'live') return 'Live';
    return b.kind === 's' ? `${b.major}s ago` : `${b.major}m ago`;
  }
  function formatTokens(n) {
    const num = Number(n || 0);
    if (!Number.isFinite(num)) return String(num);
    const p = P.format_tokens_parts(num);
    if (!p.formatted) return String(num);
    if (p.minor_digits === 0) return `${p.major}${p.suffix}`;
    const minStr = p.minor_digits === 2 ? pad2(p.minor) : String(p.minor);
    return `${p.major}.${minStr}${p.suffix}`;
  }
  const shortModelLabel = (label) => String(label || 'Default')
    .replace(/^(?:Gemini|Claude|Anthropic|OpenAI|xAI|Meta|Alibaba|Moonshot|Zhipu|NVIDIA)\s+(?:\d+(?:\.\d+)?\s+)?/i, '').trim();

  const PLASMA_KEYS = [
    'h', 'he', 'li', 'b', 'c', 'ne', 'si', 'ar', 'ti', 'ga', 'kr', 'xe',
    'pro-next', 'flash-next', 'flash-lite', '3p', 'astra', 'sol', 'terra', 'luna',
    'octagram', 'opus', 'lancet', 'sonnet', 'haiku',
    'grok', 'grok-heavy', 'grok-fast', 'composer', 'composer-fast',
    'deepseek', 'deepseek-fast', 'qwen', 'kimi', 'glm', 'minimax',
    'mistral', 'llama', 'gemma', 'gpt-oss', 'nemotron',
  ];
  const MODEL_MAP_KEYS = [
    'h', 'he', 'li', 'b', 'c', 'ne', 'si', 'ar', 'ti', 'ga', 'kr', 'xe',
    'flash-lite', 'flash-next', 'flash', 'pro-next', 'pro-max', 'pro',
    'astra', 'sol', 'terra', 'luna', 'octagram', 'opus', 'lancet', 'sonnet', 'haiku',
    'grok', 'grok-heavy', 'grok-fast', 'composer', 'composer-fast',
    'deepseek', 'deepseek-fast', 'qwen', 'kimi', 'glm', 'minimax',
    'mistral', 'llama', 'gemma', 'gpt-oss', 'nemotron',
  ];
  const ELEMENT_PLASMA = Object.freeze(Object.fromEntries(PLASMA_KEYS.map((k) => {
    const sp = P.lookup_element_plasma(k);
    const rec = { z: sp.z, shells: Object.freeze(sp.shells.slice()), colors: Object.freeze([sp.c0, sp.c1, sp.c2]) };
    if (sp.core) rec.core = sp.core;
    if (sp.celestial) rec.celestial = true;
    if (sp.cathedral) rec.cathedral = true;
    if (sp.emblem) rec.emblem = true;
    return [k, Object.freeze(rec)];
  })));
  const ELEMENT_MODEL_MAP = Object.freeze(Object.fromEntries(MODEL_MAP_KEYS.map((k) => {
    const e = P.lookup_element_model_entry(k);
    return [k, Object.freeze({
      key: e.key, tone: e.tone, symbol: e.symbol,
      atomicNum: e.atomic_num ? Number(e.atomic_num) : '',
    })];
  })));

  const toAdapterEntry = (e) => (e && e.found ? {
    key: e.key, tone: e.tone, symbol: e.symbol,
    atomicNum: e.atomic_num ? Number(e.atomic_num) : '',
  } : null);

  function humanizeModelEnum(raw) {
    const clean = String(raw || '').trim();
    if (!clean) return '';
    const words = clean.replace(/^model_/i, '').replace(/[_-]+/g, ' ').trim().split(/\s+/).filter(Boolean);
    if (!words.length) return '';
    const last = words.length > 1 ? words[words.length - 1].toLowerCase() : '';
    const hasTier = P.is_tier_token(clampUtf8(last, 32));
    const body = (hasTier ? words.slice(0, -1) : words).map((w) => {
      const lo = w.toLowerCase();
      if (P.is_acronym_token(clampUtf8(lo, 32))) return lo.toUpperCase();
      if (/^\d+(?:\.\d+)?$/.test(w)) return w;
      return lo.charAt(0).toUpperCase() + lo.slice(1);
    });
    if (!body.length) return clean;
    if (!hasTier) return body.join(' ');
    return `${body.join(' ')} (${P.format_tier_label(clampUtf8(last, 32))})`;
  }

  const normTokens = (s) => String(s || '').toLowerCase().replace(/[_-]+/g, ' ').trim();
  const canonicalIconKey = (raw) => {
    const k = P.canonical_icon_key(clampUtf8(String(raw ?? '').trim().toLowerCase(), 64));
    return k && ELEMENT_MODEL_MAP[k] ? k : '';
  };
  const isArtworkIconKey = (raw) => {
    const clean = String(raw ?? '').trim().toLowerCase();
    const k = clean ? canonicalIconKey(clean) : '';
    return Boolean(k && !ELEMENT_PLASMA[k]?.emblem);
  };
  let modelIconAliases = Object.create(null);
  function getModelIconAliases() { return Object.assign({}, modelIconAliases); }
  function setModelIconAliases(map) {
    const next = Object.create(null);
    if (map && typeof map === 'object') {
      for (const [k, v] of Object.entries(map)) {
        const alias = normTokens(k).replace(/[^a-z0-9]+/g, '');
        const target = canonicalIconKey(v);
        if (alias && target) next[alias] = target;
      }
    }
    modelIconAliases = next;
    return getModelIconAliases();
  }
  function resolveGyroKey(badge) {
    if (!badge || typeof badge !== 'object') return '';
    return P.resolve_gyro_key(clampUtf8(badge.key, 32).trim(), clampUtf8(badge.tone, 32), Boolean(badge.isNext));
  }
  const isDefaultModelText = (s) => P.is_default_model_text(clampUtf8(String(s ?? '').trim().toLowerCase(), 128));
  const threePill = (hay) => ({
    key: '3p', tone: '3p', symbol: P.third_party_symbol(clampUtf8(String(hay ?? '').toLowerCase(), 512)), atomicNum: '',
  });
  const stemOfLabel = (norm) => norm.replace(/\s*\([^)]*\)\s*/g, ' ')
    .replace(/\b(?:low|medium|med|high|xhigh|max|highest|next|gemini|claude|anthropic|openai|google|model)\b/g, ' ')
    .replace(/\b\d+(?:\.\d+)?\b/g, ' ').replace(/\s+/g, ' ').trim();
  const modelListOf = (models) => (Array.isArray(models) ? models : N.state?.models);

  function resolveModelInput(modelDisplay, models) {
    const modelList = modelListOf(models);
    if (modelDisplay && typeof modelDisplay === 'object') {
      const enumHint = String(modelDisplay.model_enum || '').trim();
      const meta = resolveModelMeta(modelList, enumHint, modelDisplay.model_label || modelDisplay.label, modelDisplay.bucket_id);
      const candidates = [modelDisplay.model_label, modelDisplay.label, meta?.label,
        modelDisplay.model_requested, modelDisplay.model, modelDisplay.resolved_model]
        .map((c) => String(c || '').trim());
      const hit = candidates.find((s) => !isDefaultModelText(s) && !/^model_/i.test(s) && !isArtworkIconKey(s));
      const rawEnum = enumHint || candidates.find((s) => /^model_/i.test(s)) || '';
      const enumLabel = rawEnum ? (humanizeModelEnum(rawEnum) || rawEnum) : '';
      const usableEnumLabel = (enumLabel && !isDefaultModelText(enumLabel) && !isArtworkIconKey(enumLabel)) ? enumLabel : '';
      const artworkKey = candidates.find((s) => isArtworkIconKey(s)) || '';
      const iconHint = String(meta?.icon || modelDisplay.icon || canonicalIconKey(artworkKey) || '').trim();
      const fullLabel = hit || usableEnumLabel || (artworkKey ? 'Model' : '');
      return { fullLabel, enumHint, iconHint, meta };
    }
    const raw = String(modelDisplay || '').trim();
    if (isDefaultModelText(raw)) return { fullLabel: '', enumHint: '', iconHint: '', meta: null };
    const isEnum = /^model_/i.test(raw);
    const meta = resolveModelMeta(modelList, isEnum ? raw : '', isEnum ? '' : raw);
    const enumHint = isEnum ? raw : String(meta?.model_enum || '').trim();
    const fallback = isEnum ? (humanizeModelEnum(raw) || raw) : raw;
    const metaLabel = (meta?.label && !isDefaultModelText(meta.label) && !isArtworkIconKey(meta.label)) ? meta.label : '';
    const artworkKey = isArtworkIconKey(raw) ? raw : (isArtworkIconKey(fallback) ? fallback : '');
    return {
      fullLabel: metaLabel || (artworkKey ? 'Model' : fallback),
      enumHint,
      iconHint: String(meta?.icon || canonicalIconKey(artworkKey) || '').trim(),
      meta,
    };
  }
  function compactModelTag(model, models) {
    const modelList = modelListOf(models);
    const raw = (model && typeof model === 'object') || /^model_/i.test(String(model || '').trim())
      ? resolveModelInput(model, modelList).fullLabel : String(model || '').trim();
    if (isDefaultModelText(raw)) return '';
    const ruleHit = P.compact_model_tag_rule(clampUtf8(normTokens(raw), 512));
    if (ruleHit) return ruleHit;
    const short = shortModelLabel(raw).replace(/\s*\([^)]*\)\s*/g, ' ').replace(/\s+/g, ' ').trim();
    return (!short || short.toLowerCase() === 'default') ? '' : (short.length > 7 ? trim(short, 7) : short);
  }
  function matchElementModelEntry(fullLabel, enumHint, iconHint) {
    const explicit = canonicalIconKey(iconHint);
    if (explicit) return ELEMENT_MODEL_MAP[explicit];
    const norm = normTokens(fullLabel);
    const hay = `${norm} ${normTokens(enumHint)}`.trim();
    if (!hay) return null;
    const words = hay.split(/[^a-z0-9]+/).filter(Boolean);
    for (let i = 0; i < words.length; i += 1) {
      const mapped = modelIconAliases[words[i]];
      if (mapped && ELEMENT_MODEL_MAP[mapped]) return ELEMENT_MODEL_MAP[mapped];
    }
    const known = toAdapterEntry(P.match_known_model_entry(clampUtf8(hay, 512)));
    if (known) return known;
    const stem = stemOfLabel(norm);
    if (stem && ELEMENT_MODEL_MAP[stem]?.atomicNum) return ELEMENT_MODEL_MAP[stem];
    return threePill(hay);
  }
  const EMBLEM_DEFAULT_PROVIDER = Object.freeze({
    grok: 'xai', 'grok-heavy': 'xai', 'grok-fast': 'xai',
    composer: 'xai', 'composer-fast': 'xai',
    deepseek: 'deepseek', 'deepseek-fast': 'deepseek',
    qwen: 'qwen', kimi: 'kimi', glm: 'glm', minimax: 'minimax',
    mistral: 'mistral', llama: 'meta', gemma: 'gemini',
    'gpt-oss': 'openai', nemotron: 'nvidia',
  });
  function matchProviderText(raw) {
    const s = normTokens(raw);
    if (!s) return '';
    if (/\b(?:composer[0-9]*|grok[0-9]*|xai)\b|\bx\.ai\b/.test(s)) return 'xai';
    if (/\bdeepseek[0-9]*\b/.test(s)) return 'deepseek';
    if (/\bqwen[0-9]*\b/.test(s)) return 'qwen';
    if (/\b(?:kimi[0-9]*|moonshot)\b/.test(s)) return 'kimi';
    if (/\b(?:glm[0-9]*|chatglm[0-9]*|zhipu)\b|\bz\.ai\b/.test(s)) return 'glm';
    if (/\bminimax[0-9]*\b/.test(s)) return 'minimax';
    if (/\b(?:mistral|mixtral|codestral|devstral|magistral|ministral)[0-9]*\b/.test(s)) return 'mistral';
    if (/\b(?:code)?llama[0-9]*\b/.test(s)) return 'meta';
    if (/\b(?:code)?gemma[0-9]*\b/.test(s)) return 'gemini';
    if (/\bnemotron[0-9]*\b/.test(s)) return 'nvidia';
    if (/\b(?:claude|anthropic)\b/.test(s)) return 'claude';
    if (/\b(?:openai|gpt\d*|codex|chatgpt|o[134])\b/.test(s)) return 'openai';
    if (/\b(?:gemini|google)\b/.test(s)) return 'gemini';
    if (/\bmeta\b/.test(s)) return 'meta';
    if (/\balibaba\b/.test(s)) return 'qwen';
    if (/\bnvidia\b/.test(s)) return 'nvidia';
    if (/\b(?:ollama|lmstudio|lm\s+studio)\b/.test(s)) return 'local';
    return '';
  }
  function resolveModelProvider(modelDisplay, fullLabel, enumHint, meta, key) {
    const explicit = (modelDisplay && typeof modelDisplay === 'object')
      ? [modelDisplay.provider_family, modelDisplay.model_family, meta?.provider_family, modelDisplay.bucket_id, meta?.bucket_id]
      : [meta?.provider_family, meta?.bucket_id];
    let fallbackLocal = '';
    for (let i = 0; i < explicit.length; i += 1) {
      const hit = matchProviderText(explicit[i]);
      if (hit && hit !== 'local') return hit;
      if (hit === 'local' && !fallbackLocal) fallbackLocal = hit;
    }
    const fromText = matchProviderText(`${fullLabel || ''} ${enumHint || ''}`);
    if (fromText) return fromText;
    const k = String(key || '').trim().toLowerCase();
    if (k) {
      if (ELEMENT_PLASMA[k]?.cathedral) return 'claude';
      if (ELEMENT_PLASMA[k]?.celestial) return 'openai';
      if (ELEMENT_PLASMA[k]?.emblem) {
        const mapped = N._graphProviders?.defaultProviderForKey?.(k) || EMBLEM_DEFAULT_PROVIDER[k];
        if (mapped) return mapped;
      }
      if (k === 'pro-next' || k === 'flash-next') return 'gemini';
    }
    return fallbackLocal;
  }
  function providerLabel(provider) {
    if (provider === 'gemini') return 'Gemini';
    if (provider === 'claude') return 'Claude';
    if (provider === 'openai') return 'OpenAI';
    if (provider === 'xai') return 'xAI';
    if (provider === 'deepseek') return 'DeepSeek';
    if (provider === 'qwen') return 'Qwen';
    if (provider === 'kimi') return 'Kimi';
    if (provider === 'glm') return 'Z.ai';
    if (provider === 'minimax') return 'MiniMax';
    if (provider === 'mistral') return 'Mistral';
    if (provider === 'meta') return 'Meta';
    if (provider === 'nvidia') return 'NVIDIA';
    if (provider === 'local') return 'Local';
    return '';
  }
  function splitModelEffort(fullLabel) {
    const raw = String(fullLabel || '').trim();
    if (!raw) return { baseName: '', effort: '' };
    const m = raw.match(/^(.*?)\s*\((low|medium|med|high|xhigh|max|highest|minimal|fast|thinking)\)\s*$/i);
    if (!m || !m[1].trim()) return { baseName: raw, effort: '' };
    const e = m[2].toLowerCase();
    const effort = e === 'xhigh' ? 'XHigh' : e === 'med' ? 'Medium' : (e.charAt(0).toUpperCase() + e.slice(1));
    return { baseName: m[1].trim(), effort };
  }
  function providerChitSvg(provider, size = 10) {
    const s = Math.max(8, Number(size) || 10);
    if (provider === 'gemini') {
      return `<svg class="provider-chit-mark is-gemini" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M12.25 12.25 L1.6 12 C8.4 11 11 8.4 12 1.6 Z" fill="#EA4335"/>'
        + '<path d="M11.75 12.25 L12 1.6 C13 8.4 15.6 11 22.4 12 Z" fill="#4285F4"/>'
        + '<path d="M11.75 11.75 L22.4 12 C15.6 13 13 15.6 12 22.4 Z" fill="#34A853"/>'
        + '<path d="M12.25 11.75 L12 22.4 C11 15.6 8.4 13 1.6 12 Z" fill="#FBBC05"/>'
        + '</svg>';
    }
    if (provider === 'claude') {
      return `<svg class="provider-chit-mark is-claude" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<g stroke="#e07a5f" stroke-width="2.1" stroke-linecap="round">'
        + '<line x1="12" y1="2.2" x2="12" y2="21.8"/>'
        + '<line x1="2.6" y1="9.2" x2="21.4" y2="14.8"/>'
        + '<line x1="5.2" y1="4.4" x2="18.8" y2="19.6"/>'
        + '<line x1="18.8" y1="4.4" x2="5.2" y2="19.6"/>'
        + '<line x1="2.6" y1="14.8" x2="21.4" y2="9.2"/>'
        + '</g><circle cx="12" cy="12" r="2.2" fill="#e07a5f"/></svg>';
    }
    if (provider === 'openai') {
      return `<svg class="provider-chit-mark is-openai" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<g fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="round" stroke-linejoin="round">'
        + '<path d="M12 2.7 a4.6 4.6 0 0 1 4.4 3.2 a4.6 4.6 0 0 1 3.7 5.7 a4.6 4.6 0 0 1 -1.9 6.5 a4.6 4.6 0 0 1 -6.2 2.9 a4.6 4.6 0 0 1 -6.2 -2.9 a4.6 4.6 0 0 1 -1.9 -6.5 a4.6 4.6 0 0 1 3.7 -5.7 A4.6 4.6 0 0 1 12 2.7 Z" opacity="0.22"/>'
        + '<path d="M11.6 3.2 L15.6 5.5 C17.1 6.4 17.6 8.3 16.7 9.8 L12 12.5"/>'
        + '<path d="M16.4 6.2 L18.7 10.2 C19.6 11.7 19.1 13.6 17.6 14.5 L12.9 11.8"/>'
        + '<path d="M17.2 13.8 L14.9 17.8 C14 19.3 12.1 19.8 10.6 18.9 L10.6 13.5"/>'
        + '<path d="M12.4 20.8 L8.4 18.5 C6.9 17.6 6.4 15.7 7.3 14.2 L12 11.5"/>'
        + '<path d="M7.6 17.8 L5.3 13.8 C4.4 12.3 4.9 10.4 6.4 9.5 L11.1 12.2"/>'
        + '<path d="M6.8 10.2 L9.1 6.2 C10 4.7 11.9 4.2 13.4 5.1 L13.4 10.5"/>'
        + '</g></svg>';
    }
    if (provider === 'xai') {
      return `<svg class="provider-chit-mark is-xai" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<polygon points="16.9,2.6 20.8,2.6 7.1,21.4 3.2,21.4" fill="#f8fafc"/>'
        + '<polygon points="3.2,7.6 7.1,7.6 9.9,11.5 8.0,14.1" fill="#f8fafc"/>'
        + '<polygon points="12.2,16.5 14.1,13.9 19.6,21.4 15.6,21.4" fill="#f8fafc"/>'
        + '</svg>';
    }
    if (provider === 'deepseek') {
      return `<svg class="provider-chit-mark is-deepseek" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M20.2,11.7 C20.2,16.5 16.2,19.2 11.4,19.2 C7.4,19.2 4.6,16.8 4.4,13.6 C2.8,13.2 2.0,11.7 2.4,10.2 C3.4,10.9 4.5,10.9 5.3,10.4 C5.0,9.0 5.9,7.6 7.2,7.1 C7.1,8.3 7.7,9.1 8.6,9.5 C10.0,7.1 12.8,5.9 15.7,6.3 C18.5,6.8 20.2,8.9 20.2,11.7 Z" fill="#4d6bfe"/>'
        + '<circle cx="15.5" cy="10.9" r="1.25" fill="#e0f2fe"/>'
        + '<path d="M11.6,15.6 C13.9,16.0 15.9,15.2 17.2,13.8" fill="none" stroke="#93c5fd" stroke-width="1.35" stroke-linecap="round"/>'
        + '</svg>';
    }
    if (provider === 'qwen') {
      return `<svg class="provider-chit-mark is-qwen" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M12,2.2 L15.2,4.1 L15.2,10.0 L12,8.1 Z M20.5,7.1 L20.5,10.8 L15.4,13.8 L15.4,10.0 Z M20.5,16.9 L17.3,18.8 L12.2,15.8 L15.4,14.0 Z M12,21.8 L8.8,19.9 L8.8,14.0 L12,15.9 Z M3.5,16.9 L3.5,13.2 L8.6,10.2 L8.6,14.0 Z M3.5,7.1 L6.7,5.2 L11.8,8.2 L8.6,10.0 Z" fill="#8b7dff"/>'
        + '</svg>';
    }
    if (provider === 'kimi') {
      return `<svg class="provider-chit-mark is-kimi" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M6.0,4.6 V19.4 M13.8,8.6 L8.6,12.8 L16.6,19.4" fill="none" stroke="#f8fafc" stroke-width="2.9" stroke-linecap="round" stroke-linejoin="round"/>'
        + '<circle cx="17.2" cy="6.2" r="2.15" fill="#38bdf8"/>'
        + '</svg>';
    }
    if (provider === 'glm') {
      return `<svg class="provider-chit-mark is-glm" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<polygon points="4.0,4.6 19.6,4.6 17.8,8.0 4.0,8.0" fill="#6ee7b7"/>'
        + '<polygon points="15.0,8.0 19.2,8.0 9.0,16.0 4.8,16.0" fill="#10b981"/>'
        + '<polygon points="4.4,16.0 20.0,16.0 20.0,19.4 6.2,19.4" fill="#6ee7b7"/>'
        + '</svg>';
    }
    if (provider === 'minimax') {
      return `<svg class="provider-chit-mark is-minimax" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<rect x="3.1" y="6.4" width="2.7" height="11.6" rx="1.35" fill="#f43f5e"/>'
        + '<rect x="6.9" y="4.2" width="2.7" height="15.0" rx="1.35" fill="#fb7185"/>'
        + '<rect x="10.7" y="8.6" width="2.7" height="10.0" rx="1.35" fill="#fda4af"/>'
        + '<rect x="14.5" y="4.2" width="2.7" height="15.0" rx="1.35" fill="#fb7185"/>'
        + '<rect x="18.3" y="6.4" width="2.7" height="11.6" rx="1.35" fill="#f43f5e"/>'
        + '</svg>';
    }
    if (provider === 'mistral') {
      return `<svg class="provider-chit-mark is-mistral" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<rect x="3.5" y="4.5" width="3.4" height="3" fill="#ffd800"/><rect x="17.1" y="4.5" width="3.4" height="3" fill="#ffd800"/>'
        + '<rect x="3.5" y="7.5" width="6.8" height="3" fill="#ffaf00"/><rect x="13.7" y="7.5" width="6.8" height="3" fill="#ffaf00"/>'
        + '<rect x="3.5" y="10.5" width="17.0" height="3" fill="#ff8205"/>'
        + '<rect x="3.5" y="13.5" width="3.4" height="3" fill="#fa500f"/><rect x="10.3" y="13.5" width="3.4" height="3" fill="#fa500f"/><rect x="17.1" y="13.5" width="3.4" height="3" fill="#fa500f"/>'
        + '<rect x="2.5" y="16.5" width="5.4" height="3" fill="#e10500"/><rect x="16.1" y="16.5" width="5.4" height="3" fill="#e10500"/>'
        + '</svg>';
    }
    if (provider === 'meta') {
      return `<svg class="provider-chit-mark is-meta" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M12,11.6 C10.0,7.8 7.8,6.2 5.9,6.2 C3.7,6.2 2.4,8.6 2.4,11.9 C2.4,15.3 3.9,17.8 6.1,17.8 C8.1,17.8 9.8,15.9 12,12.2 C14.2,8.5 15.9,6.2 17.9,6.2 C20.1,6.2 21.6,8.7 21.6,12.1 C21.6,15.4 20.3,17.8 18.1,17.8 C16.2,17.8 14.0,16.2 12,12.4" fill="none" stroke="#38bdf8" stroke-width="2.65" stroke-linecap="round" stroke-linejoin="round"/>'
        + '<path d="M12,12.2 C14.2,8.5 15.9,6.2 17.9,6.2 C20.1,6.2 21.6,8.7 21.6,12.1 C21.6,15.4 20.3,17.8 18.1,17.8" fill="none" stroke="#0082fb" stroke-width="2.65" stroke-linecap="round"/>'
        + '</svg>';
    }
    if (provider === 'nvidia') {
      return `<svg class="provider-chit-mark is-nvidia" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<path d="M3.2,12.0 C5.6,7.0 10.6,4.8 15.8,6.0 C18.5,6.6 20.5,8.6 21.2,11.4 C19.0,15.8 14.2,18.4 9.0,17.2 C6.2,16.5 4.2,14.6 3.2,12.0 Z" fill="none" stroke="#76b900" stroke-width="2.3" stroke-linejoin="round"/>'
        + '<path d="M7.6,12.1 C9.2,9.4 12.6,8.4 15.4,9.8 C14.0,13.0 10.8,14.2 8.2,12.8" fill="none" stroke="#a3e635" stroke-width="2.0" stroke-linecap="round"/>'
        + '<circle cx="11.8" cy="11.6" r="1.4" fill="#d9f99d"/>'
        + '</svg>';
    }
    if (provider === 'local') {
      return `<svg class="provider-chit-mark is-local" width="${s}" height="${s}" viewBox="0 0 24 24" aria-hidden="true">`
        + '<polygon points="12,3.4 19.6,7.8 19.6,16.2 12,20.6 4.4,16.2 4.4,7.8" fill="none" stroke="#94a3b8" stroke-width="2.2" stroke-linejoin="round"/>'
        + '<circle cx="12" cy="12" r="2.7" fill="#cbd5e1"/>'
        + '</svg>';
    }
    return '';
  }
  function resolveModelBadge(modelDisplay, models, pack) {
    const rawPack = String(pack || N.ui?.getModelIconPack?.() || 'physics').trim().toLowerCase();
    const resolvedPack = (rawPack === 'elements' || rawPack === 'physics' || rawPack === 'text') ? rawPack : 'physics';
    const modelList = modelListOf(models);
    const { fullLabel, enumHint, iconHint, meta } = resolveModelInput(modelDisplay, modelList);
    const spec = fullLabel ? (matchElementModelEntry(fullLabel, enumHint, iconHint) || threePill(fullLabel)) : { key: '', tone: '', symbol: '', atomicNum: '' };
    const key = spec.key ?? (fullLabel ? '3p' : '');
    const tone = spec.tone ?? (fullLabel ? '3p' : '');
    const hay = `${normTokens(fullLabel)} ${normTokens(enumHint)}`.trim();
    const isNext = Boolean(key && resolvedPack !== 'text' && /\bnext\b/.test(hay));
    const text = fullLabel ? (compactModelTag(fullLabel, modelList) || trim(shortModelLabel(fullLabel), 7)) : '';
    const provider = fullLabel ? resolveModelProvider(modelDisplay, fullLabel, enumHint, meta, key) : '';
    const { baseName, effort } = splitModelEffort(fullLabel);
    const rawVer = (modelDisplay && typeof modelDisplay === 'object' ? (modelDisplay.model_version || modelDisplay.version) : '') || meta?.version || '';
    const version = String(rawVer || '').trim();
    const kind = (resolvedPack === 'text' || !key) ? 'pill'
      : ELEMENT_PLASMA[key]?.celestial ? 'celestial'
      : ELEMENT_PLASMA[key]?.cathedral ? 'cathedral'
      : ELEMENT_PLASMA[key]?.emblem ? 'emblem'
      : (key === 'pro-next' || key === 'flash-next' || key === '3p') ? key : 'element';
    return { sig: `${resolvedPack}:${key}:${tone}:${text}${isNext ? ':next' : ''}${provider ? `:${provider}` : ''}${version ? `:v=${version}` : ''}`, pack: resolvedPack, kind, key, tone,
      isNext, provider, effort, baseName, version, symbol: spec.symbol || '', atomicNum: spec.atomicNum ?? '', text, fullLabel };
  }

  const shortBucketLabel = (bucketId) => P.short_bucket_label(clampUtf8(String(bucketId ?? '').trim().toLowerCase(), 256));
  function hasKnownQuota(m) {
    if (!m || typeof m !== 'object' || m.quota_known === false) return false;
    if (m.quota_known === true) return m.quota_pct === undefined || m.quota_pct === null || Number.isFinite(Number(m.quota_pct));
    return typeof m.quota_pct === 'number' && Number.isFinite(m.quota_pct);
  }
  const clampPct = (v) => Math.max(0, Math.min(100, Math.round(Number(v || 0))));
  function formatModelMetaCompact(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    if (hasKnownQuota(m)) parts.push(`${clampPct(m.quota_pct)}%`);
    const unitLbl = P.format_model_unit_label(
      clampUtf8(shortBucketLabel(m.bucket_id), 128),
      clampUtf8(String(m.unit ?? '').trim().toUpperCase(), 32),
    );
    if (unitLbl) parts.push(unitLbl);
    const [st, cg] = P.classify_model_status_tag(
      Boolean(m.disabled), Boolean(m.frozen), Boolean(m.verifier_reserve_active),
      clampUtf8(String(m.congestion_bucket ?? '').trim().toLowerCase(), 32), Boolean(m.congestion_stale),
    );
    if (st) parts.push(st);
    if (cg) parts.push(cg);
    return parts.join(' · ');
  }
  function formatModelOptionLabel(m) {
    const base = m && typeof m === 'object' ? String(m.label || m.model_enum || '').trim() : '';
    const meta = base ? formatModelMetaCompact(m) : '';
    return !base ? '' : (meta ? `${base} [${meta}]` : base);
  }
  function formatModelTooltip(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    const add = (k, v) => { if (v) parts.push(`${k}: ${v}`); };
    add('bucket', String(m.bucket_id || '').trim());
    const unitStr = String(m.unit || '').trim();
    if (hasKnownQuota(m)) add('quota', `${clampPct(m.quota_pct)}%${unitStr ? ` ${unitStr}` : ''}`);
    else add('unit', unitStr);
    const resetRaw = String(m.reset_at || m.reset_time || '').trim();
    if (resetRaw && !resetRaw.startsWith('0001-01-01')) add('reset', formatDateTime(resetRaw));
    const pool = String(m.serving_pool || '').trim();
    const cong = String(m.congestion_bucket || '').trim().toLowerCase();
    if (pool) {
      const notes = [cong, m.congestion_stale ? 'stale' : ''].filter(Boolean);
      add('pool', notes.length ? `${pool} (${notes.join(', ')})` : pool);
    } else if (cong) add('congestion', `${cong}${m.congestion_stale ? ' (stale)' : ''}`);
    add('role', String(m.role_tag || '').trim());
    if (m.verifier_reserve_active) parts.push('verifier reserve active (40% floor)');
    if (m.frozen) parts.push('frozen');
    if (m.disabled) parts.push('disabled');
    return parts.join(' · ');
  }

  function findModelInfo(models, modelEnum, modelLabel) {
    if (!Array.isArray(models) || !models.length) return null;
    const enumKey = String(modelEnum || '').trim();
    const labelKey = String(modelLabel || '').trim();
    const lower = labelKey.toLowerCase();
    return (enumKey && models.find((m) => m?.model_enum === enumKey)) || (labelKey && (
      models.find((m) => m?.label === labelKey) || models.find((m) => m && (
        String(m.label || '').toLowerCase() === lower || String(m.model_enum || '').toLowerCase() === lower ||
        (Array.isArray(m.alias_hints) && m.alias_hints.some((a) => String(a || '').toLowerCase() === lower))
      ))
    )) || null;
  }
  function resolveModelMeta(models, modelEnum, modelLabel, bucketId) {
    const matched = findModelInfo(models, modelEnum, modelLabel);
    const cleanBucket = String(bucketId || '').trim();
    if (matched) return cleanBucket && !matched.bucket_id ? { ...matched, bucket_id: cleanBucket } : matched;
    if (!cleanBucket) return null;
    return { label: String(modelLabel || '').trim(), model_enum: String(modelEnum || '').trim(), bucket_id: cleanBucket };
  }
  function shortWorkspaceName(uri) {
    const clean = String(uri || '').replace(/^file:\/\//, '').replace(/\/+$/, '');
    return clean ? (clean.split('/').filter(Boolean).slice(-2).join('/') || clean) : 'Inherited';
  }
  const tailRedact = (m) => {
    const segs = m.split('/').filter(Boolean);
    return segs.length > 2 ? `…/${segs.slice(-2).join('/')}` : '…';
  };
  const redactPaths = (text, maxLen) => {
    let raw = String(text || '');
    if (typeof maxLen === 'number' && maxLen > 0 && raw.length > maxLen) {
      raw = raw.slice(0, maxLen);
      const lc = raw.charCodeAt(raw.length - 1);
      if (lc >= 0xd800 && lc <= 0xdbff) raw = raw.slice(0, -1);
    }
    const stripped = raw.split('\n').filter((l) => !/^\s+(at\s+|\S+\.go:\d+)/.test(l)).join('\n')
      .replace(/file:\/\/\/[^\s'",)]+/g, shortWorkspaceName)
      .replace(/(?:(?:\/[a-zA-Z0-9._-]+)*\/home|\/Users)\/[^/\s'",)]+(?:\/[^\s'",):]+)*/g, tailRedact);
    return (clampUtf8(stripped, 4096) === stripped ? P.redact_workspace_uris(stripped) : stripped.replace(/\/[a-zA-Z0-9._-]+\/src\/cloud\/[^\s'",):]+/g, tailRedact)).trim();
  };
  const highlightMentions = (t) => t.replace(/(^|\s)(@[a-zA-Z0-9_-]+)/g, '$1<span class="mention">$2</span>');
  const hasBlockingDissent = (task) => {
    const tGen = Number(task?.generation);
    return (task?.reviews || []).some((r) => {
      if (!r) return false;
      if (Number.isFinite(tGen) && tGen > 0 && r.generation != null && Number(r.generation) !== tGen) return false;
      return typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent';
    });
  };

  const taskBucket = (task, hasPendingAttn) => !task ? 'pending'
    : P.classify_task_bucket(clampUtf8(String(task.status ?? '').trim().toLowerCase(), 64), Boolean(hasPendingAttn), hasBlockingDissent(task));
  const accordBucket = (accord) => P.classify_accord_bucket(clampUtf8(String(accord?.phase || 'open').toLowerCase(), 64));
  const styleFor = (b, opts) => P.bucket_style(clampUtf8(b, 64), Boolean(opts?.cluster), Boolean(opts?.sealed), Boolean(opts?.accord));
  const glyphIdForBucket = (b, opts) => styleFor(b, opts).glyph_id;
  const toneForBucket = (b, opts) => styleFor(b, opts).tone_class;
  const pillClassForBucket = (b, opts) => styleFor(b, opts).pill_class;

  function glyphHtml(glyphId, toneClass = 'tone-muted', size = 12) {
    const inner = P.glyph_inner_svg(clampUtf8(glyphId, 64));
    const spinCls = glyphId === 'g-running' ? ' is-spinning' : '';
    return `<svg class="glyph ${toneClass}${spinCls}" width="${size}" height="${size}" ` +
      `viewBox="0 0 12 12" aria-hidden="true">${inner}</svg>`;
  }

  const TOKEN_POPOVER_CAP = 40;
  const tokenPopoverState = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const boundTokenPops = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  const boundTokenBtns = typeof WeakSet !== 'undefined' ? new WeakSet() : null;

  function paintTokenPopoverBody(popEl) {
    if (!popEl || !tokenPopoverState) return;
    if (popEl.classList?.contains?.('hidden')) { if (popEl.innerHTML) popEl.innerHTML = ''; return; }
    const st = tokenPopoverState.get(popEl);
    if (!st || !st.usage?.total) { if (popEl.innerHTML) popEl.innerHTML = ''; return; }
    const { usage, rowHeading, limit } = st;
    const t = usage.total;
    const stat = (v, lbl, cls = '') => `<span><strong${cls ? ` class="${cls}"` : ''}>${esc(formatTokens(v))}</strong> ${lbl}</span>`;
    const parts = [stat(t.input_tokens, 'in'), stat(t.cache_read_tokens, 'cache', 'tone-ok'), stat(t.output_tokens, 'out')];
    if (t.thinking_tokens) parts.push(stat(t.thinking_tokens, 'think'));
    const rows = usage.breakdown || [];
    const cap = Math.max(TOKEN_POPOVER_CAP, Number(limit || TOKEN_POPOVER_CAP));
    const shown = rows.length > cap ? rows.slice(0, cap) : rows;
    const remaining = Math.max(0, rows.length - shown.length);
    const cell = (v, cls = 'token-td-num') => `<div class="${cls}">${esc(formatTokens(v))}</div>`;
    const bodyRows = shown.map((r) => `<div class="token-td-name" title="${esc(r.label)}">${esc(r.label)}</div>${cell(r.input_tokens)}${cell(r.cache_read_tokens, 'token-td-num cache')}${cell(r.output_tokens)}`).join('');
    const th = [rowHeading, 'In', 'Cache', 'Out'].map((h) => `<div class="token-th">${esc(h)}</div>`).join('');
    const moreHtml = remaining > 0 ? `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shown.length} of ${rows.length}</span><button type="button" class="btn-link list-more-inline" data-token-more="1">+${remaining} more</button></div>` : '';
    const tableHtml = rows.length ? `<div class="token-table tnum">${th}${bodyRows}</div>${moreHtml}` : '';
    const count = (n, w) => `${esc(String(n || 0))} ${w}${n === 1 ? '' : 's'}`;
    popEl.innerHTML = `<div class="token-totals tnum">${parts.join('')}</div><div class="muted-text tnum" style="margin-bottom:${rows.length ? 8 : 0}px;">${count(t.model_calls, 'call')} · ${count(usage.conversations, 'chat')}${usage.partial ? ' · partial' : ''}</div>${tableHtml}`;
  }

  function bindTokenPopoverLifecycle(btnEl, popEl) {
    if (popEl && boundTokenPops && !boundTokenPops.has(popEl)) {
      boundTokenPops.add(popEl);
      popEl.addEventListener?.('click', (e) => {
        const moreBtn = e.target?.closest?.('[data-token-more]');
        if (!moreBtn) return;
        e.stopPropagation?.();
        const st = tokenPopoverState?.get(popEl);
        if (!st) return;
        st.limit = (st.limit || TOKEN_POPOVER_CAP) + TOKEN_POPOVER_CAP;
        paintTokenPopoverBody(popEl);
      });
      if (typeof MutationObserver !== 'undefined') {
        let wasHidden = Boolean(popEl.classList?.contains?.('hidden'));
        new MutationObserver(() => {
          const isHidden = Boolean(popEl.classList?.contains?.('hidden'));
          if (isHidden === wasHidden) return;
          wasHidden = isHidden;
          if (isHidden) { const st = tokenPopoverState?.get(popEl); if (st) st.limit = TOKEN_POPOVER_CAP; if (popEl.innerHTML) popEl.innerHTML = ''; }
          else paintTokenPopoverBody(popEl);
        }).observe(popEl, { attributes: true, attributeFilter: ['class'] });
      }
    }
    if (btnEl && boundTokenBtns && !boundTokenBtns.has(btnEl)) {
      boundTokenBtns.add(btnEl);
      btnEl.addEventListener?.('click', () => {
        if (!popEl) return;
        if (popEl.classList?.contains?.('hidden')) { if (popEl.innerHTML) popEl.innerHTML = ''; }
        else paintTokenPopoverBody(popEl);
      });
    }
  }

  function renderTokenPopover(btnEl, popEl, usage, rowHeading) {
    if (!btnEl || !popEl) return;
    const t = usage?.total;
    const sum = (t?.input_tokens || 0) + (t?.output_tokens || 0);
    if (!t || (!sum && !t.cache_read_tokens && !t.model_calls)) {
      [btnEl, popEl].forEach((e) => e.classList.add('hidden'));
      tokenPopoverState?.delete(popEl);
      if (popEl.innerHTML) popEl.innerHTML = '';
      return;
    }
    btnEl.textContent = `${formatTokens(sum + (t.cache_read_tokens || 0))} tok${usage.partial ? '…' : ''}`;
    btnEl.title = 'Inspect token breakdown';
    btnEl.classList.remove('hidden');
    bindTokenPopoverLifecycle(btnEl, popEl);
    const prev = tokenPopoverState?.get(popEl);
    tokenPopoverState?.set(popEl, { usage, rowHeading, limit: (prev && !popEl.classList?.contains?.('hidden')) ? (prev.limit || TOKEN_POPOVER_CAP) : TOKEN_POPOVER_CAP });
    if (popEl.classList?.contains?.('hidden')) { if (popEl.innerHTML) popEl.innerHTML = ''; return; }
    paintTokenPopoverBody(popEl);
  }

  const isActionableAttentionKind = (kind) => P.is_actionable_attention_kind(clampUtf8(String(kind ?? '').trim().toLowerCase(), 64));
  const isActionableAttention = (ev) => Boolean(ev && ev.pending && isActionableAttentionKind(ev.kind));

  N.fmt = { _clampUtf8: clampUtf8, qs, trim, esc, sentenceCase, isActionableAttentionKind, isActionableAttention, formatStatusLabel, formatActionLabel, isGhostTaskStatus, formatShortTime, formatDateTime,
    formatDurationMs, elapsedBetween, formatRelativeAge, formatTokens, shortModelLabel, ELEMENT_MODEL_MAP,
    ELEMENT_PLASMA, compactModelTag, isArtworkIconKey, resolveModelBadge, resolveModelProvider, providerLabel, providerChitSvg, hasKnownQuota, resolveGyroKey, setModelIconAliases, getModelIconAliases, shortBucketLabel, formatModelMetaCompact, formatModelOptionLabel,
    formatModelTooltip, findModelInfo, resolveModelMeta, shortWorkspaceName, redactPaths, highlightMentions,
    hasBlockingDissent, taskBucket, accordBucket, glyphIdForBucket, toneForBucket,
    pillClassForBucket, glyphHtml, renderTokenPopover };
})(window);
