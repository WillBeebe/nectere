/* BEGIN faric app -experimental-app -profile js -global __nectereApiPolicy 02_api_policy.fari */
// Source SHA256: 6ebde9cefdb401708421bcfdaa9295f66fb3510fad298395b6a07a8ec80d2393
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
const _FARI_MAX_ALLOC_BYTES = 4194304n;

const _FARI_SCH_0 = {"kind":"Int32"};
const _FARI_SCH_1 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_3 = {"kind":"Bool"};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_5 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_6 = {"kind":"Int64"};
const _FARI_SCH_7 = {"kind":"Utf8","min":0,"max":256};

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
  if ((!(_fariFloatRel(">", _fari_op_4, _fariFloatGuard(0, "canonical", "reject"), "canonical")))) {
    _fari_if_5 = 0;
  } else {
    const _fari_op_6 = x;
    let _fari_if_7;
    if (_fariFloatRel(">=", _fari_op_6, _fariFloatGuard(2.147483647e+09, "canonical", "reject"), "canonical")) {
      _fari_if_7 = 2147483647;
    } else {
      const _fari_op_8 = x;
      const _fari_call_9 = floor_i32(_fariFloatGuard((_fari_op_8) + (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject"));
      _fari_if_7 = _fari_call_9;
    }
    _fari_if_5 = _fari_if_7;
  }
  return _fari_if_5;
}

function is_valid_chunk(clean) {
  clean = _fariValidate(_FARI_SCH_2, clean, "clean");
  const _fari_ms_10 = clean;
  let _fari_mr_11 = undefined;
  let _fari_mmatched_12 = false;
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "backdrop")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "celestial")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "workspace-graph")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "panels")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "playback")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "audio")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "example")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_10, "fari")) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = true;
      }
    }
  }
  if (!_fari_mmatched_12) {
    if (true) {
      if (true) {
        _fari_mmatched_12 = true;
        _fari_mr_11 = false;
      }
    }
  }
  if (!_fari_mmatched_12) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_11;
}

function shared_worker_backoff_ms(fail_count) {
  fail_count = _fariValidate(_FARI_SCH_0, fail_count, "fail_count");
  const _fari_op_13 = fail_count;
  let _fari_if_14;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_13, 1) <= 0)) {
    _fari_if_14 = 0;
  } else {
    const _fari_op_15 = fail_count;
    let _fari_if_16;
    if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_15, 5) >= 0)) {
      _fari_if_16 = 4;
    } else {
      const _fari_op_17 = fail_count;
      _fari_if_16 = _fariIntSub("Int32", _fari_op_17, 1, "checked");
    }
    _fari_if_14 = _fari_if_16;
  }
  const step = _fari_if_14;
  const _fari_ms_18 = step;
  let _fari_mr_19 = undefined;
  let _fari_mmatched_20 = false;
  if (!_fari_mmatched_20) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_18, 0)) {
      if (true) {
        _fari_mmatched_20 = true;
        _fari_mr_19 = 1;
      }
    }
  }
  if (!_fari_mmatched_20) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_18, 1)) {
      if (true) {
        _fari_mmatched_20 = true;
        _fari_mr_19 = 2;
      }
    }
  }
  if (!_fari_mmatched_20) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_18, 2)) {
      if (true) {
        _fari_mmatched_20 = true;
        _fari_mr_19 = 4;
      }
    }
  }
  if (!_fari_mmatched_20) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_18, 3)) {
      if (true) {
        _fari_mmatched_20 = true;
        _fari_mr_19 = 8;
      }
    }
  }
  if (!_fari_mmatched_20) {
    if (true) {
      if (true) {
        _fari_mmatched_20 = true;
        _fari_mr_19 = 16;
      }
    }
  }
  if (!_fari_mmatched_20) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  const mult = _fari_mr_19;
  const raw = _fariIntMul("Int32", 5000, mult, "checked");
  const _fari_op_21 = raw;
  let _fari_if_22;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_21, 60000) > 0)) {
    _fari_if_22 = 60000;
  } else {
    _fari_if_22 = raw;
  }
  return _fari_if_22;
}

function can_use_shared_worker_policy(has_sw, proto, failed, retry_after_ms, now_ms) {
  has_sw = _fariValidate(_FARI_SCH_3, has_sw, "has_sw");
  proto = _fariValidate(_FARI_SCH_4, proto, "proto");
  failed = _fariValidate(_FARI_SCH_3, failed, "failed");
  retry_after_ms = _fariValidate(_FARI_SCH_1, retry_after_ms, "retry_after_ms");
  now_ms = _fariValidate(_FARI_SCH_1, now_ms, "now_ms");
  if ((!(has_sw))) {
    return false;
  }
  const _fari_op_23 = proto;
  let _fari_and_24 = false;
  if (!_fariEqTyped(_FARI_SCH_4, _fari_op_23, "http:")) {
    const _fari_op_25 = proto;
    _fari_and_24 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_25, "https:"));
  }
  if (_fari_and_24) {
    return false;
  }
  let _fari_and_26 = false;
  if (failed) {
    const _fari_op_27 = retry_after_ms;
    _fari_and_26 = Boolean(_fariFloatRel(">", _fari_op_27, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  let _fari_and_28 = false;
  if (_fari_and_26) {
    const _fari_op_29 = now_ms;
    _fari_and_28 = Boolean(_fariFloatRel("<", _fari_op_29, retry_after_ms, "canonical"));
  }
  if (_fari_and_28) {
    return false;
  }
  return true;
}

function estimate_header_payload_bytes(has_uncomp, uncomp, ce_lower, has_cl, content_length) {
  has_uncomp = _fariValidate(_FARI_SCH_3, has_uncomp, "has_uncomp");
  uncomp = _fariValidate(_FARI_SCH_1, uncomp, "uncomp");
  ce_lower = _fariValidate(_FARI_SCH_2, ce_lower, "ce_lower");
  has_cl = _fariValidate(_FARI_SCH_3, has_cl, "has_cl");
  content_length = _fariValidate(_FARI_SCH_1, content_length, "content_length");
  let _fari_and_30 = false;
  if (has_uncomp) {
    const _fari_op_31 = uncomp;
    _fari_and_30 = Boolean(_fariFloatRel(">", _fari_op_31, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  if (_fari_and_30) {
    const _fari_op_32 = uncomp;
    const _fari_call_33 = round_pos_i32(_fariFloatGuard((_fari_op_32) * (_fariFloatGuard(3, "canonical", "reject")), "canonical", "reject"));
    return _fari_call_33;
  }
  const _fari_op_34 = ce_lower;
  let _fari_or_35 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_34, ""))) {
    const _fari_op_36 = ce_lower;
    _fari_or_35 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_36, "identity"));
  }
  let _fari_and_37 = false;
  if (_fari_or_35) {
    _fari_and_37 = Boolean(has_cl);
  }
  let _fari_and_38 = false;
  if (_fari_and_37) {
    const _fari_op_39 = content_length;
    _fari_and_38 = Boolean(_fariFloatRel(">", _fari_op_39, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  if (_fari_and_38) {
    const _fari_op_40 = content_length;
    const _fari_call_41 = round_pos_i32(_fariFloatGuard((_fari_op_40) * (_fariFloatGuard(3, "canonical", "reject")), "canonical", "reject"));
    return _fari_call_41;
  }
  return -1;
}

function should_use_etag_worker(use_etag, is_get, has_inm, has_prefetch, starts_slash, can_sw, has_body) {
  use_etag = _fariValidate(_FARI_SCH_3, use_etag, "use_etag");
  is_get = _fariValidate(_FARI_SCH_3, is_get, "is_get");
  has_inm = _fariValidate(_FARI_SCH_3, has_inm, "has_inm");
  has_prefetch = _fariValidate(_FARI_SCH_3, has_prefetch, "has_prefetch");
  starts_slash = _fariValidate(_FARI_SCH_3, starts_slash, "starts_slash");
  can_sw = _fariValidate(_FARI_SCH_3, can_sw, "can_sw");
  has_body = _fariValidate(_FARI_SCH_3, has_body, "has_body");
  let _fari_and_42 = false;
  if (use_etag) {
    _fari_and_42 = Boolean(is_get);
  }
  let _fari_and_43 = false;
  if (_fari_and_42) {
    _fari_and_43 = Boolean((!(has_inm)));
  }
  let _fari_and_44 = false;
  if (_fari_and_43) {
    _fari_and_44 = Boolean((!(has_prefetch)));
  }
  let _fari_and_45 = false;
  if (_fari_and_44) {
    _fari_and_45 = Boolean(starts_slash);
  }
  let _fari_and_46 = false;
  if (_fari_and_45) {
    _fari_and_46 = Boolean(can_sw);
  }
  let _fari_and_47 = false;
  if (_fari_and_46) {
    _fari_and_47 = Boolean((!(has_body)));
  }
  return _fari_and_47;
}

function is_auth_expired_status(status) {
  status = _fariValidate(_FARI_SCH_0, status, "status");
  const _fari_op_48 = status;
  return _fariEqTyped(_FARI_SCH_0, _fari_op_48, 401);
}

function should_invalidate_detail_entry(entry_sid, target_sid, has_board_seq, entry_seq, new_seq) {
  entry_sid = _fariValidate(_FARI_SCH_5, entry_sid, "entry_sid");
  target_sid = _fariValidate(_FARI_SCH_5, target_sid, "target_sid");
  has_board_seq = _fariValidate(_FARI_SCH_3, has_board_seq, "has_board_seq");
  entry_seq = _fariValidate(_FARI_SCH_6, entry_seq, "entry_seq");
  new_seq = _fariValidate(_FARI_SCH_6, new_seq, "new_seq");
  const _fari_op_49 = target_sid;
  let _fari_or_50 = true;
  if (!(_fariEqTyped(_FARI_SCH_5, _fari_op_49, ""))) {
    const _fari_op_51 = entry_sid;
    _fari_or_50 = Boolean(!_fariEqTyped(_FARI_SCH_5, _fari_op_51, target_sid));
  }
  if (_fari_or_50) {
    return false;
  }
  if ((!(has_board_seq))) {
    return true;
  }
  const _fari_op_52 = entry_seq;
  return (_fariCmpTyped(_FARI_SCH_6, _fari_op_52, new_seq) < 0);
}

function is_usage_cache_fresh(force, has_data, terminal, cached_key, key, cached_wm, wm, cached_at_ms, now_ms, min_interval_ms) {
  force = _fariValidate(_FARI_SCH_3, force, "force");
  has_data = _fariValidate(_FARI_SCH_3, has_data, "has_data");
  terminal = _fariValidate(_FARI_SCH_3, terminal, "terminal");
  cached_key = _fariValidate(_FARI_SCH_7, cached_key, "cached_key");
  key = _fariValidate(_FARI_SCH_7, key, "key");
  cached_wm = _fariValidate(_FARI_SCH_5, cached_wm, "cached_wm");
  wm = _fariValidate(_FARI_SCH_5, wm, "wm");
  cached_at_ms = _fariValidate(_FARI_SCH_1, cached_at_ms, "cached_at_ms");
  now_ms = _fariValidate(_FARI_SCH_1, now_ms, "now_ms");
  min_interval_ms = _fariValidate(_FARI_SCH_1, min_interval_ms, "min_interval_ms");
  let _fari_or_53 = true;
  if (!(force)) {
    _fari_or_53 = Boolean((!(has_data)));
  }
  if (_fari_or_53) {
    return false;
  }
  if (terminal) {
    const _fari_op_54 = cached_key;
    return _fariEqTyped(_FARI_SCH_7, _fari_op_54, key);
  }
  const _fari_op_55 = wm;
  let _fari_and_56 = false;
  if (!_fariEqTyped(_FARI_SCH_5, _fari_op_55, "")) {
    const _fari_op_57 = cached_wm;
    _fari_and_56 = Boolean(_fariEqTyped(_FARI_SCH_5, _fari_op_57, wm));
  }
  if (_fari_and_56) {
    return true;
  }
  const _fari_op_58 = now_ms;
  const _fari_op_59 = _fariFloatGuard((_fari_op_58) - (cached_at_ms), "canonical", "reject");
  return _fariFloatRel("<", _fari_op_59, min_interval_ms, "canonical");
}

function resolve_api_timeout_ms(has_opt, opt_ms, default_ms) {
  has_opt = _fariValidate(_FARI_SCH_3, has_opt, "has_opt");
  opt_ms = _fariValidate(_FARI_SCH_1, opt_ms, "opt_ms");
  default_ms = _fariValidate(_FARI_SCH_1, default_ms, "default_ms");
  let _fari_if_60;
  if (has_opt) {
    _fari_if_60 = opt_ms;
  } else {
    _fari_if_60 = default_ms;
  }
  return _fari_if_60;
}

function backoff_capped_ok(fail_count) {
  fail_count = _fariValidate(_FARI_SCH_6, fail_count, "fail_count");
  const _fari_call_61 = shared_worker_backoff_ms(_fariCastNumeric(fail_count, "Int64", "Int32", 0, 0, "half_even", "checked", "reject", "reject"));
  const b = _fari_call_61;
  const _fari_op_62 = b;
  let _fari_and_63 = false;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_62, 5000) >= 0)) {
    const _fari_op_64 = b;
    _fari_and_63 = Boolean((_fariCmpTyped(_FARI_SCH_0, _fari_op_64, 60000) <= 0));
  }
  return _fari_and_63;
}

function api_policy_boundaries_ok() {
  const cap64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
  const _fari_call_65 = is_valid_chunk("backdrop");
  let _fari_and_66 = false;
  if (_fari_call_65) {
    const _fari_call_67 = is_valid_chunk("fari");
    _fari_and_66 = Boolean(_fari_call_67);
  }
  let _fari_and_68 = false;
  if (_fari_and_66) {
    const _fari_call_69 = is_valid_chunk("unknown");
    _fari_and_68 = Boolean((!(_fari_call_69)));
  }
  let _fari_and_70 = false;
  if (_fari_and_68) {
    const _fari_call_71 = is_valid_chunk("café");
    _fari_and_70 = Boolean((!(_fari_call_71)));
  }
  let _fari_and_72 = false;
  if (_fari_and_70) {
    const _fari_call_73 = is_valid_chunk(cap64);
    _fari_and_72 = Boolean((!(_fari_call_73)));
  }
  const b0 = _fari_and_72;
  const _fari_call_74 = shared_worker_backoff_ms(1);
  const _fari_op_75 = _fari_call_74;
  let _fari_and_76 = false;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_75, 5000)) {
    const _fari_call_77 = shared_worker_backoff_ms(4);
    const _fari_op_78 = _fari_call_77;
    _fari_and_76 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_78, 40000));
  }
  let _fari_and_79 = false;
  if (_fari_and_76) {
    const _fari_call_80 = shared_worker_backoff_ms(5);
    const _fari_op_81 = _fari_call_80;
    _fari_and_79 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_81, 60000));
  }
  let _fari_and_82 = false;
  if (_fari_and_79) {
    const _fari_call_83 = shared_worker_backoff_ms(9);
    const _fari_op_84 = _fari_call_83;
    _fari_and_82 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_84, 60000));
  }
  const b1 = _fari_and_82;
  const _fari_op_85 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_call_86 = can_use_shared_worker_policy(true, "file:", false, _fari_op_85, _fariFloatGuard(100, "canonical", "reject"));
  let _fari_and_87 = false;
  if ((!(_fari_call_86))) {
    const _fari_op_88 = _fariFloatGuard(200, "canonical", "reject");
    const _fari_call_89 = can_use_shared_worker_policy(true, "https:", true, _fari_op_88, _fariFloatGuard(250, "canonical", "reject"));
    _fari_and_87 = Boolean(_fari_call_89);
  }
  let _fari_and_90 = false;
  if (_fari_and_87) {
    const _fari_op_91 = _fariFloatGuard(200, "canonical", "reject");
    const _fari_call_92 = can_use_shared_worker_policy(true, "http:", true, _fari_op_91, _fariFloatGuard(150, "canonical", "reject"));
    _fari_and_90 = Boolean((!(_fari_call_92)));
  }
  const b2 = _fari_and_90;
  const _fari_op_93 = _fariFloatGuard(100, "canonical", "reject");
  const _fari_call_94 = estimate_header_payload_bytes(true, _fari_op_93, "", false, _fariFloatGuard(0, "canonical", "reject"));
  const _fari_op_95 = _fari_call_94;
  let _fari_and_96 = false;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_95, 300)) {
    const _fari_op_97 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_call_98 = estimate_header_payload_bytes(false, _fari_op_97, "gzip", true, _fariFloatGuard(100, "canonical", "reject"));
    const _fari_op_99 = _fari_call_98;
    _fari_and_96 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_99, -1));
  }
  let _fari_and_100 = false;
  if (_fari_and_96) {
    const _fari_op_101 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_call_102 = estimate_header_payload_bytes(false, _fari_op_101, "identity", true, _fariFloatGuard(50, "canonical", "reject"));
    const _fari_op_103 = _fari_call_102;
    _fari_and_100 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_103, 150));
  }
  let _fari_and_104 = false;
  if (_fari_and_100) {
    const _fari_op_105 = _fariFloatGuard(1e+12, "canonical", "reject");
    const _fari_call_106 = estimate_header_payload_bytes(true, _fari_op_105, "", false, _fariFloatGuard(0, "canonical", "reject"));
    const _fari_op_107 = _fari_call_106;
    _fari_and_104 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_107, 2147483647));
  }
  const b3 = _fari_and_104;
  const _fari_call_108 = should_invalidate_detail_entry("café", "café", true, 5n, 6n);
  let _fari_and_109 = false;
  if (_fari_call_108) {
    const _fari_call_110 = should_invalidate_detail_entry("café", "café", true, 6n, 6n);
    _fari_and_109 = Boolean((!(_fari_call_110)));
  }
  const b4 = _fari_and_109;
  const _fari_op_111 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_op_112 = _fariFloatGuard(1000, "canonical", "reject");
  const _fari_call_113 = is_usage_cache_fresh(false, true, true, "café", "café", "", "", _fari_op_111, _fari_op_112, _fariFloatGuard(5000, "canonical", "reject"));
  let _fari_and_114 = false;
  if (_fari_call_113) {
    const _fari_op_115 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_op_116 = _fariFloatGuard(1000, "canonical", "reject");
    const _fari_call_117 = is_usage_cache_fresh(true, true, true, "k1", "k1", "", "", _fari_op_115, _fari_op_116, _fariFloatGuard(5000, "canonical", "reject"));
    _fari_and_114 = Boolean((!(_fari_call_117)));
  }
  const b5 = _fari_and_114;
  const _fari_call_118 = is_auth_expired_status(401);
  let _fari_and_119 = false;
  if (_fari_call_118) {
    const _fari_call_120 = is_auth_expired_status(403);
    _fari_and_119 = Boolean((!(_fari_call_120)));
  }
  let _fari_and_121 = false;
  if (_fari_and_119) {
    const _fari_call_122 = is_auth_expired_status(200);
    _fari_and_121 = Boolean((!(_fari_call_122)));
  }
  let _fari_and_123 = false;
  if (_fari_and_121) {
    const _fari_op_124 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_call_125 = resolve_api_timeout_ms(true, _fari_op_124, _fariFloatGuard(15000, "canonical", "reject"));
    const _fari_op_126 = _fari_call_125;
    _fari_and_123 = Boolean(_fariFloatRel("==", _fari_op_126, _fariFloatGuard(0, "canonical", "reject"), "canonical"));
  }
  let _fari_and_127 = false;
  if (_fari_and_123) {
    const _fari_op_128 = _fariFloatGuard(0, "canonical", "reject");
    const _fari_call_129 = resolve_api_timeout_ms(false, _fari_op_128, _fariFloatGuard(15000, "canonical", "reject"));
    const _fari_op_130 = _fari_call_129;
    _fari_and_127 = Boolean(_fariFloatRel("==", _fari_op_130, _fariFloatGuard(15000, "canonical", "reject"), "canonical"));
  }
  const b6 = _fari_and_127;
  let _fari_and_131 = false;
  if (b0) {
    _fari_and_131 = Boolean(b1);
  }
  let _fari_and_132 = false;
  if (_fari_and_131) {
    _fari_and_132 = Boolean(b2);
  }
  let _fari_and_133 = false;
  if (_fari_and_132) {
    _fari_and_133 = Boolean(b3);
  }
  let _fari_and_134 = false;
  if (_fari_and_133) {
    _fari_and_134 = Boolean(b4);
  }
  let _fari_and_135 = false;
  if (_fari_and_134) {
    _fari_and_135 = Boolean(b5);
  }
  let _fari_and_136 = false;
  if (_fari_and_135) {
    _fari_and_136 = Boolean(b6);
  }
  return _fari_and_136;
}

globalScope["__nectereApiPolicy"] = Object.freeze({
  FariRuntimeError,
  is_valid_chunk,
  shared_worker_backoff_ms,
  can_use_shared_worker_policy,
  estimate_header_payload_bytes,
  should_use_etag_worker,
  is_auth_expired_status,
  should_invalidate_detail_entry,
  is_usage_cache_fresh,
  resolve_api_timeout_ms,
  backoff_capped_ok,
  api_policy_boundaries_ok,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */
(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const P = root.__nectereApiPolicy;
  const clampStr = (v, maxBytes) => {
    const s = String(v ?? '');
    let bytes = 0, out = '';
    for (let i = 0; i < s.length; i++) {
      const cp = s.codePointAt(i);
      const step = cp > 0xffff ? 2 : 1;
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      const b = cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4;
      if (bytes + b > maxBytes) break;
      out += step === 2 ? s.slice(i, i + 2) : s[i];
      bytes += b;
      if (step === 2) i++;
    }
    return out;
  };
  const sr = (typeof window.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && window.__ANTIGRAVITY_SIDECAR_SEARCH__) || window.location.search || '';
  const parseQueryParams = (raw) => {
    const clean = String(raw || '');
    if (typeof URLSearchParams === 'function') {
      return new URLSearchParams(clean && !clean.startsWith('?') ? `?${clean}` : clean);
    }
    const map = Object.create(null);
    for (const kv of clean.replace(/^\?/, '').split('&')) {
      if (!kv) continue;
      const idx = kv.indexOf('=');
      let k = idx >= 0 ? kv.slice(0, idx) : kv;
      let v = idx >= 0 ? kv.slice(idx + 1) : '';
      try { k = decodeURIComponent(k); } catch (_) {}
      try { v = decodeURIComponent(v); } catch (_) {}
      if (k) map[k] = v;
    }
    return {
      get: (k) => (Object.prototype.hasOwnProperty.call(map, k) ? map[k] : null),
      set: (k, v) => { map[k] = String(v); },
      toString: () => Object.keys(map).map((k) => `${encodeURIComponent(k)}=${encodeURIComponent(map[k])}`).join('&'),
    };
  };
  const urlParams = parseQueryParams(sr);
  const isAuxView = urlParams.get('view') === 'aux';
  const initialSwarmId = (urlParams.get('swarm') || urlParams.get('swarm_id') || '').trim();
  const initialSubTab = (urlParams.get('subtab') || urlParams.get('tab') || '').trim().toLowerCase();
  const initialTaskName = (urlParams.get('task') || '').trim();
  const currentConvId = () => window.sidecar?.conversationId || urlParams.get('conversationId') || '';

  async function rawFetch(path, opts = {}) {
    if (window.sidecar?.fetch) return window.sidecar.fetch(path, opts);
    const headers = { ...(opts.headers || {}) };
    if (opts.body !== undefined && !headers['Content-Type']) headers['Content-Type'] = 'application/json';
    const tok = urlParams.get('token');
    if (tok) headers['X-Sidecar-Token'] = tok;
    return fetch(path, { ...opts, headers });
  }

  const MAX_BG_CONCURRENT = 3;
  let bgInFlight = 0;
  const bgQueue = [];
  const abortErr = () => (typeof DOMException !== 'undefined'
    ? new DOMException('The operation was aborted.', 'AbortError')
    : Object.assign(new Error('The operation was aborted.'), { name: 'AbortError' }));
  function drainBgQueue() {
    while (bgInFlight < MAX_BG_CONCURRENT && bgQueue.length) {
      const next = bgQueue.shift();
      if (!next.cancelled) next.start();
    }
  }
  function scheduleBg(fn, signal) {
    if (signal?.aborted) return Promise.reject(abortErr());
    return new Promise((resolve, reject) => {
      const entry = { cancelled: false, start: null };
      const onAbort = () => {
        entry.cancelled = true;
        const idx = bgQueue.indexOf(entry);
        if (idx >= 0) bgQueue.splice(idx, 1);
        reject(abortErr());
      };
      entry.start = () => {
        signal?.removeEventListener('abort', onAbort);
        if (entry.cancelled || signal?.aborted) {
          reject(abortErr());
          return drainBgQueue();
        }
        bgInFlight += 1;
        Promise.resolve().then(fn).then(resolve, reject).finally(() => {
          bgInFlight = Math.max(0, bgInFlight - 1);
          drainBgQueue();
        });
      };
      if (bgInFlight < MAX_BG_CONCURRENT) return entry.start();
      signal?.addEventListener('abort', onAbort, { once: true });
      bgQueue.push(entry);
    });
  }
  function createTimeoutSignal(callerSignal, timeoutMs) {
    if (typeof AbortController === 'undefined') return { signal: callerSignal, cleanup: () => {}, timedOut: () => false };
    const ac = new AbortController();
    let [didTimeout, timer] = [false, null];
    const onAbort = () => ac.abort();
    if (callerSignal?.aborted) {
      ac.abort();
      return { signal: ac.signal, cleanup: () => {}, timedOut: () => false };
    }
    callerSignal?.addEventListener('abort', onAbort, { once: true });
    if (timeoutMs > 0) timer = setTimeout(() => { didTimeout = true; ac.abort(); }, timeoutMs);
    return {
      signal: ac.signal, timedOut: () => didTimeout,
      cleanup: () => {
        if (timer) clearTimeout(timer);
        timer = null;
        callerSignal?.removeEventListener('abort', onAbort);
      },
    };
  }
  const ETAG_CACHE_MAX = 16;
  const ETAG_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const ETAG_CACHE_WORKER_MAX_BYTES = 512 * 1024;
  const DETAIL_CACHE_MAX = 32;
  const DETAIL_CACHE_MAX_BYTES = 2 * 1024 * 1024;
  const SSE_BUF_MAX = 512 * 1024;
  const etagCache = new Map();
  const detailCache = new Map();
  const detailInFlight = new Map();
  const swarmBoardSeqs = new Map();
  let authOkEpoch = 0;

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
  if (!N.setApproxBytes) N.setApproxBytes = setApproxBytes;
  if (!N.getApproxBytes) N.getApproxBytes = getApproxBytes;

  function isHostOccluded() {
    if (typeof document !== 'undefined' && document.hidden) return true;
    if (root.sidecar?.isHostOccluded?.()) return true;
    if (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-host-occluded') === '1') return true;
    return false;
  }

  function estimateObjectBytes(val) {
    if (typeof N._estimateObjectBytes === 'function') return N._estimateObjectBytes(val);
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return val.length * 2 + 16;
    if (typeof val !== 'object') return 16;
    const budget = { left: 4096 };
    const visiting = new Set();
    const measure = (node, depth) => {
      if (node === null || node === undefined) return 8;
      if (typeof node === 'string') return node.length * 2 + 16;
      if (typeof node !== 'object') return 16;
      if (ArrayBuffer.isView(node) || node instanceof ArrayBuffer) return node.byteLength + 32;
      if (depth > 0) { const c = getApproxBytes(node); if (c > 0) return c; }
      if (visiting.has(node)) return 16;
      if (depth >= 10) return Array.isArray(node) ? (32 + node.length * 64) : (48 + Object.keys(node).length * 64);
      budget.left -= 1;
      visiting.add(node);
      try {
        const isArr = Array.isArray(node);
        const keys = isArr ? null : Object.keys(node);
        const len = isArr ? node.length : keys.length;
        const overhead = isArr ? (32 + len * 8) : (48 + len * 24);
        if (!len) return overhead;
        const k = Math.min(len, !isArr && depth === 0 ? 64 : (depth <= 3 ? 32 : 16));
        let [sum, actual] = [0, 0];
        for (let i = 0; i < k; i += 1) {
          if (i > 0 && budget.left <= 0) break;
          const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
          sum += isArr ? measure(node[idx], depth + 1) : (keys[idx].length * 2 + measure(node[keys[idx]], depth + 1));
          actual += 1;
        }
        return overhead + (actual > 0 ? Math.round((sum / actual) * len) : 0);
      } finally { visiting.delete(node); }
    };
    return measure(val, 0);
  }

  function estimatePayloadBytes(val, headers) {
    const uncomp = headers ? Number(readRespHeader(headers, 'X-Uncompressed-Bytes')) : 0;
    const ce = headers ? clampStr(String(readRespHeader(headers, 'Content-Encoding') || '').trim().toLowerCase(), 64) : '';
    const cl = headers ? Number(readRespHeader(headers, 'Content-Length')) : 0;
    const hdrEst = P.estimate_header_payload_bytes(
      Number.isFinite(uncomp) && uncomp > 0, Number.isFinite(uncomp) ? uncomp : 0,
      ce, Number.isFinite(cl) && cl > 0, Number.isFinite(cl) ? cl : 0,
    );
    if (hdrEst >= 0) return hdrEst;
    return estimateObjectBytes(val);
  }

  // Lazy JS asset chunk loader (singleflight, zero-overhead when full /app.js is loaded).
  const loadedChunks = new Set();
  const chunkInFlight = new Map();
  function isChunkLoaded(name) {
    const clean = clampStr(String(name || '').trim(), 64);
    if (!P.is_valid_chunk(clean)) return false;
    if (loadedChunks.has(clean)) return true;
    let present = false;
    if (clean === 'backdrop') {
      present = Boolean(N._graphInternals?.createLivingAsciiGrid || N._backdropLoaded
        || typeof N.graph?.createLivingAsciiGrid === 'function'
        || (N.livingGrid && typeof N.livingGrid.setTheme === 'function'));
    } else if (clean === 'celestial') {
      present = Boolean((N.celestial && typeof N.celestial.draw === 'function') || N._celestialLoaded);
    } else if (clean === 'workspace-graph') {
      present = Boolean(N.wsGraph && typeof N.wsGraph.render === 'function');
    } else if (clean === 'panels') {
      present = Boolean(N._panelsLoaded || typeof N.swarm?.renderSwarmDetailInspector === 'function'
        || (typeof N.swarm?.renderDetailInspector === 'function' && typeof N.outcome?.render === 'function'));
    } else if (clean === 'fari') {
      present = Boolean(N.fariSurface && N.fariControls && N._swarmInternals?.fariSteps);
    } else if (clean === 'audio') {
      present = Boolean(N.handoffs && N.listenAudio && N.soundPicker && N.narration && N.symphony);
    } else if (clean === 'playback') {
      present = Boolean(N.runPlayback && typeof N.runPlayback.bind === 'function' && N.playbackTimeline);
    } else if (clean === 'example') {
      present = Boolean(N.examplePlan && typeof N.examplePlan.show === 'function');
    }
    if (present) loadedChunks.add(clean);
    return present;
  }
  function loadChunk(name) {
    const clean = clampStr(String(name || '').trim(), 64);
    if (!P.is_valid_chunk(clean)) return Promise.resolve(false);
    if (isChunkLoaded(clean)) return Promise.resolve(true);
    if (chunkInFlight.has(clean)) return chunkInFlight.get(clean);
    if (typeof document === 'undefined' || typeof document.createElement !== 'function') {
      return Promise.resolve(false);
    }
    const host = document.head || document.body;
    if (!host || typeof host.appendChild !== 'function') return Promise.resolve(false);
    const p = new Promise((resolve) => {
      const script = document.createElement('script');
      script.src = `/app-${clean}.js`;
      script.async = true;
      let done = false;
      const finish = (ok) => {
        if (done) return;
        done = true;
        chunkInFlight.delete(clean);
        if (ok) loadedChunks.add(clean);
        else safeTry(() => script.parentNode?.removeChild?.(script));
        resolve(Boolean(ok));
      };
      script.onload = () => finish(true);
      script.onerror = () => finish(false);
      try {
        host.appendChild(script);
      } catch (_) {
        finish(false);
      }
    });
    chunkInFlight.set(clean, p);
    return p;
  }
  N.chunks = { load: loadChunk, isLoaded: isChunkLoaded };

  // SharedWorker multiplexed SSE + singleflight 4 MiB GET cache bridge (falls back cleanly to BroadcastChannel/fetch).
  const readAuthToken = () => {
    const injected = typeof window.__ANTIGRAVITY_SIDECAR_CONFIG__ === 'object' && window.__ANTIGRAVITY_SIDECAR_CONFIG__ !== null
      ? window.__ANTIGRAVITY_SIDECAR_CONFIG__.token : '';
    return String(injected || urlParams.get('token') || '');
  };
  const swBridge = {
    worker: null,
    port: null,
    ready: false,
    failed: false,
    failCount: 0,
    retryAfter: 0,
    connecting: null,
    reqSeq: 0,
    pendingFetches: new Map(),
    streamHandlers: new Set(),
    lastStatus: 'polling',
    clientId: '',
  };
  function canUseSharedWorker() {
    const proto = clampStr(String(window.location?.protocol || ''), 32);
    const ok = P.can_use_shared_worker_policy(typeof SharedWorker === 'function', proto, Boolean(swBridge.failed), Number(swBridge.retryAfter || 0), Date.now());
    if (ok && swBridge.failed) swBridge.failed = false;
    return ok;
  }
  function failSharedWorker() {
    if (swBridge.failed && swBridge.retryAfter > Date.now()) return;
    swBridge.failed = true;
    swBridge.ready = false;
    swBridge.failCount += 1;
    const backoffMs = P.shared_worker_backoff_ms(swBridge.failCount | 0);
    swBridge.retryAfter = Date.now() + backoffMs;
    const oldPort = swBridge.port;
    swBridge.port = null;
    swBridge.worker = null;
    safeTry(() => oldPort?.close?.());
    for (const [, p] of swBridge.pendingFetches.entries()) {
      p.resolve(null);
    }
    swBridge.pendingFetches.clear();
    for (const h of Array.from(swBridge.streamHandlers)) {
      safeTry(() => h.onWorkerUnavailable?.());
    }
  }
  function ensureSharedWorker() {
    if (!canUseSharedWorker()) return Promise.resolve(false);
    if (swBridge.ready && swBridge.port) return Promise.resolve(true);
    if (swBridge.connecting) return swBridge.connecting;
    swBridge.connecting = new Promise((resolve) => {
      let settled = false;
      const done = (ok) => {
        if (settled) return;
        settled = true;
        swBridge.connecting = null;
        if (!ok) failSharedWorker();
        resolve(ok);
      };
      try {
        const w = new SharedWorker('/shared-worker.js', { name: 'nectere-shared-v1' });
        const port = w.port;
        if (!port) return done(false);
        swBridge.worker = w;
        swBridge.port = port;
        if (!swBridge.clientId) swBridge.clientId = genTabId('swc');
        const timeout = setTimeout(() => done(false), 400);
        w.onerror = () => {
          clearTimeout(timeout);
          if (settled) failSharedWorker();
          else done(false);
        };
        port.onmessage = (ev) => {
          const msg = ev?.data;
          if (!msg || typeof msg !== 'object') return;
          if (msg.type === 'ping') {
            safeTry(() => port.postMessage({ type: 'pong', ts: msg.ts || Date.now() }));
            return;
          }
          if (msg.type === 'welcome') {
            clearTimeout(timeout);
            swBridge.ready = true;
            swBridge.failed = false;
            swBridge.failCount = 0;
            swBridge.retryAfter = 0;
            if (msg.status) swBridge.lastStatus = msg.status;
            done(true);
            return;
          }
          if (msg.type === 'fetch_result') {
            const pend = swBridge.pendingFetches.get(msg.reqId);
            if (pend) {
              swBridge.pendingFetches.delete(msg.reqId);
              pend.resolve(msg);
            }
            return;
          }
          if (msg.type === 'status') {
            swBridge.lastStatus = msg.mode || 'polling';
            for (const h of swBridge.streamHandlers) safeTry(() => h.onStatus?.(swBridge.lastStatus));
            return;
          }
          if (msg.type === 'event') {
            for (const h of swBridge.streamHandlers) safeTry(() => h.onEvent?.(msg.eventName, msg.payload || {}));
            return;
          }
          if (msg.type === 'auth_expired') {
            N.ui?.setAuthExpired?.(true);
          }
        };
        port.onmessageerror = () => {
          clearTimeout(timeout);
          if (settled) failSharedWorker();
          else done(false);
        };
        if (typeof port.start === 'function') port.start();
        port.postMessage({
          type: 'hello',
          clientId: swBridge.clientId,
          token: readAuthToken(),
          paused: isHostOccluded(),
          subscribe: false,
        });
      } catch (_) {
        done(false);
      }
    });
    return swBridge.connecting;
  }
  function workerFetchCached(url, clientEtag, headers, signal, timeoutMs) {
    if (!swBridge.ready || !swBridge.port) return Promise.resolve(null);
    const reqId = ++swBridge.reqSeq;
    return new Promise((resolve) => {
      let timer = null;
      const cleanup = () => {
        if (timer) clearTimeout(timer);
        timer = null;
        signal?.removeEventListener?.('abort', onAbort);
      };
      const finish = (val) => {
        swBridge.pendingFetches.delete(reqId);
        cleanup();
        resolve(val);
      };
      const onAbort = () => finish({ _aborted: true });
      if (signal?.aborted) return finish({ _aborted: true });
      signal?.addEventListener?.('abort', onAbort, { once: true });
      if (timeoutMs > 0) timer = setTimeout(() => finish(null), timeoutMs);
      swBridge.pendingFetches.set(reqId, { resolve: finish });
      try {
        swBridge.port.postMessage({
          type: 'fetch', reqId, url, clientEtag: clientEtag || '',
          token: readAuthToken(), etag: true, headers: headers || undefined,
        });
      } catch (_) {
        failSharedWorker();
        finish(null);
      }
    });
  }
  if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
    const byeWorker = () => {
      if (swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'bye' }));
    };
    window.addEventListener('pagehide', byeWorker);
    window.addEventListener('beforeunload', byeWorker);
  }
  const etagCacheState = { map: etagCache, bytes: 0 };
  const detailCacheState = { map: detailCache, bytes: 0 };
  function byteLruDelete(state, key) {
    const prev = state.map.get(key);
    if (!prev) return false;
    state.bytes = Math.max(0, state.bytes - (prev.bytes || 0));
    return state.map.delete(key);
  }
  function byteLruClear(state) {
    state.map.clear();
    state.bytes = 0;
  }
  function byteLruSet(state, key, entry, maxEntries, maxBytes) {
    if (!key || !entry) return entry;
    byteLruDelete(state, key);
    const bytes = Number(entry.bytes || 0);
    if (bytes > maxBytes) return entry;
    state.map.set(key, entry);
    state.bytes += bytes;
    while (state.map.size > maxEntries || (state.bytes > maxBytes && state.map.size > 0)) {
      const oldestKey = state.map.keys().next().value;
      if (oldestKey === undefined) break;
      byteLruDelete(state, oldestKey);
    }
    return entry;
  }
  const etagCacheDelete = (key) => byteLruDelete(etagCacheState, key);
  const etagCacheSet = (key, entry) => byteLruSet(
    etagCacheState, key, entry, ETAG_CACHE_MAX,
    (swBridge.ready && !swBridge.failed) ? ETAG_CACHE_WORKER_MAX_BYTES : ETAG_CACHE_MAX_BYTES
  );
  const detailCacheDelete = (key) => byteLruDelete(detailCacheState, key);
  const detailCacheClear = () => byteLruClear(detailCacheState);
  const detailCacheSet = (key, entry) => byteLruSet(detailCacheState, key, entry, DETAIL_CACHE_MAX, DETAIL_CACHE_MAX_BYTES);
  function lruMapGet(cacheMap, key) {
    if (!(cacheMap instanceof Map) || !key) return null;
    const entry = cacheMap.get(key);
    if (!entry) return null;
    if (typeof cacheMap.touch === 'function') {
      cacheMap.touch(key);
    } else {
      cacheMap.delete(key);
      cacheMap.set(key, entry);
    }
    return entry;
  }
  function lruMapSet(cacheMap, key, entry, maxEntries) {
    if (!(cacheMap instanceof Map) || !key) return entry;
    cacheMap.delete(key);
    cacheMap.set(key, entry);
    while (cacheMap.size > maxEntries) cacheMap.delete(cacheMap.keys().next().value);
    return entry;
  }
  function readRespHeader(headers, name) {
    if (!headers) return '';
    if (typeof headers.get === 'function') {
      return String(headers.get(name) || headers.get(name.toLowerCase()) || '');
    }
    const lo = name.toLowerCase();
    for (const k of Object.keys(headers)) {
      if (k.toLowerCase() === lo) return String(headers[k] || '');
    }
    return '';
  }
  function getKnownSwarmBoardSeq(sid) {
    let seq = swarmBoardSeqs.has(sid) ? swarmBoardSeqs.get(sid) : -1;
    const st = N.store?.getState?.();
    if (st) {
      const act = st.active?.swarm?.swarm_id === sid ? st.active.swarm : st.active?.byId?.[sid];
      if (act && act.board_seq !== undefined) seq = Math.max(seq, Number(act.board_seq || 0));
      const sum = st.swarms?.summaryById?.[sid];
      if (sum && sum.board_seq !== undefined) seq = Math.max(seq, Number(sum.board_seq || 0));
    } else if (N.state?.activeSwarm?.swarm_id === sid && N.state.activeSwarm.board_seq !== undefined) {
      seq = Math.max(seq, Number(N.state.activeSwarm.board_seq || 0));
    }
    return seq;
  }
  function invalidateDetailCacheForSwarm(sid, newBoardSeq) {
    const tSid = clampStr(sid, 128);
    if (!tSid) return;
    const hasSeq = newBoardSeq !== undefined && newBoardSeq !== null && Number.isFinite(Number(newBoardSeq));
    const nSeq = hasSeq ? BigInt(Math.trunc(Number(newBoardSeq))) : 0n;
    for (const [k, entry] of Array.from(detailCache.entries())) {
      const eSid = clampStr(entry?.swarmId, 128);
      const eSeq = BigInt(Math.trunc(Number(entry?.boardSeq || 0)));
      if (entry && P.should_invalidate_detail_entry(eSid, tSid, hasSeq, eSeq, nSeq)) {
        detailCacheDelete(k);
      }
    }
  }
  function noteSwarmBoardSeq(sid, nextSeq) {
    if (!sid || nextSeq === undefined || nextSeq === null) return;
    const num = Number(nextSeq);
    if (!Number.isFinite(num)) return;
    const prev = swarmBoardSeqs.get(sid);
    if (prev !== undefined && num > prev) {
      invalidateDetailCacheForSwarm(sid, num);
    }
    if (prev === undefined || num > prev) {
      lruMapSet(swarmBoardSeqs, sid, num, 256);
    }
  }

  function finalizeApiJson(urlKey, useEtag, ok, status, data, respEtag, estBytes) {
    if (!ok) {
      const authExp = P.is_auth_expired_status(status | 0);
      const msg = authExp
        ? 'Sidecar session credentials expired.' : N.fmt.redactPaths(data?.error || `Request failed (${status})`);
      if (authExp) N.ui?.setAuthExpired?.(true);
      throw Object.assign(new Error(msg), { status });
    }
    N.ui?.setAuthExpired?.(false);
    authOkEpoch += 1;
    setApproxBytes(data, estBytes);
    if (data?.swarm && typeof data.swarm === 'object') setApproxBytes(data.swarm, estBytes);
    if (useEtag) {
      if (respEtag) etagCacheSet(urlKey, { etag: respEtag, data, bytes: estBytes });
      else etagCacheDelete(urlKey);
    }
    if (data?.swarm?.swarm_id && data.swarm.board_seq !== undefined) {
      noteSwarmBoardSeq(data.swarm.swarm_id, data.swarm.board_seq);
    }
    return data;
  }

  async function api(path, opts = {}) {
    const isHigh = opts.priority === 'high' || String(opts.method || 'GET').toUpperCase() !== 'GET';
    const hasOptTimeout = opts.timeoutMs !== undefined;
    const optTimeoutNum = hasOptTimeout ? Number(opts.timeoutMs) : 0;
    const timeoutMs = P.resolve_api_timeout_ms(hasOptTimeout, Number.isFinite(optTimeoutNum) ? optTimeoutNum : 0, 15000);
    const { priority: _p, timeoutMs: _t, signal: callerSignal, etag: useEtagOpt, ...forwardOpts } = opts;
    const isGet = String(opts.method || 'GET').toUpperCase() === 'GET';
    const useEtag = Boolean(useEtagOpt) && isGet;
    const urlKey = String(path || '');
    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        const cachedEntry = useEtag ? lruMapGet(etagCache, urlKey) : null;
        const hasExplicitInm = Boolean(forwardOpts.headers && readRespHeader(forwardOpts.headers, 'If-None-Match'));
        const hasHeadPrefetch = !cachedEntry && Boolean(window.sidecar?.hasPendingPrefetch?.(urlKey));
        if (P.should_use_etag_worker(useEtag, isGet, hasExplicitInm, hasHeadPrefetch, urlKey.startsWith('/'), canUseSharedWorker(), Boolean(forwardOpts.body))) {
          const workerOk = swBridge.ready || await ensureSharedWorker();
          if (workerOk && swBridge.ready) {
            const wRes = await workerFetchCached(urlKey, cachedEntry?.etag || '', forwardOpts.headers, signal, timeoutMs);
            if (wRes?._aborted) throw abortErr();
            if (wRes && wRes.status > 0) {
              if (wRes.status === 304) {
                if (wRes.sameAsClient) {
                  N.ui?.setAuthExpired?.(false);
                  authOkEpoch += 1;
                  if (cachedEntry) {
                    if (wRes.etag && wRes.etag !== cachedEntry.etag) cachedEntry.etag = wRes.etag;
                    return { _notModified: true, data: cachedEntry.data };
                  }
                  return { _notModified: true, data: null };
                }
                if (wRes.data !== undefined && wRes.data !== null) {
                  const estBytes = Number(wRes.bytes || 0) || estimatePayloadBytes(wRes.data, null);
                  return finalizeApiJson(urlKey, useEtag, true, 200, wRes.data, wRes.etag, estBytes);
                }
                N.ui?.setAuthExpired?.(false);
                authOkEpoch += 1;
                return { _notModified: true, data: (wRes.etag && cachedEntry?.etag === wRes.etag) ? cachedEntry.data : null };
              }
              const data = (wRes.data && typeof wRes.data === 'object')
                ? wRes.data
                : (wRes.error ? { error: wRes.error } : {});
              if (wRes.error && !data.error) data.error = wRes.error;
              const estBytes = Number(wRes.bytes || 0) || estimatePayloadBytes(data, null);
              return finalizeApiJson(urlKey, useEtag, Boolean(wRes.ok), wRes.status, data, wRes.etag, estBytes);
            }
          }
        }
        let fetchOpts = forwardOpts;
        if (cachedEntry?.etag) {
          const headers = forwardOpts.headers ? { ...forwardOpts.headers } : {};
          if (!headers['If-None-Match'] && !headers['if-none-match']) {
            headers['If-None-Match'] = cachedEntry.etag;
          }
          fetchOpts = { ...forwardOpts, headers };
        }
        const resp = await rawFetch(path, { ...fetchOpts, ...(signal ? { signal } : {}) });
        if (useEtag && resp.status === 304) {
          N.ui?.setAuthExpired?.(false);
          authOkEpoch += 1;
          if (cachedEntry) {
            const respEtag = readRespHeader(resp.headers, 'ETag');
            if (respEtag && respEtag !== cachedEntry.etag) cachedEntry.etag = respEtag;
            return { _notModified: true, data: cachedEntry.data };
          }
          return { _notModified: true, data: null };
        }
        const data = await resp.json().catch(() => ({}));
        const estBytes = estimatePayloadBytes(data, resp.headers);
        return finalizeApiJson(urlKey, useEtag, resp.ok, resp.status, data, readRespHeader(resp.headers, 'ETag'), estBytes);
      } catch (err) {
        if (timedOut() && !callerSignal?.aborted) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        throw err;
      } finally { cleanup(); }
    };
    return isHigh ? exec() : scheduleBg(exec, callerSignal);
  }
  async function fetchBinary(path, opts = {}) {
    const method = String(opts.method || 'GET').toUpperCase();
    const isHigh = opts.priority === 'high' || method !== 'GET';
    const hasOptTimeout = opts.timeoutMs !== undefined;
    const optTimeoutNum = hasOptTimeout ? Number(opts.timeoutMs) : 0;
    const timeoutMs = P.resolve_api_timeout_ms(hasOptTimeout, Number.isFinite(optTimeoutNum) ? optTimeoutNum : 0, 15000);
    const { priority: _p, timeoutMs: _t, signal: callerSignal, ...forwardOpts } = opts;
    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        if (callerSignal?.aborted) throw abortErr();
        const sendOpts = signal
          ? { ...forwardOpts, signal }
          : (timeoutMs > 0 ? { ...forwardOpts, timeoutMs } : forwardOpts);
        const resp = await rawFetch(path, sendOpts);
        if (callerSignal?.aborted) throw abortErr();
        const ctRaw = readRespHeader(resp.headers, 'content-type');
        const contentType = String(ctRaw || '').split(';')[0].trim().toLowerCase();
        if (!resp.ok) {
          let errData = null;
          let errMsg = '';
          const clone = typeof resp.clone === 'function' ? resp.clone() : null;
          if (contentType.includes('json')) {
            errData = await resp.json().catch(() => null);
            errMsg = errData?.error || '';
          } else {
            const txtSrc = clone && typeof clone.text === 'function' ? clone : resp;
            if (typeof txtSrc.text === 'function') {
              const rawTxt = String(await txtSrc.text().catch(() => '') || '').trim();
              if (rawTxt.startsWith('{')) {
                try { errData = JSON.parse(rawTxt); } catch (_) {}
              }
              errMsg = errData?.error || rawTxt;
            } else if (typeof resp.json === 'function') {
              errData = await resp.json().catch(() => null);
              errMsg = errData?.error || '';
            }
          }
          const authExp = P.is_auth_expired_status(resp.status | 0);
          const msg = authExp
            ? 'Sidecar session credentials expired.'
            : N.fmt.redactPaths(errMsg || `Request failed (${resp.status})`);
          if (authExp) N.ui?.setAuthExpired?.(true);
          throw Object.assign(new Error(msg), { status: resp.status, data: errData });
        }
        N.ui?.setAuthExpired?.(false);
        authOkEpoch += 1;
        if (contentType === 'application/octet-stream' || contentType.includes('octet-stream')) {
          let buffer = typeof resp.arrayBuffer === 'function' ? await resp.arrayBuffer() : null;
          if (callerSignal?.aborted) throw abortErr();
          if (buffer && ArrayBuffer.isView(buffer)) {
            buffer = buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength);
          }
          return { ok: true, contentType: contentType || 'application/octet-stream', buffer };
        }
        const data = resp.status === 204 ? null : await resp.json();
        if (callerSignal?.aborted) throw abortErr();
        return { ok: true, contentType: contentType || 'application/json', data };
      } catch (err) {
        if (callerSignal?.aborted) throw abortErr();
        if (timedOut()) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        if (err?.name === 'AbortError') throw abortErr();
        throw err;
      } finally {
        cleanup();
      }
    };
    return isHigh ? exec() : scheduleBg(exec, callerSignal);
  }
  async function fetchSwarmDetailItem(kind, swarmId, itemName, opts = {}) {
    const sid = String(swarmId || '').trim();
    const name = String(itemName || '').trim();
    if (!sid || !name) return null;
    const curSeq = opts?.boardSeq !== undefined && opts.boardSeq !== null
      ? Number(opts.boardSeq)
      : getKnownSwarmBoardSeq(sid);
    if (Number.isFinite(curSeq) && curSeq >= 0) noteSwarmBoardSeq(sid, curSeq);
    const effectiveSeq = Number.isFinite(curSeq) && curSeq >= 0 ? curSeq : -1;
    const cacheKey = `${kind}\0${sid}\0${name}`;
    if (!opts?.force) {
      const cached = lruMapGet(detailCache, cacheKey);
      if (cached) {
        if (effectiveSeq > cached.boardSeq) {
          invalidateDetailCacheForSwarm(sid, effectiveSeq);
        } else {
          return cached.value;
        }
      }
    }
    const flightKey = `${cacheKey}\0${effectiveSeq}`;
    if (!opts?.signal && !opts?.force && detailInFlight.has(flightKey)) {
      return detailInFlight.get(flightKey);
    }
    const seg = kind === 'task' ? 'tasks' : (kind === 'accord' ? 'accords' : 'members');
    const url = `/api/swarms/${encodeURIComponent(sid)}/${seg}/${encodeURIComponent(name)}`;
    const reqPromise = (async () => {
      try {
        const resp = await (N.api?.fetch || api)(url, {
          priority: 'high',
          ...(opts?.etag ? { etag: true } : {}),
          ...(opts?.signal ? { signal: opts.signal } : {}),
        });
        const payload = resp && resp._notModified ? resp.data : resp;
        const item = payload && typeof payload === 'object' ? (payload[kind] ?? null) : null;
        if (item && typeof item === 'object') {
          const curKnown = getKnownSwarmBoardSeq(sid);
          if (curKnown <= effectiveSeq) {
            const bytes = getApproxBytes(item) || estimateObjectBytes(item);
            setApproxBytes(item, bytes);
            detailCacheSet(cacheKey, { swarmId: sid, boardSeq: effectiveSeq, value: item, bytes });
          }
          return item;
        }
        return null;
      } catch (_) {
        return null;
      } finally {
        if (detailInFlight.get(flightKey) === reqPromise) detailInFlight.delete(flightKey);
      }
    })();
    if (!opts?.signal && !opts?.force) detailInFlight.set(flightKey, reqPromise);
    return reqPromise;
  }
  const fetchSwarmTaskDetail = (swarmId, taskName, opts = {}) => fetchSwarmDetailItem('task', swarmId, taskName, opts);
  const fetchSwarmMemberDetail = (swarmId, memberName, opts = {}) => fetchSwarmDetailItem('member', swarmId, memberName, opts);
  const getSwarmAccordDetail = (swarmId, gateId, opts = {}) => fetchSwarmDetailItem('accord', swarmId, gateId, opts);
  function getSwarmDetails(swarmId, opts = {}) {
    const sid = String(swarmId || '').trim();
    if (!sid) return Promise.resolve(null);
    return (N.api?.fetch || api)(`/api/swarms/${encodeURIComponent(sid)}/details`, {
      priority: 'high',
      etag: opts?.etag !== undefined ? Boolean(opts.etag) : true,
      ...(opts?.signal ? { signal: opts.signal } : {}),
    }).then((resp) => (resp && resp._notModified ? resp.data : resp));
  }
  async function getProofItemRaw(swarmId, idx, item, opts = {}) {
    const sid = String(swarmId || '').trim();
    if (!sid) return '';
    const body = {
      raw: true,
      item_index: Number(idx),
      item_key: String(item?.id || item?.task_name || item?.gate_id || item?.name || ''),
    };
    if (opts?.recursive) body.recursive = true;
    const resp = await (N.api?.fetch || api)(`/api/swarms/${encodeURIComponent(sid)}/verify`, {
      method: 'POST',
      priority: 'high',
      body: JSON.stringify(body),
      ...(opts?.signal ? { signal: opts.signal } : {}),
    });
    if (!resp || typeof resp !== 'object') return '';
    if (typeof resp.export_json === 'string' && resp.export_json) return resp.export_json;
    if (typeof resp.item?.export_json === 'string' && resp.item.export_json) return resp.item.export_json;
    if (Array.isArray(resp.items)) {
      const match = resp.items[Number(idx)] || resp.items.find((it) => it && typeof it.export_json === 'string' && it.export_json);
      if (match?.export_json) return match.export_json;
    }
    return '';
  }
  function trimCaches() {
    byteLruClear(etagCacheState);
    detailCacheClear();
    if (isHostOccluded()) closeUsageChannel();
    if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'clear_cache' }));
  }
  const postJson = (path, body = {}) => (N.api?.fetch || api)(path, { method: 'POST', body: JSON.stringify(body) });
  let cachedDriver = null;
  let driverPromise = null;
  function isSidecarHosted() {
    const sc = window.sidecar;
    if (!sc) return false;
    if (sc.isHosted === false) return false;
    if (cachedDriver?.capabilities?.supports_aux_pane === false) return false;
    return typeof sc.isHosted === 'boolean' ? sc.isHosted : true;
  }
  async function getDriver(opts = {}) {
    const force = Boolean(opts && opts.force);
    if (!force && cachedDriver) return cachedDriver;
    if (!force && driverPromise) return driverPromise;
    driverPromise = (N.api?.fetch || api)('/api/driver', { priority: 'high', signal: opts?.signal })
      .then((d) => {
        if (d && typeof d === 'object') cachedDriver = d;
        return d;
      })
      .finally(() => { driverPromise = null; });
    return driverPromise;
  }
  function getTranscript(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return Promise.reject(new Error('conversationId is required'));
    const limit = opts?.limit !== undefined && opts?.limit !== null && opts?.limit !== '' ? opts.limit : 200;
    const qsStr = buildQS([['limit', limit]]);
    return (N.api?.fetch || api)(`/api/transcripts/${encodeURIComponent(clean)}${qsStr}`, {
      priority: 'high',
      etag: opts?.etag !== undefined ? Boolean(opts.etag) : true,
      signal: opts?.signal,
    });
  }

  const TX_STYLE_ID = 'nectere-transcript-viewer-styles';
  const TX_DIALOG_ID = 'nectere-transcript-dialog';
  const txState = {
    convId: '',
    reqSeq: 0,
    ac: null,
    pollTimer: null,
    autoRefresh: true,
    loading: false,
    error: '',
    data: null,
    driver: null,
  };

  function ensureTranscriptViewerStyles() {
    if (typeof document === 'undefined' || !document.head || typeof document.createElement !== 'function') return;
    if (document.getElementById(TX_STYLE_ID)) return;
    const style = document.createElement('style');
    style.id = TX_STYLE_ID;
    style.textContent = [
      '.tx-dialog { width: min(840px, 94vw); max-height: 86vh; padding: 0; border: 1px solid var(--line-card, #30363d); background: var(--surface-card, #161b22); color: var(--ink-fg, #e6edf3); }',
      '.tx-shell { display: flex; flex-direction: column; max-height: 86vh; min-height: 260px; }',
      '.tx-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; padding: 14px 16px; border-bottom: 1px solid var(--line, #30363d); background: var(--surface-secondary, #1c2128); }',
      '.tx-head-main { min-width: 0; flex: 1 1 auto; display: flex; flex-direction: column; gap: 4px; }',
      '.tx-title-row { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; min-width: 0; }',
      '.tx-title { margin: 0; font-size: var(--text-lg, 15px); font-weight: 650; color: var(--ink-fg, #e6edf3); word-break: break-word; }',
      '.tx-sub { font-size: var(--text-xs, 12px); color: var(--ink-muted, #8b949e); display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }',
      '.tx-actions { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; flex-shrink: 0; }',
      '.tx-body { flex: 1 1 auto; overflow-y: auto; padding: 14px 16px; display: flex; flex-direction: column; gap: 10px; background: var(--surface-content, #0d1117); }',
      '.tx-item { border: 1px solid var(--line-card, #30363d); border-left: 3px solid var(--accent-primary, #58a6ff); border-radius: var(--radius-sm, 6px); padding: 10px 12px; background: var(--surface-card, #161b22); display: flex; flex-direction: column; gap: 6px; }',
      '.tx-item.role-user { border-left-color: var(--info-fg, #58a6ff); }',
      '.tx-item.role-assistant { border-left-color: var(--ok-hue, #3fb950); }',
      '.tx-item.role-tool { border-left-color: var(--warn-hue, #d29922); }',
      '.tx-item.role-system { border-left-color: var(--err-hue, #f85149); }',
      '.tx-item-head { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 6px; font-size: var(--text-xs, 12px); color: var(--ink-secondary, #adbac7); }',
      '.tx-item-tags { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; }',
      '.tx-item-text { margin: 0; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: var(--text-xs, 12px); line-height: 1.5; white-space: pre-wrap; word-break: break-word; color: var(--ink-fg, #e6edf3); }',
      '.tx-empty { padding: 24px 12px; text-align: center; font-size: var(--text-sm, 13px); color: var(--ink-muted, #8b949e); }',
      '.tx-err { padding: 10px 12px; border-radius: var(--radius-sm, 6px); border-left: 3px solid var(--err-hue, #f85149); background: var(--err-tint, rgba(248, 81, 73, 0.12)); color: var(--err-fg, #ffa198); font-size: var(--text-xs, 12px); display: flex; align-items: center; justify-content: space-between; gap: 8px; }',
    ].join('\n');
    document.head.appendChild(style);
  }

  function stopTranscriptPolling() {
    if (txState.pollTimer) {
      clearInterval(txState.pollTimer);
      txState.pollTimer = null;
    }
    if (txState.ac) {
      try { txState.ac.abort(); } catch (_) {}
      txState.ac = null;
    }
  }

  function isTranscriptDialogOpen(dlg) {
    return Boolean(dlg && (dlg.open || (typeof dlg.getAttribute === 'function' && dlg.getAttribute('open') !== null)));
  }

  let closingTxDialog = false;
  function closeTranscriptViewer() {
    if (closingTxDialog) return;
    closingTxDialog = true;
    try {
      txState.reqSeq += 1;
      stopTranscriptPolling();
      txState.loading = false;
      txState.data = null;
      txState.error = '';
      const bodyEl = typeof document !== 'undefined' ? document.getElementById('tx-viewer-body') : null;
      if (bodyEl) bodyEl.innerHTML = '';
      const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
      if (dlg) {
        if (dlg.open && typeof dlg.close === 'function') dlg.close();
        else if (typeof dlg.removeAttribute === 'function') dlg.removeAttribute('open');
      }
    } finally {
      closingTxDialog = false;
    }
  }

  function copyTranscriptText() {
    const data = txState.data;
    if (!data) return;
    const header = `${data.title || data.conversation_id} (${data.driver || 'driver'} · ${data.status || 'unknown'})`;
    const body = (Array.isArray(data.items) ? data.items : []).map((it) => {
      const label = [it.role || 'event', it.kind, it.tool_name, it.status].filter(Boolean).join(' · ');
      return `[${label}]${it.timestamp ? ` (${it.timestamp})` : ''}\n${it.text || ''}`;
    }).join('\n\n');
    const full = `${header}\n${'='.repeat(Math.min(header.length, 60))}\n\n${body || '(no transcript items)'}`;
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      Promise.resolve(navigator.clipboard.writeText(full)).then(
        () => N.ui?.showToast?.('Transcript copied to clipboard.', { variant: 'ok', durationMs: 2200 }),
        () => N.ui?.showToast?.('Could not copy transcript to clipboard.', { variant: 'warn' })
      );
    } else {
      N.ui?.showToast?.('Clipboard unavailable in this browser context.', { variant: 'warn' });
    }
  }

  function renderTranscriptViewer() {
    const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
    if (!dlg) return;
    const tr = txState.data;
    const safeFmt = N.fmt || {};
    const safeEsc = typeof safeFmt.esc === 'function' ? safeFmt.esc : (s) => String(s || '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const safeRedact = typeof safeFmt.redactPaths === 'function' ? safeFmt.redactPaths : (s) => String(s || '');
    const escClean = (v) => safeEsc(safeRedact(v));

    const titleEl = document.getElementById('tx-viewer-title');
    const pillsEl = document.getElementById('tx-viewer-pills');
    const subEl = document.getElementById('tx-viewer-sub');
    const bodyEl = document.getElementById('tx-viewer-body');
    const autoBtn = document.getElementById('btn-tx-autorefresh');
    const copyBtn = document.getElementById('btn-tx-copy');

    const convId = tr?.conversation_id || txState.convId;
    const driver = txState.driver;
    const driverName = tr?.driver && tr.driver !== driver?.name
      ? tr.driver
      : driver?.display_name || driver?.name || 'driver';
    const titleText = tr?.title ? safeRedact(tr.title) : safeRedact(convId);
    if (titleEl) {
      titleEl.textContent = titleText || 'Conversation Transcript';
      titleEl.title = convId || '';
    }
    if (pillsEl) {
      const pills = [pill('pill-info', driverName)];
      if (tr?.status) pills.push(pill('', tr.status));
      pillsEl.innerHTML = pills.join('');
    }
    if (subEl) {
      const items = Array.isArray(tr?.items) ? tr.items : [];
      const parts = [
        `<span class="mono">${escClean(convId)}</span>`,
        `<span class="tnum">${items.length} item${items.length === 1 ? '' : 's'}</span>`,
      ];
      if (tr?.updated_at && typeof safeFmt.formatShortTime === 'function') {
        parts.push(`<span class="tnum">Updated ${safeEsc(safeFmt.formatShortTime(tr.updated_at))}</span>`);
      }
      subEl.innerHTML = parts.join('');
    }
    if (autoBtn) {
      autoBtn.setAttribute('aria-pressed', String(txState.autoRefresh));
      autoBtn.classList.toggle('active', txState.autoRefresh);
      autoBtn.textContent = txState.autoRefresh ? 'Auto: On' : 'Auto: Off';
    }
    if (copyBtn) copyBtn.disabled = !tr;
    if (!bodyEl) return;

    const errBanner = txState.error
      ? `<div class="tx-err" role="alert"><span>${escClean(txState.error)}</span>${btnHtml('btn-secondary btn-sm', 'id="btn-tx-retry"', 'Retry')}</div>`
      : '';
    if (txState.loading && !tr) {
      bodyEl.innerHTML = `${errBanner}<div class="tx-empty">Loading transcript…</div>`;
    } else {
      const items = Array.isArray(tr?.items) ? tr.items : [];
      if (!items.length) {
        bodyEl.innerHTML = `${errBanner}<div class="tx-empty">No transcript items recorded yet${tr?.status ? ` (${escClean(tr.status)})` : ''}.</div>`;
      } else {
        const prevAtBottom = (bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight) < 48;
        bodyEl.innerHTML = errBanner + items.map((it) => {
          const role = String(it?.role || 'system').toLowerCase();
          const roleCls = (role === 'user' || role === 'assistant' || role === 'tool' || role === 'system')
            ? `role-${role}` : 'role-system';
          const tags = [
            pill('', it?.role || 'event'),
            it?.kind ? pill('', it.kind) : '',
            it?.tool_name ? pill('pill-warn', it.tool_name) : '',
            it?.status ? pill('', it.status) : '',
          ].filter(Boolean).join('');
          const tsRaw = it?.timestamp || '';
          const tsLabel = tsRaw && typeof safeFmt.formatShortTime === 'function' ? safeFmt.formatShortTime(tsRaw) : tsRaw;
          const tsHtml = tsLabel ? `<span class="tnum" title="${safeEsc(tsRaw)}">${safeEsc(tsLabel)}</span>` : '';
          const txt = String(it?.text || '').trim();
          const bodyHtml = txt ? `<pre class="tx-item-text">${escClean(txt)}</pre>` : '';
          return `<article class="tx-item ${roleCls}"><div class="tx-item-head"><div class="tx-item-tags">${tags}</div>${tsHtml}</div>${bodyHtml}</article>`;
        }).join('');
        if (prevAtBottom) bodyEl.scrollTop = bodyEl.scrollHeight;
      }
    }
    document.getElementById('btn-tx-retry')?.addEventListener('click', () => loadTranscriptIntoViewer(txState.convId, { manual: true }));
  }

  async function loadTranscriptIntoViewer(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return;
    if (txState.ac) {
      try { txState.ac.abort(); } catch (_) {}
    }
    const ac = typeof AbortController !== 'undefined' ? new AbortController() : null;
    txState.ac = ac;
    const reqSeq = ++txState.reqSeq;
    const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
    if (!isTranscriptDialogOpen(dlg)) return;
    if (!txState.data || txState.data.conversation_id !== clean || opts.manual) {
      txState.loading = true;
      txState.error = '';
      renderTranscriptViewer();
    }
    let unchanged304 = false;
    try {
      const [tr, drv] = await Promise.all([
        getTranscript(clean, { signal: ac?.signal }),
        txState.driver ? Promise.resolve(txState.driver) : getDriver({ signal: ac?.signal }).catch(() => null),
      ]);
      if (reqSeq !== txState.reqSeq || !isTranscriptDialogOpen(dlg)) return;
      const rawTr = tr && tr._notModified ? tr.data : tr;
      if (tr && tr._notModified && txState.data && rawTr === txState.data && !txState.error) {
        unchanged304 = true;
      } else {
        txState.data = rawTr || { conversation_id: clean, items: [] };
      }
      if (drv) txState.driver = drv;
      txState.error = '';
    } catch (err) {
      if (err?.name === 'AbortError' || reqSeq !== txState.reqSeq || !isTranscriptDialogOpen(dlg)) return;
      txState.error = err?.message || 'Failed to load conversation transcript.';
    } finally {
      if (reqSeq === txState.reqSeq) {
        txState.loading = false;
        if (txState.ac === ac) txState.ac = null;
        if (isTranscriptDialogOpen(dlg) && !unchanged304) renderTranscriptViewer();
      }
    }
  }

  function ensureTranscriptDialog() {
    if (typeof document === 'undefined' || !document.body || typeof document.createElement !== 'function') return null;
    ensureTranscriptViewerStyles();
    let dlg = document.getElementById(TX_DIALOG_ID);
    if (dlg) return dlg;
    dlg = document.createElement('dialog');
    dlg.id = TX_DIALOG_ID;
    dlg.className = 'modal-dialog tx-dialog';
    dlg.setAttribute('aria-labelledby', 'tx-viewer-title');
    dlg.innerHTML = [
      '<div class="tx-shell">',
      '  <header class="tx-head">',
      '    <div class="tx-head-main">',
      '      <div class="tx-title-row"><h2 id="tx-viewer-title" class="tx-title">Transcript</h2><span id="tx-viewer-pills" class="tx-item-tags"></span></div>',
      '      <div id="tx-viewer-sub" class="tx-sub"></div>',
      '    </div>',
      '    <div class="tx-actions">',
      '      <button id="btn-tx-autorefresh" type="button" class="btn-secondary btn-sm active" aria-pressed="true">Auto: On</button>',
      '      <button id="btn-tx-refresh" type="button" class="btn-secondary btn-sm">Refresh</button>',
      '      <button id="btn-tx-copy" type="button" class="btn-secondary btn-sm">Copy</button>',
      '      <button id="btn-tx-close" type="button" class="btn-ghost btn-icon" aria-label="Close transcript viewer">✕</button>',
      '    </div>',
      '  </header>',
      '  <div id="tx-viewer-body" class="tx-body"></div>',
      '</div>',
    ].join('');
    document.body.appendChild(dlg);
    dlg.addEventListener('click', (e) => {
      if (e.target === dlg) closeTranscriptViewer();
    });
    dlg.addEventListener('cancel', (e) => {
      e.preventDefault();
      closeTranscriptViewer();
    });
    dlg.addEventListener('close', () => closeTranscriptViewer());
    document.getElementById('btn-tx-close')?.addEventListener('click', closeTranscriptViewer);
    document.getElementById('btn-tx-refresh')?.addEventListener('click', () => loadTranscriptIntoViewer(txState.convId, { manual: true }));
    document.getElementById('btn-tx-copy')?.addEventListener('click', copyTranscriptText);
    document.getElementById('btn-tx-autorefresh')?.addEventListener('click', () => {
      txState.autoRefresh = !txState.autoRefresh;
      renderTranscriptViewer();
    });
    return dlg;
  }

  function openTranscriptViewer(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return false;
    const dlg = ensureTranscriptDialog();
    if (!dlg) return false;
    stopTranscriptPolling();
    const sameConv = txState.convId === clean;
    txState.convId = clean;
    if (!sameConv) {
      txState.data = null;
      txState.error = '';
    }
    if (opts && typeof opts.autoRefresh === 'boolean') txState.autoRefresh = opts.autoRefresh;
    if (!isTranscriptDialogOpen(dlg)) {
      if (typeof dlg.showModal === 'function') dlg.showModal();
      else if (typeof dlg.setAttribute === 'function') dlg.setAttribute('open', 'open');
    }
    renderTranscriptViewer();
    void loadTranscriptIntoViewer(clean, { manual: true });
    txState.pollTimer = setInterval(() => {
      if (!isTranscriptDialogOpen(dlg)) return stopTranscriptPolling();
      const paused = Boolean(
        isHostOccluded() ||
        N.visibility?.isPaused?.() ||
        (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-ui-paused') === '1')
      );
      if (!txState.autoRefresh || paused || txState.loading) return;
      void loadTranscriptIntoViewer(txState.convId);
    }, 3000);
    return true;
  }

  function openConversation(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return;
    if (isSidecarHosted() && window.sidecar?.ui?.toggleConversation && !opts?.forceViewer) {
      return window.sidecar.ui.toggleConversation(clean, isAuxView ? { split: 'left' } : { split: 'right', replace: true });
    }
    if (openTranscriptViewer(clean, opts)) return;
    N.ui?.showToast('Open Nectere inside Antigravity or a browser to inspect conversations.', { variant: 'warn' });
  }
  function openWorkspaceFile(pathOrUri) {
    if (!pathOrUri) return false;
    const raw = String(pathOrUri).trim();
    const uri = raw.startsWith('file://') ? raw : `file://${raw}`;
    if (isSidecarHosted() && window.sidecar?.ui?.toggleAuxPane) {
      window.sidecar.ui.toggleAuxPane({ tabType: 'fileView', uri });
      return true;
    }
    let filePath = uri.replace(/^file:\/\//i, '');
    try { filePath = decodeURIComponent(filePath); } catch (_) {}
    filePath = filePath.replace(/\\/g, '/');
    if (/^\/[A-Za-z]:\//.test(filePath)) filePath = filePath.slice(1);
    const drv = String(cachedDriver?.name || cachedDriver?.capabilities?.model_profile || '').toLowerCase();
    const scheme = drv === 'cursor' ? 'cursor' : 'vscode';
    const deepUrl = `${scheme}://file/${encodeURI(filePath)}`;
    let opened = false;
    if (typeof window.open === 'function') {
      try {
        window.open(deepUrl, '_blank', 'noopener');
        opened = true;
      } catch (_) {}
    }
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      Promise.resolve(navigator.clipboard.writeText(filePath)).catch(() => {});
    }
    const label = scheme === 'cursor' ? 'Cursor' : 'VS Code';
    N.ui?.showToast?.(
      opened ? `Opening in ${label}: ${N.fmt.redactPaths(filePath)}` : `Copied path: ${N.fmt.redactPaths(filePath)}`,
      { variant: 'info', durationMs: 2800 }
    );
    return opened;
  }
  function resolveOwnedPathUri(relPath, workspaceUris) {
    const clean = String(relPath || '').trim();
    if (!clean || /[*?[\]{}]/.test(clean)) return '';
    if (clean.startsWith('file://')) return clean;
    if (clean.startsWith('/')) return `file://${clean}`;
    const base = workspaceUris?.[0] || N.store?.getState?.().workspace?.uris?.[0] || N.state?.workspaceUris?.[0] || '';
    if (!base) return '';
    const trimmed = base.replace(/\/+$/, '');
    return `${trimmed.startsWith('file://') ? trimmed : `file://${trimmed}`}/${clean.replace(/^\.\/+/, '')}`;
  }
  function copyTextWithToast(text, okMsg, warnMsg) {
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      return Promise.resolve(navigator.clipboard.writeText(text)).then(
        () => {
          N.ui?.showToast?.(okMsg, { variant: 'ok', durationMs: 2800 });
          return true;
        },
        () => {
          N.ui?.showToast?.(warnMsg, { variant: 'warn', durationMs: 3500 });
          return false;
        }
      );
    }
    N.ui?.showToast?.(warnMsg, { variant: 'warn', durationMs: 3500 });
    return Promise.resolve(false);
  }
  async function handoffToChat({ prompt, targetConvId = '', title = 'Nectere follow-up' }) {
    const cleanPrompt = String(prompt || '').trim();
    if (!cleanPrompt) return;
    if (!isSidecarHosted()) {
      return copyTextWithToast(
        cleanPrompt,
        'Copied prompt to clipboard — paste into your chat.',
        'Clipboard unavailable — copy the prompt manually.'
      );
    }
    const destConv = targetConvId || currentConvId();
    try {
      if (destConv) {
        if (window.sidecar?.agent?.sendMessage) await window.sidecar.agent.sendMessage(cleanPrompt, destConv);
        else await postJson('/_sidecar/send-message', { conversationId: destConv, message: cleanPrompt });
        openConversation(destConv);
        return N.ui?.showToast('Sent prompt to chat.', { variant: 'ok', durationMs: 2800 });
      }
      const created = window.sidecar?.agent?.startConversation
        ? await window.sidecar.agent.startConversation(cleanPrompt, title)
        : await postJson('/_sidecar/new-conversation', { message: cleanPrompt, title, workspaceUris: N.store?.getState?.().workspace?.uris || N.state?.workspaceUris || [] });
      const newId = created?.conversationId || created?.cascadeId || '';
      if (newId) openConversation(newId);
      N.ui?.showToast('Started conversation in chat.', { variant: 'ok', durationMs: 2800 });
    } catch (err) {
      if (isSidecarHosted() && window.sidecar?.ui?.addArtifactComment) {
        window.sidecar.ui.addArtifactComment({
          uri: 'sidecar://nectere/dag_runner/', comment: cleanPrompt, pageTitle: title, fallbackConversationId: destConv || undefined,
        });
        return N.ui?.showToast('Staged prompt as a note in your chat composer.', { variant: 'info', durationMs: 4000 });
      }
      return copyTextWithToast(
        cleanPrompt,
        'Copied prompt to clipboard — paste into your chat.',
        `Could not reach chat: ${N.fmt.redactPaths(err.message)}`
      );
    }
  }
  let lastTabTitle = '';
  function setTabTitle(title) {
    const next = title || 'Nectere';
    if (next === lastTabTitle) return;
    lastTabTitle = next;
    if (typeof document !== 'undefined') document.title = next;
    if (isSidecarHosted()) window.sidecar?.ui?.setTabTitle?.(next);
  }
  function requestCredentialRefresh() {
    if (isSidecarHosted() && window.sidecar?.auth?.requestCredentialRefresh) {
      window.sidecar.auth.requestCredentialRefresh();
      N.ui?.showToast('Requested credential refresh from Antigravity.', { variant: 'info', durationMs: 3500 });
    } else N.ui?.showToast('Reload the Nectere panel to refresh session credentials.', { variant: 'warn' });
  }
  const safeTry = (fn) => { try { fn(); } catch (_) {} };
  const safeDecode = (v) => { try { return decodeURIComponent(v); } catch (_) { return v; } };
  // Byte-for-byte mirror of Go internal/activeconv/workspace.go:NormalizeWorkspaceKey.
  function normalizeWorkspaceKey(raw) {
    let s = String(raw || '').trim();
    if (!s) return '';
    if (/^file:\/\//i.test(s)) {
      const rawPath = s.slice(7);
      try { s = new URL(s).pathname ? decodeURIComponent(new URL(s).pathname) : rawPath; }
      catch (_) { s = safeDecode(rawPath); }
      if (!String(s).trim()) return '';
    }
    s = s.replace(/\\/g, '/').replace(/\/+/g, '/');
    const [rooted, stack] = [s.startsWith('/'), []];
    for (const p of s.split('/')) {
      if (!p || p === '.') continue;
      if (p === '..') {
        if (stack.length && stack[stack.length - 1] !== '..') stack.pop();
        else if (!rooted) stack.push('..');
      } else stack.push(p);
    }
    s = (rooted ? '/' : '') + stack.join('/') || (rooted ? '/' : '.');
    return s !== '/' ? s.replace(/\/+$/, '') : s;
  }
  const genTabId = (p) => (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function')
    ? crypto.randomUUID() : `${p}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;

  function createEventStream({ onEvent, onStatus, getSwarmId, getStreamFilter, onReconnect }) {
    const tabId = genTabId('tab');
    const BC_MAX_KNOWN_SWARMS = 512;
    const normalizeFilter = (raw) => {
      if (!raw || raw.key === '*') return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const rawList = typeof raw === 'string'
        ? raw.split(',') : (Array.isArray(raw.swarmIds) ? raw.swarmIds : String(raw.swarmId || '').split(','));
      const ids = Array.from(new Set(rawList.map((v) => String(v || '').trim()).filter(Boolean))).sort();
      if (ids.length > 64) return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const rawWs = typeof raw === 'object' ? String(raw.ws ?? raw.rawWs ?? '').trim() : '';
      const ws = rawWs === '*' ? '*' : normalizeWorkspaceKey(rawWs);
      const runId = (raw && typeof raw === 'object' && raw.runId) ? String(raw.runId).trim() : '';
      if (!ids.length && !ws && !runId) return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const includeNew = Boolean(ids.length && typeof raw === 'object' && raw.includeNew);
      const query = [
        ids.length && `swarm_id=${ids.map(encodeURIComponent).join(',')}`,
        ws && `ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`,
        runId && `run_id=${runId === '*' ? '*' : encodeURIComponent(runId)}`,
        includeNew && 'include_new=1',
      ].filter(Boolean).join('&');
      return { query, key: query || '*', swarmIds: ids, ws, runId, includeNew };
    };
    const readInitFilter = () => normalizeFilter(typeof getStreamFilter === 'function' ? getStreamFilter() : getSwarmId?.());
    const initF = readInitFilter();
    const st = {
      filter: initF, desired: initF, leaderQuery: initF.query, bc: null, ac: null, reader: null, stopped: true, paused: false,
      retryMs: 1500, leader: false, lid: '', lTs: 0, myTs: 0, lastSeen: 0, gap: false, status: 'polling',
      usingWorker: false, authBlocked: false, authBlockedToken: '', authBlockedEpoch: 0,
    };
    const followers = new Map();
    const bcKnownSwarms = new Set();
    const timers = { retry: null, disc: null, takeover: null, hb: null, wd: null, filter: null };
    const isLive = () => !st.stopped && !st.paused && !isHostOccluded();
    const isHigher = (tA, iA, tB, iB) => (tA !== tB ? tA < tB : String(iA) < String(iB));
    const serializeFilter = (f) => ({
      swarmIds: f.swarmIds, ws: f.ws, runId: f.runId || '', includeNew: f.includeNew, key: f.key,
    });
    const postMsg = (msg) => safeTry(() => st.bc?.postMessage({ ...msg, from: tabId }));
    const postClaim = (type) => postMsg({ type, claimTs: st.myTs, mode: st.status, filterKey: st.filter.key, ts: Date.now() });
    const safeCancel = (r) => safeTry(() => r?.cancel?.()?.catch?.(() => {}));
    const clearLid = () => Object.assign(st, { lid: '', lTs: 0 });
    const activeFollowerCount = () => {
      if (!followers.size) return 0;
      const cutoff = Date.now() - 15000;
      for (const [fid, rec] of followers.entries()) {
        const ts = typeof rec === 'number' ? rec : (rec?.ts || 0);
        if (ts < cutoff) followers.delete(fid);
      }
      return followers.size;
    };
    const recordFollower = (from, filter) => {
      if (!from) return;
      const prev = followers.get(from);
      const nextFilter = filter !== undefined ? filter : (prev && typeof prev === 'object' ? prev.filter : null);
      followers.set(from, { ts: Date.now(), filter: nextFilter || null });
    };
    const computeLeaderQuery = () => {
      const filters = [st.filter];
      activeFollowerCount();
      for (const rec of followers.values()) {
        if (rec && typeof rec === 'object' && rec.filter) filters.push(normalizeFilter(rec.filter));
      }
      if (filters.length === 1) return st.filter.query || '';
      const idSet = new Set();
      const wsSet = new Set();
      const runSet = new Set();
      let includeNew = false;
      for (let i = 0; i < filters.length; i += 1) {
        const f = filters[i];
        if (!f || f.key === '*' || (!f.swarmIds.length && !f.ws && !f.runId)) return '';
        for (let j = 0; j < f.swarmIds.length; j += 1) idSet.add(f.swarmIds[j]);
        if (idSet.size > 64) return '';
        if (f.ws) wsSet.add(f.ws);
        if (f.runId) {
          for (const r of String(f.runId).split(',')) {
            const clean = r.trim();
            if (clean) runSet.add(clean);
          }
          if (runSet.size > 64) return '';
        }
        if (f.includeNew) includeNew = true;
      }
      const ids = Array.from(idSet).sort();
      const runs = Array.from(runSet).sort();
      let ws = '';
      if (wsSet.has('*') || wsSet.size > 1) ws = '*';
      else if (wsSet.size === 1) ws = Array.from(wsSet)[0];
      if (!ids.length && !ws && !runs.length) return '';
      return [
        ids.length && `swarm_id=${ids.map(encodeURIComponent).join(',')}`,
        ws && `ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`,
        runs.length && `run_id=${runs.includes('*') ? '*' : runs.map(encodeURIComponent).join(',')}`,
        ids.length && includeNew && 'include_new=1',
      ].filter(Boolean).join('&');
    };
    const bcMatchesEvent = (eventName, payload) => {
      if (eventName === 'prefs') return true;
      const f = st.filter;
      if (!f || f.key === '*') return true;
      if (eventName === 'run') {
        const rid = String(payload?.run_id || payload?.runId || '');
        if (!f.runId) return false;
        if (f.runId === '*') return true;
        return Boolean(rid && f.runId.split(',').includes(rid));
      }
      const sid = String(payload?.swarm_id || payload?.swarmId || '');
      if (eventName === 'blackboard') {
        return Boolean(sid && f.swarmIds.includes(sid));
      }
      if (!sid) return true;
      if (sid === '_workspace') return Boolean(f.ws || f.swarmIds.includes(sid));
      if (sid.startsWith('workspace:')) {
        if (f.ws === '*') return true;
        const targetWs = sid.slice(10);
        return Boolean((f.ws && targetWs === f.ws) || f.swarmIds.includes(sid));
      }
      if (f.swarmIds.includes(sid)) return true;
      if (f.includeNew) {
        if (bcKnownSwarms.has(sid)) return false;
        if (bcKnownSwarms.size >= BC_MAX_KNOWN_SWARMS) return false;
        bcKnownSwarms.add(sid);
        return true;
      }
      return Boolean(f.ws && f.ws === sid);
    };
    const clearT = (k) => {
      if (timers[k]) (k === 'hb' || k === 'wd' ? clearInterval : clearTimeout)(timers[k]);
      timers[k] = null;
    };
    const setLater = (k, ms, fn) => {
      clearT(k);
      timers[k] = setTimeout(() => { timers[k] = null; fn(); }, ms);
    };
    const flushGap = () => {
      if (!st.gap) return;
      st.gap = false;
      safeTry(() => onReconnect?.(st.filter));
    };
    const syncStatus = (mode, broadcast = false) => {
      st.status = mode;
      onStatus(mode);
      if (broadcast && st.leader && st.bc && activeFollowerCount() > 0) postMsg({ type: 'status', mode, ts: Date.now() });
      else if (mode === 'sse') flushGap();
    };
    const abortConn = () => {
      clearT('retry');
      safeCancel(st.reader);
      st.reader = null;
      const c = st.ac;
      st.ac = null;
      if (c) safeTry(() => c.abort());
    };
    const resignLeader = () => {
      const was = st.leader;
      const hadFollowers = was && activeFollowerCount() > 0;
      st.leader = false;
      followers.clear();
      clearLid();
      ['disc', 'takeover', 'hb', 'wd'].forEach(clearT);
      abortConn();
      if (hadFollowers && st.bc) postMsg({ type: 'resign', ts: Date.now() });
    };
    const scheduleTakeover = (minMs, jitterMs) => {
      if (!timers.takeover) setLater('takeover', minMs + Math.floor(Math.random() * jitterMs), () => {
        if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now());
      });
    };
    const scheduleReconnect = (overrideMs = null) => {
      if (st.stopped || st.paused || st.authBlocked || !st.leader || timers.retry) return;
      syncStatus('polling', true);
      const hasOverride = typeof overrideMs === 'number' && overrideMs >= 0;
      const delay = hasOverride ? overrideMs : st.retryMs;
      st.retryMs = hasOverride ? 1500 : Math.min(12000, Math.floor(st.retryMs * 1.6));
      setLater('retry', delay, () => { if (isLive() && st.leader && !st.authBlocked) connect(); });
    };
    const connect = async () => {
      if (!isLive() || !st.leader || st.ac) return;
      if (st.authBlocked) {
        if (readAuthToken() !== st.authBlockedToken || authOkEpoch !== st.authBlockedEpoch) {
          st.authBlocked = false;
        } else {
          return syncStatus('polling', true);
        }
      }
      if (typeof AbortController === 'undefined') return syncStatus('polling', true);
      const ac = st.ac = new AbortController();
      st.leaderQuery = computeLeaderQuery();
      let [localReader, customReconnectMs] = [null, null];
      try {
        const resp = await rawFetch(st.leaderQuery ? `/api/events?${st.leaderQuery}` : '/api/events', {
          method: 'GET', headers: { Accept: 'text/event-stream' }, signal: ac.signal,
        });
        if (!isLive() || !st.leader || st.ac !== ac) return;
        if (P.is_auth_expired_status(resp.status | 0)) {
          st.authBlocked = true;
          st.authBlockedToken = readAuthToken();
          st.authBlockedEpoch = authOkEpoch;
          N.ui?.setAuthExpired?.(true);
          syncStatus('polling', true);
          return;
        }
        const ct = String(resp.headers.get('content-type') || '').toLowerCase();
        if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) return;
        st.authBlocked = false;
        st.retryMs = 1500;
        syncStatus('sse', true);
        flushGap();
        localReader = st.reader = resp.body.getReader();
        const decoder = typeof TextDecoder === 'function' ? new TextDecoder() : null;
        let decodeStream = true;
        const decodeChunk = (v) => {
          if (typeof v === 'string') return v;
          if (!decoder) return String(v || '');
          if (!decodeStream) return decoder.decode(v);
          try { return decoder.decode(v, { stream: true }); }
          catch (_) { decodeStream = false; return decoder.decode(v); }
        };
        let [buf, breakStream] = ['', false];
        while (isLive() && st.leader && st.ac === ac && !breakStream) {
          const { value, done } = await localReader.read();
          if (done) break;
          buf += decodeChunk(value);
          if (buf.length > SSE_BUF_MAX) {
            const lastSep = buf.lastIndexOf('\n\n');
            buf = lastSep >= 0 ? buf.slice(lastSep + 2) : buf.slice(-65536);
          }
          const frames = buf.split(/\r?\n\r?\n/);
          buf = frames.pop() || '';
          for (const frame of frames) {
            if (!frame) continue;
            let eventName = 'message';
            const dataLines = [];
            for (const line of frame.split(/\r?\n/)) {
              if (!line || line.startsWith(':')) continue;
              if (line.startsWith('event:')) eventName = line.slice(6).trim();
              else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
            }
            if (!dataLines.length) continue;
            let payload = {};
            try {
              const parsed = JSON.parse(dataLines.join('\n'));
              if (parsed && typeof parsed === 'object') payload = parsed;
            } catch (_) {}
            if (eventName === 'evicted' || eventName === 'recycle') {
              customReconnectMs = eventName === 'evicted'
                ? 15000 + Math.floor(Math.random() * 5000) : 300 + Math.floor(Math.random() * 400);
              breakStream = true;
              safeCancel(localReader);
              break;
            }
            if (st.bc && st.leader && activeFollowerCount() > 0) {
              postMsg({ type: 'event', eventName, payload, filterKey: st.leaderQuery || '*' });
            }
            if (bcMatchesEvent(eventName, payload)) onEvent(eventName, payload);
          }
        }
      } catch (_) {
      } finally {
        const wasCurrent = st.ac === ac;
        if (st.reader === localReader) st.reader = null;
        safeCancel(localReader);
        if (wasCurrent) st.ac = null;
        if (wasCurrent && isLive() && st.leader && !st.authBlocked) scheduleReconnect(customReconnectMs);
      }
    };
    const becomeLeader = (claimTs) => {
      if (!isLive()) return;
      ['disc', 'takeover', 'wd'].forEach(clearT);
      Object.assign(st, { leader: true, lid: tabId, myTs: claimTs || Date.now(), lTs: claimTs || Date.now(), lastSeen: Date.now() });
      if (st.bc) {
        if (activeFollowerCount() > 0) postClaim('claim');
        timers.hb ||= setInterval(() => {
          if (isLive() && st.leader && st.bc && activeFollowerCount() > 0) postClaim('heartbeat');
        }, 4000);
      }
      connect();
    };
    const becomeFollower = (newLid, newTs, mode) => {
      ['disc', 'takeover', 'hb'].forEach(clearT);
      const wasLeader = st.leader;
      followers.clear();
      Object.assign(st, { leader: false, lid: newLid, lTs: newTs || 0, lastSeen: Date.now() });
      if (wasLeader) abortConn();
      if (mode) syncStatus(mode, false);
      if (st.bc && isLive()) postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
      if (!timers.wd && st.bc && !st.stopped && !st.paused) {
        timers.wd = setInterval(() => {
          if (!isLive() || st.leader || !st.bc) return;
          if ((Date.now() - st.lastSeen) <= 10500) {
            if (st.lid) postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
            return;
          }
          clearLid();
          scheduleTakeover(150, 250);
        }, 3500);
      }
    };
    const beginDiscovery = () => {
      if (!isLive()) return;
      if (!st.bc) return becomeLeader(Date.now());
      if (timers.disc) return;
      clearLid();
      st.lastSeen = Date.now();
      postMsg({ type: 'hello', filter: serializeFilter(st.filter), ts: Date.now() });
      setLater('disc', 30, () => { if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now()); });
    };
    const reconcileLeaderFilter = () => {
      if (!isLive() || !st.leader || st.authBlocked) return;
      const nextQ = computeLeaderQuery();
      if (nextQ !== st.leaderQuery) {
        st.leaderQuery = nextQ;
        st.retryMs = 1500;
        abortConn();
        connect();
      }
    };
    const onMsg = {
      hello: (msg) => {
        if (st.leader && !st.paused && !isHostOccluded()) {
          recordFollower(msg?.from, msg?.filter);
          postClaim('heartbeat');
          reconcileLeaderFilter();
        }
      },
      follower_hb: (msg) => {
        if (st.leader && msg?.from) {
          recordFollower(msg.from, msg?.filter);
          reconcileLeaderFilter();
        }
      },
      bye: (msg) => {
        if (msg?.from) {
          followers.delete(msg.from);
          reconcileLeaderFilter();
        }
      },
      claim: (msg) => {
        if (st.paused || isHostOccluded()) return;
        const ts = Number(msg.claimTs || msg.ts || 0);
        if (!st.leader || isHigher(ts, msg.from, st.myTs, tabId)) becomeFollower(msg.from, ts, msg.mode);
        else {
          recordFollower(msg?.from, msg?.filter);
          postClaim('claim');
        }
      },
      event: (msg) => {
        if (st.leader || st.paused || isHostOccluded()) return;
        st.lastSeen = Date.now();
        if (!msg?.eventName) return;
        const payload = msg.payload || {};
        if (bcMatchesEvent(msg.eventName, payload)) onEvent(msg.eventName, payload);
      },
      status: (msg) => {
        if (st.leader || st.paused) return;
        st.lastSeen = Date.now();
        syncStatus(msg.mode || 'polling', false);
      },
      resign: (msg) => {
        if (st.leader || st.paused || isHostOccluded() || (st.lid && st.lid !== msg.from)) return;
        clearLid();
        scheduleTakeover(80, 180);
      },
      nudge: (msg) => {
        if (st.leader && msg?.from) recordFollower(msg.from, msg?.filter);
        if (!isLive() || !st.leader || st.ac) return;
        st.authBlocked = false;
        st.retryMs = 1500;
        clearT('retry');
        connect();
      },
    };
    onMsg.heartbeat = onMsg.claim;
    const toggleChannel = (open) => {
      if (!open) {
        safeTry(() => st.bc?.close());
        return (st.bc = null);
      }
      if (st.bc || typeof BroadcastChannel === 'undefined') return st.bc;
      safeTry(() => {
        st.bc = new BroadcastChannel(`nectere-sse-v1:${window.location?.pathname || '/'}`);
        st.bc.onmessage = (ev) => { if (ev.data && ev.data.from !== tabId && !st.stopped) onMsg[ev.data.type]?.(ev.data); };
      });
      return st.bc;
    };
    const startBroadcastMode = () => {
      st.usingWorker = false;
      if (st.stopped) return;
      if (isHostOccluded() || st.paused) {
        st.paused = true;
        toggleChannel(false);
        return;
      }
      toggleChannel(true);
      if (st.leader) { if (!st.ac) connect(); }
      else beginDiscovery();
    };
    const workerHandler = {
      onStatus: (mode) => {
        if (!st.usingWorker || st.stopped || st.paused) return;
        syncStatus(mode || 'polling', false);
      },
      onEvent: (eventName, payload) => {
        if (!st.usingWorker || st.stopped || st.paused || isHostOccluded()) return;
        onEvent(eventName, payload || {});
      },
      onWorkerUnavailable: () => {
        if (!st.usingWorker) return;
        st.usingWorker = false;
        swBridge.streamHandlers.delete(workerHandler);
        if (!st.stopped && !st.paused && !isHostOccluded()) startBroadcastMode();
      },
    };
    const sendWorkerSubscribe = (immediate = false) => {
      if (!st.usingWorker || !swBridge.ready || !swBridge.port) return;
      safeTry(() => swBridge.port.postMessage({
        type: 'subscribe',
        token: readAuthToken(),
        filter: serializeFilter(st.filter),
        paused: st.paused || isHostOccluded(),
        immediate,
      }));
    };
    const applyFilterSwap = () => {
      if (st.stopped || st.desired.key === st.filter.key) return;
      Object.assign(st, { filter: st.desired, gap: true });
      bcKnownSwarms.clear();
      if (st.usingWorker) {
        if (!st.paused && !isHostOccluded()) sendWorkerSubscribe(true);
        return;
      }
      if (st.paused || isHostOccluded()) return;
      if (st.leader) {
        const nextQ = computeLeaderQuery();
        if (nextQ !== st.leaderQuery || !st.ac) {
          st.leaderQuery = nextQ;
          st.retryMs = 1500;
          abortConn();
          connect();
        }
        return;
      }
      if (st.bc) {
        postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
        return;
      }
      toggleChannel(true);
      beginDiscovery();
    };
    const setFilter = (nextFilter, opts = {}) => {
      const next = normalizeFilter(nextFilter);
      if (next.key === st.desired.key) return;
      st.desired = next;
      if (st.stopped) return (st.filter = next);
      clearT('filter');
      if (next.key === st.filter.key) return;
      if (opts?.immediate) return applyFilterSwap();
      setLater('filter', 350, applyFilterSwap);
    };
    return {
      start() {
        Object.assign(st, { stopped: false, paused: false, authBlocked: false, retryMs: 1500, filter: readInitFilter() });
        st.desired = st.filter;
        st.leaderQuery = st.filter.query;
        clearT('filter');
        if (isHostOccluded()) {
          st.paused = true;
          toggleChannel(false);
          if (st.usingWorker && swBridge.ready && swBridge.port) {
            safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
          }
          return;
        }
        if (canUseSharedWorker()) {
          st.usingWorker = true;
          swBridge.streamHandlers.add(workerHandler);
          ensureSharedWorker().then((ok) => {
            if (st.stopped) return;
            if (ok && st.usingWorker) {
              sendWorkerSubscribe(true);
            } else if (st.usingWorker) {
              swBridge.streamHandlers.delete(workerHandler);
              startBroadcastMode();
            }
          });
          return;
        }
        startBroadcastMode();
      },
      pause() {
        st.paused = true;
        clearT('filter');
        if (st.usingWorker) {
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
          st.status = 'polling';
          onStatus('polling');
          return;
        }
        if (!st.leader && st.bc) postMsg({ type: 'bye', ts: Date.now() });
        resignLeader();
        toggleChannel(false);
        st.status = 'polling';
        onStatus('polling');
      },
      resume() {
        if (st.stopped) return this.start();
        if (isHostOccluded()) return;
        if (!st.usingWorker && swBridge.failed && !swBridge.port) {
          swBridge.failed = false;
          swBridge.retryAfter = 0;
        }
        if (!st.usingWorker && st.paused && !st.leader && !st.lid && canUseSharedWorker()) return this.start();
        if (st.usingWorker) {
          Object.assign(st, { paused: false, retryMs: 1500 });
          if (st.desired.key !== st.filter.key) Object.assign(st, { filter: st.desired, gap: true });
          if (swBridge.ready && swBridge.port) {
            safeTry(() => swBridge.port.postMessage({
              type: 'resume',
              token: readAuthToken(),
              subscribe: true,
              filter: serializeFilter(st.filter),
              paused: false,
            }));
          } else {
            this.start();
          }
          return;
        }
        if (!st.paused && (st.leader || st.lid)) return;
        Object.assign(st, { paused: false, retryMs: 1500 });
        if (st.desired.key !== st.filter.key) {
          Object.assign(st, { filter: st.desired, gap: true });
          st.leaderQuery = st.filter.query;
        }
        toggleChannel(true);
        beginDiscovery();
      },
      stop() {
        Object.assign(st, { stopped: true, paused: true, gap: false });
        clearT('filter');
        if (st.usingWorker) {
          st.usingWorker = false;
          swBridge.streamHandlers.delete(workerHandler);
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
        }
        if (!st.leader && st.bc) postMsg({ type: 'bye', ts: Date.now() });
        resignLeader();
        toggleChannel(false);
      },
      nudge() {
        if (!isLive()) return;
        if (st.usingWorker) {
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'nudge', token: readAuthToken() }));
          return;
        }
        st.authBlocked = false;
        if (st.leader) return onMsg.nudge();
        if (!st.bc) return becomeLeader(Date.now());
        if (st.lid) postMsg({ type: 'nudge', ts: Date.now() });
        else if (!timers.disc) beginDiscovery();
      },
      setFilter, setSwarmId: setFilter,
    };
  }

  async function fetchEtagUnwrapped(url, o = {}) {
    const reqOpts = { etag: o.etag !== false, signal: o.signal, priority: o.priority };
    const res = await api(url, reqOpts);
    if (res && res._notModified) {
      if (res.data !== undefined && res.data !== null) return res.data;
      return api(url, { ...reqOpts, etag: false });
    }
    return res;
  }

  function buildQS(entries) {
    const p = parseQueryParams('');
    for (const [k, v] of entries) if (v !== undefined && v !== null && v !== '' && v !== 0) p.set(k, String(v));
    const s = p.toString();
    return s ? `?${s}` : '';
  }

  const USAGE_MAX = N.store?.getState?.().usageBySwarm?.maxEntries || 16;
  const USAGE_INTERVAL_MS = 15_000;
  const usageTabId = genTabId('utab');
  const [usageInFlight, usageListeners] = [new Map(), new Set()];
  let [usageBc, usageBcAttempted, usageVisBound] = [null, false, false];
  function closeUsageChannel() {
    if (usageBc) safeTry(() => usageBc.close());
    usageBc = null;
    usageBcAttempted = false;
  }
  function bindUsageChannelVisibility() {
    if (usageVisBound) return;
    usageVisBound = true;
    const syncVis = () => {
      if (isHostOccluded()) closeUsageChannel();
      else if (usageListeners.size > 0) getUsageChannel();
    };
    if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
      document.addEventListener('visibilitychange', syncVis);
    }
    if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
      window.addEventListener('nectere:host-visibility', syncVis);
      window.addEventListener('pagehide', closeUsageChannel);
      window.addEventListener('beforeunload', closeUsageChannel);
    }
    root.sidecar?.onHostVisibilityChange?.(syncVis);
  }
  function getUsageChannel() {
    if (isHostOccluded()) {
      if (usageBc) closeUsageChannel();
      return null;
    }
    if (usageBc || usageBcAttempted || typeof BroadcastChannel === 'undefined') return usageBc;
    bindUsageChannelVisibility();
    usageBcAttempted = true;
    safeTry(() => {
      usageBc = new BroadcastChannel(`nectere-usage-v1:${window.location?.pathname || '/'}`);
      usageBc.onmessage = (ev) => {
        if (isHostOccluded()) return;
        const msg = ev?.data;
        if (!msg || msg.from === usageTabId || msg.type !== 'usage' || !msg.id || !msg.data) return;
        usageListeners.forEach((fn) => safeTry(() => fn(msg)));
      };
    });
    return usageBc;
  }
  function onUsageShare(fn) {
    if (typeof fn !== 'function') return () => {};
    getUsageChannel();
    usageListeners.add(fn);
    return () => usageListeners.delete(fn);
  }
  const lruGetUsage = lruMapGet;
  function lruSetUsage(cacheMap, id, entry, maxEntries = USAGE_MAX) {
    return lruMapSet(cacheMap, id, entry, maxEntries);
  }
  async function fetchUsageCached({
    cacheMap, kind, id, key, watermark = '', terminal = false, force = false, minActiveIntervalMs = USAGE_INTERVAL_MS, fetcher,
  }) {
    if (!id || typeof fetcher !== 'function') return { data: null, fromCache: false, fetched: false };
    getUsageChannel();
    const cached = lruGetUsage(cacheMap, id);
    const fresh = P.is_usage_cache_fresh(
      Boolean(force), Boolean(cached?.data), Boolean(terminal),
      clampStr(cached?.key, 256), clampStr(key, 256),
      clampStr(cached?.watermark, 128), clampStr(watermark, 128),
      Number(cached?.at || 0), Date.now(), Number(minActiveIntervalMs || 0),
    );
    if (fresh) return { data: cached.data, fromCache: true, fetched: false };
    const flightKey = `${kind}:${id}:${key}`;
    let p = usageInFlight.get(flightKey);
    if (!p) {
      p = (async () => {
        const data = await fetcher();
        const entry = { key, watermark: String(watermark || ''), data, at: Date.now() };
        if (data) {
          lruSetUsage(cacheMap, id, entry);
          safeTry(() => getUsageChannel()?.postMessage({ type: 'usage', from: usageTabId, kind, id, key, watermark: entry.watermark, data, at: entry.at }));
        }
        return data;
      })().finally(() => { if (usageInFlight.get(flightKey) === p) usageInFlight.delete(flightKey); });
      usageInFlight.set(flightKey, p);
    }
    return { data: await p, fromCache: false, fetched: true };
  }
  function createUsageSync({ kind, cacheKey, btnId, popId, colLabel, defaultKeySuffix = '', fetcher, onApply }) {
    let bound = false;
    const getCache = () => (N.state[cacheKey] instanceof Map ? N.state[cacheKey] : (N.state[cacheKey] = new Map()));
    return async ({ id, key, watermark, terminal, force = false }) => {
      if (!bound) {
        bound = true;
        onUsageShare((msg) => {
          if (msg?.kind !== kind || !msg.id || !msg.data) return;
          lruSetUsage(getCache(), msg.id, {
            key: msg.key || `${msg.id}${defaultKeySuffix}`, watermark: msg.watermark || '', data: msg.data, at: msg.at || Date.now(),
          });
          onApply(msg.id, msg.data, true);
        });
      }
      const cacheMap = getCache();
      if (!id) {
        onApply('', null, false);
        return N.fmt.renderTokenPopover(N.fmt.qs(btnId), N.fmt.qs(popId), null, colLabel);
      }
      const cached = lruGetUsage(cacheMap, id) || cacheMap.get(id);
      if (cached?.data) onApply(id, cached.data, false);
      try {
        const rep = (await fetchUsageCached({ cacheMap, kind, id, key, watermark, terminal, force, fetcher: () => fetcher(id) }))?.data;
        if (rep) onApply(id, rep, true);
      } catch (_) {}
    };
  }

  // Shared SVG/DOM utilities reused by 04_graph.js, 05_swarm.js, 07_boot.js.
  const esc = (s) => N.fmt.esc(s);
  const er = (v) => esc(N.fmt.redactPaths(v));
  const toggleSet = (set, key) => (set.has(key) ? set.delete(key) : set.add(key));
  const setAttrs = (el, attrs = {}) => {
    for (const [k, v] of Object.entries(attrs)) if (v !== undefined && v !== null) el.setAttribute(k, String(v));
    return el;
  };
  const svgEl = (tagName, attrs = {}, text = '') => {
    const el = setAttrs(document.createElementNS('http://www.w3.org/2000/svg', tagName), attrs);
    if (text) el.textContent = text;
    return el;
  };
  const tag = (name, cls, inner, attrs = '') => `<${name}${cls ? ` class="${cls}"` : ''}${attrs ? ` ${attrs}` : ''}>${inner}</${name}>`;
  const pill = (cls, txt, title = '') => tag('span', `pill${cls ? ` ${cls}` : ''}`, esc(txt), title ? `title="${esc(title)}"` : '');
  const btnHtml = (cls, attrs, label) => `<button type="button" class="${cls}"${attrs ? ` ${attrs}` : ''}>${label}</button>`;
  const optTag = (v, lbl, sel = false, tip = '') => `<option value="${esc(v)}"${sel ? ' selected' : ''}${tip ? ` title="${esc(tip)}"` : ''}>${esc(lbl)}</option>`;
  const hide = (id, hidden = true) => N.fmt.qs(id)?.classList.toggle('hidden', Boolean(hidden));
  const emptyHint = (msg, style = '') => tag('p', 'empty-hint', msg, style ? `style="${style}"` : '');
  const kvRows = (rows) => rows.filter(([, v]) => v !== undefined && v !== null && v !== '')
    .map(([k, v, cls]) => `<div class="kv-row"><span class="kv-k">${esc(k)}</span><span class="kv-v${cls ? ` ${cls}` : ''}">${v}</span></div>`).join('');
  const kvGrid = (rows, vCls = 'tnum', style = '') => tag('div', 'kv-grid', rows.map(([k, v, mono]) => {
    const cls = typeof mono === 'boolean' ? (mono ? ' mono' : ' tnum') : (vCls ? ` ${vCls}` : '');
    return `<div class="kv-k">${esc(k)}</div><div class="kv-v${cls}">${esc(String(v))}</div>`;
  }).join(''), style ? `style="${style}"` : '');
  const evRow = (left, right, detail, rCls = 'muted-text tnum') => tag('div', 'event-row',
    tag('div', 'event-head', `<span>${left}</span>${right ? tag('span', rCls, right) : ''}`) + (detail ? tag('div', 'event-detail', detail) : ''));
  const subList = (heading, html) => (html ? `${tag('div', 'sub-heading', heading)}${html}` : '');
  const flatRow = ({
    baseCls = 'flat-row', cls = '', attrs = '', leadHtml = '', title = '', titleHtml = '', sub = '', subHtml = '', subAttr = '', right = '',
  }) => tag('div', `${baseCls}${cls ? ` ${cls}` : ''}`,
    tag('div', 'flat-row-lead', `${leadHtml}${tag('div', 'flat-row-main',
      tag('div', 'flat-row-title', titleHtml || esc(title))
      + (subHtml ? tag('div', 'flat-row-sub tnum', subHtml, subAttr) : (sub ? tag('div', 'flat-row-sub tnum', esc(sub), subAttr) : ''))
    )}`) + right, attrs);
  const disclosure = (summary, innerHtml, extraHtml = '') => tag('details', 'disclosure-inline', `${tag('summary', 'disclosure-link', summary)}${innerHtml}${extraHtml}`);
  const diagCallout = (id, msgHtml, cls = '') => tag('div', `inspector-callout${cls ? ` ${cls}` : ''}`,
    `${msgHtml}${btnHtml('btn-secondary btn-sm', `id="${id}"`, 'Ask Antigravity to diagnose')}`);
  const syncElapsed = (id, startTs, endTs) => {
    const el = N.fmt.qs(id);
    if (!el) return;
    if (!startTs) return el.classList.add('hidden');
    Object.assign(el.dataset, { elapsedSince: startTs, elapsedEnd: endTs });
    el.textContent = N.fmt.elapsedBetween(startTs, endTs);
    el.classList.remove('hidden');
  };
  const delegateClick = (rootEl, routes, eventName = 'click', capture = false) => rootEl?.addEventListener(eventName, (e) => {
    for (const [sel, fn] of routes) {
      const hit = e.target?.closest?.(sel);
      if (hit) return fn(hit, e);
    }
  }, capture);
  function bindActivatedRows(rootEl, attr, onPick) {
    rootEl.querySelectorAll(`[${attr}]`).forEach((row) => {
      row.addEventListener('click', () => onPick(row));
      row.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onPick(row); } });
    });
  }
  function bindSeg(attr, dataKey, stateKey, onChange) {
    document.querySelectorAll(`[${attr}]`).forEach((btn) => btn.addEventListener('click', () => {
      N.state[stateKey] = btn.dataset[dataKey];
      document.querySelectorAll(`[${attr}]`).forEach((b) => {
        const active = b.dataset[dataKey] === N.state[stateKey];
        b.classList.toggle('active', active);
        b.setAttribute('aria-pressed', String(active));
      });
      onChange();
    }));
  }

  N.dom = {
    svgEl, setAttrs, kvRows, tag, pill, btnHtml, optTag, hide, emptyHint, kvGrid, evRow,
    subList, flatRow, disclosure, diagCallout, er, toggleSet, syncElapsed, delegateClick, bindActivatedRows, bindSeg,
  };
  N.api = {
    urlParams, isAuxView, initialSwarmId, initialSubTab, initialTaskName, currentConvId, isSidecarHosted, isHostOccluded,
    estimatePayloadBytes, setApproxBytes, getApproxBytes, trimCaches,
    getCachedDriver: () => cachedDriver,
    fetch: api, fetchBinary, postJson, getDriver, getTranscript, openTranscriptViewer, closeTranscriptViewer,
    openConversation, openWorkspaceFile, resolveOwnedPathUri, handoffToChat, setTabTitle,
    requestCredentialRefresh, createEventStream, normalizeWorkspaceKey, createUsageSync,
    getSwarmTree: (id) => api(`/api/swarms/${encodeURIComponent(id)}/tree`),
    fetchSwarmTaskDetail,
    fetchSwarmMemberDetail,
    getSwarmAccordDetail,
    fetchSwarmAccordDetail: getSwarmAccordDetail,
    getSwarmDetails,
    getProofItemRaw,
    invalidateSwarmDetailCache: (swarmId, boardSeq) => invalidateDetailCacheForSwarm(String(swarmId || '').trim(), boardSeq),
    clearEtagCache: () => {
      byteLruClear(etagCacheState);
      if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'clear_cache' }));
    },
    pruneSwarm: (id, { reason = '', keepPartial = true } = {}) => postJson(`/api/swarms/${encodeURIComponent(id)}/prune`, { reason, keep_partial: keepPartial }),
    verifySwarm: (id, { raw = false, recursive = false } = {}) => postJson(`/api/swarms/${encodeURIComponent(id)}/verify`, { raw, recursive }),
    skipTask: (swarmId, taskName, body = {}) => {
      const payload = { ...(body || {}) };
      if (payload.superseded_by === undefined && payload.supersededBy !== undefined) {
        payload.superseded_by = payload.supersededBy;
        delete payload.supersededBy;
      }
      return postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/skip`, payload);
    },
    cancelTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/cancel`, body || {}),
    holdTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/hold`, body || {}),
    resumeTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/resume`, body || {}),
    archiveSwarm: (swarmId, body = {}) => {
      const payload = typeof body === 'boolean' ? { archived: body } : { ...(body || {}) };
      return postJson(`/api/swarms/${encodeURIComponent(swarmId)}/archive`, payload);
    },
    getSwarmBlackboard: (id, o = {}) => {
      const limit = o?.limit !== undefined && o?.limit !== null && o?.limit !== '' ? o.limit : 200;
      return api(`/api/swarms/${encodeURIComponent(id)}/blackboard${buildQS([
        ['kind', o.kind], ['domain', o.domain], ['status', o.status], ['file', o.file], ['since_seq', o.sinceSeq],
        ['limit', limit], ['include_ancestors', typeof o.includeAncestors === 'boolean' ? String(o.includeAncestors) : ''],
      ])}`);
    },
    getSwarmUsage: (id, inc = true) => api(`/api/swarms/${encodeURIComponent(id)}/usage${inc ? '?include_children=true' : ''}`),
    getSwarmDecisionCards: (id, o = {}) => {
      const sid = String(id || '').trim();
      if (!sid) return Promise.resolve(null);
      const limit = o?.limit !== undefined && o?.limit !== null && o?.limit !== '' ? o.limit : 50;
      const url = `/api/swarms/${encodeURIComponent(sid)}/decision-cards${buildQS([['since_seq', o.sinceSeq], ['limit', limit]])}`;
      return fetchEtagUnwrapped(url, o);
    },
    getSwarmDecisionCardDetail: (id, decisionId, o = {}) => {
      const sid = String(id || '').trim();
      const did = String(decisionId || '').trim();
      if (!sid || !did) return Promise.resolve(null);
      return fetchEtagUnwrapped(`/api/swarms/${encodeURIComponent(sid)}/decision-cards/${encodeURIComponent(did)}`, o);
    },
    fetchUsageCached, lruGetUsage, lruSetUsage, onUsageShare,
    listWorkspaces: (ws = '') => api(`/api/workspaces${buildQS([['ws', ws]])}`),
    getWorkspaceGraph: (ws = '') => api('/api/workspaces/graph' + buildQS([['ws', ws]])),
    getWorkspaceEvents: (ws, sinceSeq = 0, limit = 50, o = {}) => api(`/api/workspaces/events${buildQS([
      ['ws', ws], ['since_seq', sinceSeq], ['limit', limit], ['kind', o.kind], ['path', o.path], ['from', o.from],
    ])}`),
    sendWorkspaceMessage: (payload = {}) => postJson('/api/workspaces/message', payload),
    getPrefs: () => api('/api/prefs'),
    savePrefs: (prefs = {}) => {
      const p = { ...(prefs || {}) };
      if (p.model_icon_pack === undefined && p.modelIconPack !== undefined) {
        p.model_icon_pack = p.modelIconPack;
        delete p.modelIconPack;
      }
      if (p.graph_orientation === undefined && p.graphOrientation !== undefined) {
        p.graph_orientation = p.graphOrientation;
        delete p.graphOrientation;
      }
      if (p.progress_style === undefined && p.progressStyle !== undefined) {
        p.progress_style = p.progressStyle;
        delete p.progressStyle;
      }
      if (p.mesh_placement_policy === undefined && p.meshPlacementPolicy !== undefined) {
        p.mesh_placement_policy = p.meshPlacementPolicy;
        delete p.meshPlacementPolicy;
      }
      if (p.ui_scale === undefined && p.uiScale !== undefined) {
        p.ui_scale = p.uiScale;
        delete p.uiScale;
      }
      return postJson('/api/prefs', p);
    },
  };
})(window);
