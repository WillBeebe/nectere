/* BEGIN faric app -experimental-app -profile js -global __nectereGraphCathedralPolicy 04_graph_cathedral_policy.fari */
// Source SHA256: 0d16c75cfbff891e7a91b393de6c6697d1e41320641297069ec807e7402f5384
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

const _FARI_SCH_0 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_1 = {"kind":"Int32"};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_3 = {"kind":"Utf8","min":0,"max":16};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["RgbTriple"] = {"kind":"Record","name":"RgbTriple","fields":[{"name":"r","jsonName":"r","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"g","jsonName":"g","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"b","jsonName":"b","omitIfMissing":false,"type":{"kind":"Int32"}}]};
_FARI_TYPES["CathedralAura"] = {"kind":"Record","name":"CathedralAura","fields":[{"name":"found","jsonName":"found","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"c1","jsonName":"c1","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"c2","jsonName":"c2","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"tint","jsonName":"tint","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"rim","jsonName":"rim","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"seed","jsonName":"seed","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};
_FARI_TYPES["PaneShadeResult"] = {"kind":"Record","name":"PaneShadeResult","fields":[{"name":"center","jsonName":"center","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"mid","jsonName":"mid","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}},{"name":"edge","jsonName":"edge","omitIfMissing":false,"type":{"kind":"Named","name":"RgbTriple"}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function clamp_f64(v, lo, hi) {
  v = _fariValidate(_FARI_SCH_0, v, "v");
  lo = _fariValidate(_FARI_SCH_0, lo, "lo");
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

function lerp_f64(a, b, t) {
  a = _fariValidate(_FARI_SCH_0, a, "a");
  b = _fariValidate(_FARI_SCH_0, b, "b");
  t = _fariValidate(_FARI_SCH_0, t, "t");
  const _fari_op_5 = a;
  const _fari_op_6 = b;
  const _fari_op_7 = _fariFloatGuard((_fari_op_6) - (a), "canonical", "reject");
  return _fariFloatGuard((_fari_op_5) + (_fariFloatGuard((_fari_op_7) * (t), "canonical", "reject")), "canonical", "reject");
}

function floor_i32(x) {
  const t = _fariCastNumeric(x, "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_8 = _fariCastNumeric(t, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  let _fari_if_9;
  if (_fariFloatRel(">", _fari_op_8, x, "canonical")) {
    const _fari_op_10 = t;
    _fari_if_9 = _fariIntSub("Int32", _fari_op_10, 1, "checked");
  } else {
    _fari_if_9 = t;
  }
  return _fari_if_9;
}

function round_pos_i32(x) {
  const _fari_op_11 = x;
  let _fari_if_12;
  if (_fariFloatRel("<=", _fari_op_11, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_12 = 0;
  } else {
    const _fari_op_13 = x;
    const _fari_call_14 = floor_i32(_fariFloatGuard((_fari_op_13) + (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject"));
    _fari_if_12 = _fari_call_14;
  }
  return _fari_if_12;
}

function mix_rgb(ar, ag, ab, er, eg, eb, t) {
  ar = _fariValidate(_FARI_SCH_1, ar, "ar");
  ag = _fariValidate(_FARI_SCH_1, ag, "ag");
  ab = _fariValidate(_FARI_SCH_1, ab, "ab");
  er = _fariValidate(_FARI_SCH_1, er, "er");
  eg = _fariValidate(_FARI_SCH_1, eg, "eg");
  eb = _fariValidate(_FARI_SCH_1, eb, "eb");
  t = _fariValidate(_FARI_SCH_0, t, "t");
  const _fari_op_15 = t;
  const _fari_op_16 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_call_17 = clamp_f64(_fari_op_15, _fari_op_16, _fariFloatGuard(1, "canonical", "reject"));
  const f = _fari_call_17;
  const _fari_op_18 = _fariCastNumeric(ar, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_19 = _fariCastNumeric(er, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_call_20 = lerp_f64(_fari_op_18, _fari_op_19, f);
  const _fari_call_21 = round_pos_i32(_fari_call_20);
  const _fari_op_22 = _fari_call_21;
  const _fari_op_23 = _fariCastNumeric(ag, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_24 = _fariCastNumeric(eg, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_call_25 = lerp_f64(_fari_op_23, _fari_op_24, f);
  const _fari_call_26 = round_pos_i32(_fari_call_25);
  const _fari_op_27 = _fari_call_26;
  const _fari_op_28 = _fariCastNumeric(ab, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_29 = _fariCastNumeric(eb, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_call_30 = lerp_f64(_fari_op_28, _fari_op_29, f);
  const _fari_call_31 = round_pos_i32(_fari_call_30);
  const _fari_rec_32 = _fariBrand("record", { r: _fari_op_22, g: _fari_op_27, b: _fari_call_31 });
  return _fari_rec_32;
}

function lift_rgb(r, g, b, bright) {
  r = _fariValidate(_FARI_SCH_1, r, "r");
  g = _fariValidate(_FARI_SCH_1, g, "g");
  b = _fariValidate(_FARI_SCH_1, b, "b");
  bright = _fariValidate(_FARI_SCH_0, bright, "bright");
  const _fari_op_33 = bright;
  if (_fariFloatRel("<=", _fari_op_33, _fariFloatGuard(1, "canonical", "reject"), "canonical")) {
    const _fari_op_34 = r;
    const _fari_op_35 = g;
    const _fari_rec_36 = _fariBrand("record", { r: _fari_op_34, g: _fari_op_35, b: b });
    return _fari_rec_36;
  }
  const _fari_op_37 = r;
  const _fari_op_38 = g;
  const _fari_op_39 = b;
  const _fari_op_40 = bright;
  const _fari_op_41 = _fariFloatGuard((_fari_op_40) - (_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
  const _fari_call_42 = mix_rgb(_fari_op_37, _fari_op_38, _fari_op_39, 255, 255, 255, _fariFloatGuard((_fari_op_41) * (_fariFloatGuard(0.28, "canonical", "reject")), "canonical", "reject"));
  return _fari_call_42;
}

function canonical_tier(key_lower) {
  key_lower = _fariValidate(_FARI_SCH_2, key_lower, "key_lower");
  const _fari_ms_43 = key_lower;
  let _fari_mr_44 = undefined;
  let _fari_mmatched_45 = false;
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "octagram")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "octagram";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "star-rose")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "octagram";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "opus")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "opus";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "rose")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "opus";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "lancet")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "lancet";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "sonnet")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "sonnet";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "trefoil")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "sonnet";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "haiku")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "haiku";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_43, "oculus")) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "haiku";
      }
    }
  }
  if (!_fari_mmatched_45) {
    if (true) {
      if (true) {
        _fari_mmatched_45 = true;
        _fari_mr_44 = "";
      }
    }
  }
  if (!_fari_mmatched_45) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_44;
}

function cathedral_aura(tier) {
  tier = _fariValidate(_FARI_SCH_3, tier, "tier");
  const _fari_ms_46 = tier;
  let _fari_mr_47 = undefined;
  let _fari_mmatched_48 = false;
  if (!_fari_mmatched_48) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_46, "octagram")) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_49 = _fariBrand("record", { r: 168, g: 85, b: 247 });
        const _fari_op_50 = _fari_rec_49;
        const _fari_rec_51 = _fariBrand("record", { r: 250, g: 204, b: 118 });
        const _fari_op_52 = _fari_rec_51;
        const _fari_rec_53 = _fariBrand("record", { r: 253, g: 224, b: 130 });
        const _fari_op_54 = _fari_rec_53;
        const _fari_rec_55 = _fariBrand("record", { r: 251, g: 191, b: 36 });
        const _fari_op_56 = _fari_rec_55;
        const _fari_rec_57 = _fariBrand("record", { found: true, c1: _fari_op_50, c2: _fari_op_52, tint: _fari_op_54, rim: _fari_op_56, seed: _fariFloatGuard(0.2, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_57;
      }
    }
  }
  if (!_fari_mmatched_48) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_46, "opus")) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_58 = _fariBrand("record", { r: 249, g: 115, b: 22 });
        const _fari_op_59 = _fari_rec_58;
        const _fari_rec_60 = _fariBrand("record", { r: 251, g: 191, b: 36 });
        const _fari_op_61 = _fari_rec_60;
        const _fari_rec_62 = _fariBrand("record", { r: 254, g: 215, b: 130 });
        const _fari_op_63 = _fari_rec_62;
        const _fari_rec_64 = _fariBrand("record", { r: 245, g: 185, b: 91 });
        const _fari_op_65 = _fari_rec_64;
        const _fari_rec_66 = _fariBrand("record", { found: true, c1: _fari_op_59, c2: _fari_op_61, tint: _fari_op_63, rim: _fari_op_65, seed: _fariFloatGuard(1.1, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_66;
      }
    }
  }
  if (!_fari_mmatched_48) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_46, "lancet")) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_67 = _fariBrand("record", { r: 244, g: 114, b: 182 });
        const _fari_op_68 = _fari_rec_67;
        const _fari_rec_69 = _fariBrand("record", { r: 192, g: 132, b: 252 });
        const _fari_op_70 = _fari_rec_69;
        const _fari_rec_71 = _fariBrand("record", { r: 249, g: 198, b: 228 });
        const _fari_op_72 = _fari_rec_71;
        const _fari_rec_73 = _fariBrand("record", { r: 232, g: 180, b: 210 });
        const _fari_op_74 = _fari_rec_73;
        const _fari_rec_75 = _fariBrand("record", { found: true, c1: _fari_op_68, c2: _fari_op_70, tint: _fari_op_72, rim: _fari_op_74, seed: _fariFloatGuard(2.3, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_75;
      }
    }
  }
  if (!_fari_mmatched_48) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_46, "sonnet")) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_76 = _fariBrand("record", { r: 251, g: 146, b: 60 });
        const _fari_op_77 = _fari_rec_76;
        const _fari_rec_78 = _fariBrand("record", { r: 253, g: 186, b: 116 });
        const _fari_op_79 = _fari_rec_78;
        const _fari_rec_80 = _fariBrand("record", { r: 254, g: 222, b: 178 });
        const _fari_op_81 = _fari_rec_80;
        const _fari_rec_82 = _fariBrand("record", { r: 240, g: 184, b: 130 });
        const _fari_op_83 = _fari_rec_82;
        const _fari_rec_84 = _fariBrand("record", { found: true, c1: _fari_op_77, c2: _fari_op_79, tint: _fari_op_81, rim: _fari_op_83, seed: _fariFloatGuard(3.4, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_84;
      }
    }
  }
  if (!_fari_mmatched_48) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_46, "haiku")) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_85 = _fariBrand("record", { r: 45, g: 212, b: 191 });
        const _fari_op_86 = _fari_rec_85;
        const _fari_rec_87 = _fariBrand("record", { r: 167, g: 243, b: 208 });
        const _fari_op_88 = _fari_rec_87;
        const _fari_rec_89 = _fariBrand("record", { r: 204, g: 251, b: 241 });
        const _fari_op_90 = _fari_rec_89;
        const _fari_rec_91 = _fariBrand("record", { r: 140, g: 224, b: 207 });
        const _fari_op_92 = _fari_rec_91;
        const _fari_rec_93 = _fariBrand("record", { found: true, c1: _fari_op_86, c2: _fari_op_88, tint: _fari_op_90, rim: _fari_op_92, seed: _fariFloatGuard(4.5, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_93;
      }
    }
  }
  if (!_fari_mmatched_48) {
    if (true) {
      if (true) {
        _fari_mmatched_48 = true;
        const _fari_rec_94 = _fariBrand("record", { r: 0, g: 0, b: 0 });
        const _fari_op_95 = _fari_rec_94;
        const _fari_rec_96 = _fariBrand("record", { r: 0, g: 0, b: 0 });
        const _fari_op_97 = _fari_rec_96;
        const _fari_rec_98 = _fariBrand("record", { r: 0, g: 0, b: 0 });
        const _fari_op_99 = _fari_rec_98;
        const _fari_rec_100 = _fariBrand("record", { r: 0, g: 0, b: 0 });
        const _fari_op_101 = _fari_rec_100;
        const _fari_rec_102 = _fariBrand("record", { found: false, c1: _fari_op_95, c2: _fari_op_97, tint: _fari_op_99, rim: _fari_op_101, seed: _fariFloatGuard(0, "canonical", "reject") });
        _fari_mr_47 = _fari_rec_102;
      }
    }
  }
  if (!_fari_mmatched_48) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_47;
}

function pane_palette_hex(family, idx) {
  family = _fariValidate(_FARI_SCH_3, family, "family");
  idx = _fariValidate(_FARI_SCH_1, idx, "idx");
  const _fari_ms_103 = family;
  let _fari_mr_104 = undefined;
  let _fari_mmatched_105 = false;
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_103, "opus_outer")) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_106 = ["#ea580c", "#dc2626", "#d97706", "#be123c", "#f97316", "#b45309"];
        _fari_mr_104 = _fari_seq_106;
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_103, "opus_inner")) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_107 = ["#f59e0b", "#f43f5e", "#fb923c", "#e11d48", "#fbbf24", "#ec4899"];
        _fari_mr_104 = _fari_seq_107;
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_103, "oct_outer")) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_108 = ["#d97706", "#7c3aed", "#be123c", "#4338ca", "#b45309", "#a21caf", "#9f1239", "#4f46e5"];
        _fari_mr_104 = _fari_seq_108;
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_103, "oct_inner")) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_109 = ["#a855f7", "#e11d48", "#f59e0b", "#6366f1", "#c026d3", "#f43f5e", "#eab308", "#7c3aed"];
        _fari_mr_104 = _fari_seq_109;
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_103, "sonnet")) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_110 = ["#fbbf24", "#fb7185", "#fb923c"];
        _fari_mr_104 = _fari_seq_110;
      }
    }
  }
  if (!_fari_mmatched_105) {
    if (true) {
      if (true) {
        _fari_mmatched_105 = true;
        const _fari_seq_111 = [];
        _fari_mr_104 = _fari_seq_111;
      }
    }
  }
  if (!_fari_mmatched_105) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  const seq_hex = _fari_mr_104;
  const _fari_op_112 = seq_hex;
  const _fari_op_113 = _fariSeqGet(_fari_op_112, _fariCastNumeric(idx, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
  let _fari_uwo_114;
  if (_fari_op_113 && (_fariBrandOf(_fari_op_113) === "option" || _fariBrandOf(_fari_op_113) === undefined) && _fari_op_113.tag === "some") {
    _fari_uwo_114 = _fari_op_113.value;
  } else {
    _fari_uwo_114 = "#fbbf24";
  }
  return _fari_uwo_114;
}

function compute_pane_shade(br, bg, bb, wave_sin, flick_sin, shimmer) {
  br = _fariValidate(_FARI_SCH_1, br, "br");
  bg = _fariValidate(_FARI_SCH_1, bg, "bg");
  bb = _fariValidate(_FARI_SCH_1, bb, "bb");
  wave_sin = _fariValidate(_FARI_SCH_0, wave_sin, "wave_sin");
  flick_sin = _fariValidate(_FARI_SCH_0, flick_sin, "flick_sin");
  shimmer = _fariValidate(_FARI_SCH_0, shimmer, "shimmer");
  const _fari_op_115 = _fariFloatGuard(0.5, "canonical", "reject");
  const _fari_op_116 = _fariFloatGuard(0.5, "canonical", "reject");
  const wave = _fariFloatGuard((_fari_op_115) + (_fariFloatGuard((_fari_op_116) * (wave_sin), "canonical", "reject")), "canonical", "reject");
  const _fari_op_117 = _fariFloatGuard(0.5, "canonical", "reject");
  const _fari_op_118 = _fariFloatGuard(0.5, "canonical", "reject");
  const flick = _fariFloatGuard((_fari_op_117) + (_fariFloatGuard((_fari_op_118) * (flick_sin), "canonical", "reject")), "canonical", "reject");
  const _fari_op_119 = wave;
  const _fari_op_120 = _fariFloatGuard((_fari_op_119) * (_fariFloatGuard(0.72, "canonical", "reject")), "canonical", "reject");
  const _fari_op_121 = flick;
  const _fari_op_122 = _fariFloatGuard((_fari_op_120) + (_fariFloatGuard((_fari_op_121) * (_fariFloatGuard(0.28, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_123 = _fariFloatGuard(0, "canonical", "reject");
  const _fari_call_124 = clamp_f64(_fari_op_122, _fari_op_123, _fariFloatGuard(1, "canonical", "reject"));
  const lit = _fari_call_124;
  const _fari_op_125 = _fariFloatGuard(0.05, "canonical", "reject");
  const _fari_op_126 = lit;
  const _fari_op_127 = _fariFloatGuard((_fari_op_125) + (_fariFloatGuard((_fari_op_126) * (_fariFloatGuard(0.28, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_128 = _fariFloatGuard((_fari_op_127) * (shimmer), "canonical", "reject");
  const _fari_op_129 = _fariFloatGuard(0.03, "canonical", "reject");
  const _fari_call_130 = clamp_f64(_fari_op_128, _fari_op_129, _fariFloatGuard(0.44, "canonical", "reject"));
  const hi_mix = _fari_call_130;
  const _fari_op_131 = _fariFloatGuard(0.32, "canonical", "reject");
  const _fari_op_132 = lit;
  const _fari_op_133 = _fariFloatGuard((_fari_op_131) - (_fariFloatGuard((_fari_op_132) * (_fariFloatGuard(0.24, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_134 = _fariFloatGuard(0.05, "canonical", "reject");
  const _fari_call_135 = clamp_f64(_fari_op_133, _fari_op_134, _fariFloatGuard(0.36, "canonical", "reject"));
  const shade_mix = _fari_call_135;
  const _fari_op_136 = br;
  const _fari_op_137 = bg;
  const _fari_op_138 = bb;
  const _fari_call_139 = mix_rgb(_fari_op_136, _fari_op_137, _fari_op_138, 255, 249, 232, hi_mix);
  const _fari_op_140 = _fari_call_139;
  const _fari_op_141 = br;
  const _fari_op_142 = bg;
  const _fari_op_143 = bb;
  const _fari_op_144 = shade_mix;
  const _fari_call_145 = mix_rgb(_fari_op_141, _fari_op_142, _fari_op_143, 14, 8, 22, _fariFloatGuard((_fari_op_144) * (_fariFloatGuard(0.55, "canonical", "reject")), "canonical", "reject"));
  const _fari_op_146 = _fari_call_145;
  const _fari_op_147 = br;
  const _fari_op_148 = bg;
  const _fari_op_149 = bb;
  const _fari_op_150 = _fariFloatGuard(0.56, "canonical", "reject");
  const _fari_op_151 = lit;
  const _fari_op_152 = _fariFloatGuard((_fari_op_150) - (_fariFloatGuard((_fari_op_151) * (_fariFloatGuard(0.16, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_153 = _fariFloatGuard(0.32, "canonical", "reject");
  const _fari_call_154 = clamp_f64(_fari_op_152, _fari_op_153, _fariFloatGuard(0.62, "canonical", "reject"));
  const _fari_call_155 = mix_rgb(_fari_op_147, _fari_op_148, _fari_op_149, 8, 5, 14, _fari_call_154);
  const _fari_rec_156 = _fariBrand("record", { center: _fari_op_140, mid: _fari_op_146, edge: _fari_call_155 });
  return _fari_rec_156;
}

globalScope["__nectereGraphCathedralPolicy"] = Object.freeze({
  FariRuntimeError,
  clamp_f64,
  lerp_f64,
  mix_rgb,
  lift_rgb,
  canonical_tier,
  cathedral_aura,
  pane_palette_hex,
  compute_pane_shade,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const CP = root.__nectereGraphCathedralPolicy;
  const _cu = (v, n) => {
    if (N.fmt?._clampUtf8) return N.fmt._clampUtf8(v, n);
    const s = String(v ?? '').replace(/[\uD800-\uDBFF][\uDC00-\uDFFF]|[\uD800-\uDFFF]/g, (m) => (m.length === 2 ? m : '\uFFFD'));
    let b = 0, i = 0; for (; i < s.length; i++) { const c = s.charCodeAt(i), k = c < 0x80 ? 1 : c < 0x800 ? 2 : (c >= 0xd800 && c <= 0xdbff) ? 4 : 3; if (b + k > n) break; b += k; if (k === 4) i++; } return s.slice(0, i);
  };
  const fNum = (v, fb = 0) => (Number.isFinite(Number(v)) ? Number(v) : fb);
  const toRgb = (t) => [t.r, t.g, t.b];

  // Zero-atlas procedural 2D canvas renderer for:
  //   - Cathedral stained-glass badges (octagram, opus/rose, lancet, sonnet/trefoil, haiku/oculus)
  //   - Pro-tier Quasar Beacon (whisper frame, polar jets, Doppler accretion disk)
  //   - Scaled lightning bolt cores (flash vs. compact slim flash-lite)
  //   - Top-right corner-fold generation badge ("Next")
  // All icons stay locked to the exact 0.93*s elemental footprint (pad=0.035*s, rad=0.20*s).

  const TWO_PI = Math.PI * 2;
  const WARM = [255, 249, 232];
  const SHIMMER = 1.0;

  const clamp = (v, lo, hi) => CP.clamp_f64(fNum(v, lo), lo, hi);
  const lerp = (a, b, t) => CP.lerp_f64(fNum(a), fNum(b), fNum(t));
  const mixRgb = (a, e, t) => toRgb(CP.mix_rgb(a[0] | 0, a[1] | 0, a[2] | 0, e[0] | 0, e[1] | 0, e[2] | 0, fNum(t)));
  const rgbA = (rgb, a) => `rgba(${rgb[0]},${rgb[1]},${rgb[2]},${clamp(a, 0, 1).toFixed(3)})`;
  const hexRgb = (hex) => {
    const h = String(hex || '#fbbf24').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 251, parseInt(h.slice(2, 4), 16) || 191, parseInt(h.slice(4, 6), 16) || 36];
  };
  const liftRgb = (rgb, b) => toRgb(CP.lift_rgb(rgb[0] | 0, rgb[1] | 0, rgb[2] | 0, fNum(b, 1)));

  const HEX_CACHE = Object.create(null);
  function cachedHex(hex) {
    let v = HEX_CACHE[hex];
    if (!v) { v = hexRgb(hex); HEX_CACHE[hex] = v; }
    return v;
  }

  function roundRectPath(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') { ctx.roundRect(x, y, w, h, r); return; }
    const rr = Math.min(r, w * 0.5, h * 0.5);
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function fillRadialHalo(ctx, cx, cy, r, stops) {
    if (r <= 0.1) return;
    const g = ctx.createRadialGradient(cx, cy, 0, cx, cy, r);
    for (let i = 0; i < stops.length; i += 1) g.addColorStop(clamp(stops[i][0], 0, 1), stops[i][1]);
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(cx, cy, r, 0, TWO_PI);
    ctx.fill();
  }

  function drawWhisperHousing(ctx, s, c1, isLight, b) {
    const pad = s * 0.035;
    const cx = s * 0.5;
    ctx.save();
    roundRectPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    const vg = ctx.createRadialGradient(cx, cx, s * 0.05, cx, cx, s * 0.56);
    if (isLight) {
      vg.addColorStop(0, '#16131f');
      vg.addColorStop(0.8, '#0b0c14');
      vg.addColorStop(1, '#080910');
    } else {
      vg.addColorStop(0, '#100c14');
      vg.addColorStop(0.8, '#06060b');
      vg.addColorStop(1, '#040509');
    }
    ctx.fillStyle = vg;
    ctx.fill();
    ctx.lineWidth = Math.max(0.75, s * 0.011);
    ctx.strokeStyle = rgbA(c1, (isLight ? 0.34 : 0.24) * b);
    ctx.stroke();
    ctx.restore();
  }

  function drawSparkle(ctx, x, y, r, alpha, colRgb) {
    if (alpha <= 0.04 || r <= 0.4) return;
    ctx.save();
    ctx.translate(x, y);
    fillRadialHalo(ctx, 0, 0, r * 1.6, [
      [0, `rgba(255,253,245,${clamp(alpha * 0.95, 0, 1).toFixed(3)})`],
      [0.4, rgbA(colRgb, alpha * 0.45)],
      [1, 'rgba(0,0,0,0)'],
    ]);
    const d = r * 0.16;
    ctx.fillStyle = `rgba(255,254,248,${clamp(alpha, 0, 1).toFixed(3)})`;
    ctx.beginPath();
    ctx.moveTo(0, -r); ctx.lineTo(d, -d); ctx.lineTo(r, 0); ctx.lineTo(d, d);
    ctx.lineTo(0, r); ctx.lineTo(-d, d); ctx.lineTo(-r, 0); ctx.lineTo(-d, -d);
    ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  function makeGlassPainter(ctx, s, t, seed, b) {
    const invS = 1 / Math.max(1, s);
    const fillPane = (hex, px, py, pr, phase) => {
      const base = cachedHex(hex);
      const { center, mid, edge } = CP.compute_pane_shade(
        base[0] | 0, base[1] | 0, base[2] | 0,
        Math.sin((px + py) * invS * 5.6 - t * 2.55 + phase + seed * 1.9),
        Math.sin(t * 1.55 + phase * 1.8 + seed),
        SHIMMER,
      );
      const rad = Math.max(2, pr);
      const g = ctx.createRadialGradient(px - rad * 0.12, py - rad * 0.12, rad * 0.06, px, py, rad);
      g.addColorStop(0, rgbA(toRgb(center), 0.99));
      g.addColorStop(0.58, rgbA(toRgb(mid), 0.98));
      g.addColorStop(1, rgbA(toRgb(edge), 0.99));
      ctx.fillStyle = g;
      ctx.fill();
    };

    const applySweeps = (R, tintRgb) => {
      ctx.save();
      ctx.globalCompositeOperation = 'screen';
      const u1 = ((t * 0.40 + seed * 0.27) % 1 + 1) % 1;
      const env1 = Math.sin(u1 * Math.PI);
      const p1 = lerp(-R * 2.1, R * 2.1, u1);
      const g1 = ctx.createLinearGradient(p1 - R * 0.44, -R * 0.44, p1 + R * 0.44, R * 0.44);
      g1.addColorStop(0, 'rgba(255,255,255,0)');
      g1.addColorStop(0.30, rgbA(tintRgb, 0.18 * env1 * SHIMMER * b));
      g1.addColorStop(0.50, `rgba(255,250,232,${clamp(0.52 * env1 * SHIMMER * b, 0, 0.78).toFixed(3)})`);
      g1.addColorStop(0.70, rgbA(tintRgb, 0.18 * env1 * SHIMMER * b));
      g1.addColorStop(1, 'rgba(255,255,255,0)');
      ctx.fillStyle = g1;
      ctx.fillRect(-R * 1.4, -R * 1.4, R * 2.8, R * 2.8);

      const u2 = ((t * 0.60 + seed * 0.61 + 0.45) % 1 + 1) % 1;
      const env2 = Math.sin(u2 * Math.PI);
      const p2 = lerp(-R * 2.2, R * 2.2, u2);
      const g2 = ctx.createLinearGradient(p2 - R * 0.16, -R * 0.28, p2 + R * 0.16, R * 0.28);
      g2.addColorStop(0, 'rgba(255,255,255,0)');
      g2.addColorStop(0.5, `rgba(255,248,225,${clamp(0.36 * env2 * SHIMMER * b, 0, 0.62).toFixed(3)})`);
      g2.addColorStop(1, 'rgba(255,255,255,0)');
      ctx.fillStyle = g2;
      ctx.fillRect(-R * 1.4, -R * 1.4, R * 2.8, R * 2.8);
      ctx.restore();
    };

    const drawGlints = (coords, tintRgb) => {
      if (s < 20) return;
      for (let i = 0; i < coords.length; i += 1) {
        const pt = coords[i];
        const tw = Math.pow(Math.max(0, Math.sin(t * 2.6 + i * 2.05 + seed * 3.1)), 3.2);
        drawSparkle(ctx, pt[0], pt[1], Math.max(1.4, s * pt[2]), tw * 0.95 * SHIMMER, tintRgb);
      }
    };

    const lead = () => {
      ctx.strokeStyle = '#0f0b14';
      ctx.lineWidth = Math.max(0.85, s * 0.022);
      ctx.lineJoin = 'round';
      ctx.lineCap = 'round';
    };

    return { fillPane, applySweeps, drawGlints, lead };
  }

  function traceOctagram(ctx, rOut, rIn) {
    ctx.beginPath();
    for (let i = 0; i < 16; i += 1) {
      const a = (i / 16) * TWO_PI - Math.PI * 0.5;
      const r = i % 2 === 0 ? rOut : rIn;
      const x = Math.cos(a) * r;
      const y = Math.sin(a) * r;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }
    ctx.closePath();
  }

  function drawOctagram(ctx, s, t, gc, au) {
    const R = s * 0.40;
    const rIn = R * 0.60;
    ctx.strokeStyle = rgbA(au.rim, 0.36);
    ctx.lineWidth = Math.max(0.7, s * 0.013);
    ctx.beginPath(); ctx.arc(0, 0, R * 0.90, 0, TWO_PI); ctx.stroke();

    ctx.save();
    traceOctagram(ctx, R, rIn);
    ctx.clip();
    for (let i = 0; i < 16; i += 1) {
      const a0 = (i / 16) * TWO_PI - Math.PI * 0.5;
      const a1 = ((i + 1) / 16) * TWO_PI - Math.PI * 0.5;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 1.05, a0, a1); ctx.closePath();
      gc.fillPane(CP.pane_palette_hex('oct_outer', i >> 1), Math.cos(am) * R * 0.72, Math.sin(am) * R * 0.72, R * 0.44, i * 0.42);
    }
    ctx.save();
    traceOctagram(ctx, R * 0.58, R * 0.44);
    ctx.clip();
    for (let i = 0; i < 8; i += 1) {
      const a0 = (i / 8) * TWO_PI - Math.PI * 0.5;
      const a1 = ((i + 1) / 8) * TWO_PI - Math.PI * 0.5;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 0.62, a0, a1); ctx.closePath();
      gc.fillPane(CP.pane_palette_hex('oct_inner', i), Math.cos(am) * R * 0.36, Math.sin(am) * R * 0.36, R * 0.34, i * 0.8 + 1.0);
    }
    ctx.restore();

    ctx.save();
    ctx.globalCompositeOperation = 'screen';
    const rot = -t * 1.0;
    for (let k = 0; k < 2; k += 1) {
      const a = rot + k * Math.PI;
      const rg = ctx.createRadialGradient(0, 0, 0, 0, 0, R);
      rg.addColorStop(0, 'rgba(255,248,220,0.24)');
      rg.addColorStop(1, 'rgba(250,204,118,0)');
      ctx.fillStyle = rg;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a - 0.28, a + 0.28); ctx.closePath(); ctx.fill();
    }
    ctx.restore();
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    for (let i = 0; i < 8; i += 1) {
      const a = (i / 8) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.lineTo(Math.cos(a) * R, Math.sin(a) * R); ctx.stroke();
    }
    traceOctagram(ctx, R * 0.58, R * 0.44); ctx.stroke();
    traceOctagram(ctx, R, rIn); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.90);
    ctx.lineWidth = Math.max(0.9, s * 0.019);
    ctx.stroke();

    ctx.beginPath(); ctx.arc(0, 0, R * 0.25, 0, TWO_PI);
    gc.fillPane('#fef9c3', 0, 0, R * 0.28, 0);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = '#fde68a';
    ctx.lineWidth = Math.max(0.6, s * 0.012);
    ctx.stroke();
    gc.drawGlints([[0, -R * 0.92, 0.075], [R * 0.65, -R * 0.65, 0.068], [-R * 0.72, R * 0.58, 0.062], [0, 0, 0.072]], au.tint);
  }

  function drawRose(ctx, s, t, gc, au) {
    const R = s * 0.375;
    for (let i = 0; i < 12; i += 1) {
      const a0 = (i / 12) * TWO_PI;
      const a1 = ((i + 1) / 12) * TWO_PI;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a0, a1); ctx.closePath();
      gc.fillPane(CP.pane_palette_hex('opus_outer', i % 6), Math.cos(am) * R * 0.72, Math.sin(am) * R * 0.72, R * 0.44, i * 0.55);
    }
    for (let i = 0; i < 6; i += 1) {
      const a0 = (i / 6) * TWO_PI;
      const a1 = ((i + 1) / 6) * TWO_PI;
      const am = (a0 + a1) * 0.5;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R * 0.56, a0, a1); ctx.closePath();
      gc.fillPane(CP.pane_palette_hex('opus_inner', i), Math.cos(am) * R * 0.34, Math.sin(am) * R * 0.34, R * 0.34, i * 0.9 + 1.2);
    }
    ctx.save();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.clip();
    ctx.save();
    ctx.globalCompositeOperation = 'screen';
    const rot = t * 1.15;
    for (let k = 0; k < 2; k += 1) {
      const a = rot + k * Math.PI;
      const rg = ctx.createRadialGradient(0, 0, R * 0.05, 0, 0, R);
      rg.addColorStop(0, 'rgba(255,248,220,0.24)');
      rg.addColorStop(0.7, 'rgba(255,220,140,0.14)');
      rg.addColorStop(1, 'rgba(255,220,140,0)');
      ctx.fillStyle = rg;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.arc(0, 0, R, a - 0.30, a + 0.30); ctx.closePath(); ctx.fill();
    }
    ctx.restore();
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.stroke();
    ctx.beginPath(); ctx.arc(0, 0, R * 0.56, 0, TWO_PI); ctx.stroke();
    for (let i = 0; i < 12; i += 1) {
      const a = (i / 12) * TWO_PI;
      ctx.beginPath(); ctx.moveTo(0, 0); ctx.lineTo(Math.cos(a) * R, Math.sin(a) * R); ctx.stroke();
    }
    ctx.beginPath(); ctx.arc(0, 0, R * 0.22, 0, TWO_PI);
    gc.fillPane('#fef9c3', 0, 0, R * 0.26, 0);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.80);
    ctx.lineWidth = Math.max(0.8, s * 0.017);
    ctx.beginPath(); ctx.arc(0, 0, R + s * 0.012, 0, TWO_PI); ctx.stroke();
    gc.drawGlints([[-R * 0.62, -R * 0.58, 0.075], [R * 0.72, R * 0.28, 0.062], [0, -R * 0.02, 0.068]], au.tint);
  }

  function drawLancet(ctx, s, gc, au) {
    const w = s * 0.265;
    const h = s * 0.365;
    const traceArch = () => {
      ctx.beginPath();
      ctx.moveTo(-w, h); ctx.lineTo(-w, -h * 0.14);
      ctx.quadraticCurveTo(-w, -h * 0.80, 0, -h);
      ctx.quadraticCurveTo(w, -h * 0.80, w, -h * 0.14);
      ctx.lineTo(w, h); ctx.closePath();
    };
    ctx.save();
    traceArch();
    ctx.clip();
    ctx.beginPath(); ctx.rect(-w, -h, w * 2, h * 0.76); gc.fillPane('#f472b6', 0, -h * 0.62, h * 0.65, 0.2);
    ctx.beginPath(); ctx.rect(-w, -h * 0.24, w, h * 0.34); gc.fillPane('#db2777', -w * 0.5, -h * 0.06, w * 0.9, 0.9);
    ctx.beginPath(); ctx.rect(0, -h * 0.24, w, h * 0.34); gc.fillPane('#ec4899', w * 0.5, -h * 0.06, w * 0.9, 1.5);
    ctx.beginPath(); ctx.rect(-w, h * 0.10, w, h * 0.42); gc.fillPane('#9333ea', -w * 0.5, h * 0.30, w * 0.9, 2.2);
    ctx.beginPath(); ctx.rect(0, h * 0.10, w, h * 0.42); gc.fillPane('#7e22ce', w * 0.5, h * 0.30, w * 0.9, 2.8);
    ctx.beginPath(); ctx.rect(-w, h * 0.52, w, h * 0.50); gc.fillPane('#581c87', -w * 0.5, h * 0.74, w * 0.9, 3.5);
    ctx.beginPath(); ctx.rect(0, h * 0.52, w, h * 0.50); gc.fillPane('#4c1d95', w * 0.5, h * 0.74, w * 0.9, 4.1);
    ctx.beginPath();
    ctx.moveTo(0, -h * 0.18); ctx.lineTo(w * 0.72, h * 0.30); ctx.lineTo(0, h * 0.78); ctx.lineTo(-w * 0.72, h * 0.30);
    ctx.closePath();
    gc.fillPane('#f59e0b', 0, h * 0.30, w * 0.85, 1.8);
    gc.applySweeps(h, au.tint);
    gc.lead();
    ctx.beginPath();
    ctx.moveTo(0, -h * 0.42); ctx.lineTo(0, h);
    ctx.moveTo(-w, h * 0.08); ctx.lineTo(w, h * 0.08);
    ctx.moveTo(-w, h * 0.52); ctx.lineTo(w, h * 0.52);
    ctx.moveTo(0, -h * 0.18); ctx.lineTo(w * 0.72, h * 0.30); ctx.lineTo(0, h * 0.78); ctx.lineTo(-w * 0.72, h * 0.30);
    ctx.closePath();
    ctx.stroke();
    ctx.beginPath(); ctx.arc(0, -h * 0.42, w * 0.42, 0, TWO_PI);
    gc.fillPane('#fef3c7', 0, -h * 0.42, w * 0.45, 0.4);
    gc.lead(); ctx.stroke();
    ctx.restore();

    traceArch();
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.86);
    ctx.lineWidth = Math.max(0.9, s * 0.020);
    ctx.stroke();
    gc.drawGlints([[-w * 0.18, -h * 0.52, 0.072], [w * 0.42, h * 0.24, 0.062], [0, -h * 0.92, 0.055]], au.tint);
  }

  function drawTrefoil(ctx, s, gc, au) {
    const R = s * 0.35;
    const lobeR = R * 0.56;
    const off = R * 0.44;
    ctx.save();
    ctx.beginPath();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.moveTo(Math.cos(a) * off + lobeR, Math.sin(a) * off);
      ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, 0, TWO_PI);
    }
    ctx.clip();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      const lx = Math.cos(a) * off;
      const ly = Math.sin(a) * off;
      ctx.beginPath(); ctx.arc(lx, ly, lobeR, 0, TWO_PI);
      gc.fillPane(CP.pane_palette_hex('sonnet', i), lx, ly, lobeR * 1.05, i * 1.5);
    }
    gc.applySweeps(R, au.tint);
    ctx.restore();

    gc.lead();
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, 0, TWO_PI); ctx.stroke();
    }
    ctx.beginPath(); ctx.arc(0, 0, R * 0.28, 0, TWO_PI);
    gc.fillPane('#fef3c7', 0, 0, R * 0.30, 0.4);
    gc.lead(); ctx.stroke();
    ctx.strokeStyle = rgbA(au.rim, 0.85);
    ctx.lineWidth = Math.max(0.85, s * 0.018);
    for (let i = 0; i < 3; i += 1) {
      const a = (i / 3) * TWO_PI - Math.PI * 0.5;
      ctx.beginPath(); ctx.arc(Math.cos(a) * off, Math.sin(a) * off, lobeR, a - 1.9, a + 1.9); ctx.stroke();
    }
    gc.drawGlints([[0, -off * 1.3, 0.068], [off * 1.1, off * 0.65, 0.058]], au.tint);
  }

  function drawOculus(ctx, s, gc, au) {
    const R = s * 0.30;
    ctx.save();
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.clip();
    ctx.beginPath(); ctx.rect(-R, -R, R * 2, R * 2); gc.fillPane('#2dd4bf', 0, -R * 0.45, R, 0.3);
    ctx.beginPath();
    ctx.moveTo(-R, -R * 0.08); ctx.quadraticCurveTo(0, -R * 0.38, R, -R * 0.02);
    ctx.lineTo(R, R); ctx.lineTo(-R, R); ctx.closePath();
    gc.fillPane('#0d9488', 0, R * 0.18, R * 0.9, 1.4);
    ctx.beginPath();
    ctx.moveTo(-R, R * 0.42); ctx.quadraticCurveTo(0, R * 0.14, R, R * 0.48);
    ctx.lineTo(R, R); ctx.lineTo(-R, R); ctx.closePath();
    gc.fillPane('#115e59', 0, R * 0.68, R * 0.8, 2.5);
    ctx.beginPath(); ctx.arc(R * 0.32, -R * 0.42, R * 0.20, 0, TWO_PI);
    gc.fillPane('#fbbf24', R * 0.32, -R * 0.42, R * 0.22, 0.8);
    gc.applySweeps(R, au.tint);
    gc.lead();
    ctx.beginPath();
    ctx.moveTo(-R, -R * 0.08); ctx.quadraticCurveTo(0, -R * 0.38, R, -R * 0.02);
    ctx.moveTo(-R, R * 0.42); ctx.quadraticCurveTo(0, R * 0.14, R, R * 0.48);
    ctx.stroke();
    ctx.beginPath(); ctx.arc(R * 0.32, -R * 0.42, R * 0.20, 0, TWO_PI); ctx.stroke();
    ctx.restore();

    ctx.strokeStyle = rgbA(au.rim, 0.82);
    ctx.lineWidth = Math.max(0.85, s * 0.018);
    ctx.beginPath(); ctx.arc(0, 0, R, 0, TWO_PI); ctx.stroke();
    gc.drawGlints([[R * 0.32, -R * 0.42, 0.064], [-R * 0.48, R * 0.18, 0.052]], au.tint);
  }

  const hasFullCtx = (ctx) => Boolean(
    ctx && typeof ctx.createRadialGradient === 'function'
    && typeof ctx.createLinearGradient === 'function'
    && typeof ctx.clip === 'function'
    && typeof ctx.ellipse === 'function'
    && typeof ctx.quadraticCurveTo === 'function'
    && typeof ctx.save === 'function'
    && typeof ctx.translate === 'function'
    && typeof ctx.rotate === 'function'
  );

  function drawCathedral(ctx, s, key, t, isLight, bright) {
    const tier = CP.canonical_tier(_cu(String(key || '').toLowerCase(), 32));
    if (!tier || !hasFullCtx(ctx)) return false;
    const rawAu = CP.cathedral_aura(tier);
    const au = { c1: toRgb(rawAu.c1), c2: toRgb(rawAu.c2), tint: toRgb(rawAu.tint), rim: toRgb(rawAu.rim), seed: rawAu.seed };
    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const tm = Number.isFinite(t) ? t : 0;
    const cx = s * 0.5;
    const cy = s * 0.5;

    drawWhisperHousing(ctx, s, liftRgb(au.c1, b), Boolean(isLight), b);
    ctx.save();
    roundRectPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();

    const auraPulse = 0.24 + 0.14 * Math.sin(tm * 1.9 + au.seed) * SHIMMER;
    fillRadialHalo(ctx, cx, cy, s * 0.48, [
      [0, rgbA(au.c1, auraPulse * b)],
      [0.55, rgbA(au.c2, auraPulse * 0.45 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    ctx.save();
    ctx.translate(cx, cy);
    const gc = makeGlassPainter(ctx, s, tm, au.seed, b);
    if (tier === 'octagram') drawOctagram(ctx, s, tm, gc, au);
    else if (tier === 'opus') drawRose(ctx, s, tm, gc, au);
    else if (tier === 'lancet') drawLancet(ctx, s, gc, au);
    else if (tier === 'sonnet') drawTrefoil(ctx, s, gc, au);
    else drawOculus(ctx, s, gc, au);
    ctx.restore();
    ctx.restore();
    return true;
  }

  function drawQuasar(ctx, s, t, isLight, bright) {
    if (!hasFullCtx(ctx)) return false;
    const b = clamp(Number(bright) > 0 ? Number(bright) : 1, 0.2, 2.0);
    const tm = Number.isFinite(t) ? t : 0;
    const cx = s * 0.5;
    const cy = s * 0.5;
    const gold = [245, 178, 52];
    const goldHi = [254, 232, 138];
    const core = [255, 252, 240];
    const sky = [96, 185, 255];
    const iris = [148, 128, 255];

    drawWhisperHousing(ctx, s, liftRgb(gold, b), Boolean(isLight), b);
    ctx.save();
    roundRectPath(ctx, s * 0.042, s * 0.042, s * 0.916, s * 0.916, s * 0.19);
    ctx.clip();

    fillRadialHalo(ctx, cx, cy, s * 0.46, [
      [0, rgbA(gold, (0.34 + 0.06 * Math.sin(tm * 2.2)) * b)],
      [0.5, rgbA(sky, 0.15 * b)],
      [1, 'rgba(0,0,0,0)'],
    ]);

    ctx.save();
    ctx.translate(cx, cy);
    ctx.rotate(-0.52);
    for (let di = 0; di < 2; di += 1) {
      const dir = di === 0 ? -1 : 1;
      const jLen = s * (0.43 + 0.025 * Math.sin(tm * 3.1 + dir));
      const jg = ctx.createLinearGradient(0, 0, 0, dir * jLen);
      jg.addColorStop(0, rgbA(core, 0.98));
      jg.addColorStop(0.28, rgbA(sky, 0.76));
      jg.addColorStop(0.7, rgbA(iris, 0.28));
      jg.addColorStop(1, 'rgba(0,0,0,0)');
      ctx.fillStyle = jg;
      ctx.beginPath();
      ctx.moveTo(-s * 0.022, 0); ctx.lineTo(s * 0.022, 0);
      ctx.lineTo(s * 0.056, dir * jLen); ctx.lineTo(-s * 0.056, dir * jLen);
      ctx.closePath();
      ctx.fill();
    }

    const rx = s * 0.36;
    const ry = s * 0.105;
    ctx.strokeStyle = rgbA(gold, 0.68);
    ctx.lineWidth = Math.max(2.0, s * 0.055);
    ctx.beginPath(); ctx.ellipse(0, 0, rx, ry, 0, Math.PI, TWO_PI); ctx.stroke();
    ctx.strokeStyle = rgbA(goldHi, 0.92);
    ctx.lineWidth = Math.max(1.0, s * 0.022);
    ctx.beginPath(); ctx.ellipse(0, 0, rx * 0.78, ry * 0.78, 0, Math.PI, TWO_PI); ctx.stroke();

    const pAng = tm * 2.1;
    if (Math.sin(pAng) < 0) {
      drawSparkle(ctx, Math.cos(pAng) * rx * 0.9, Math.sin(pAng) * ry * 0.9, Math.max(1.5, s * 0.055), 0.75, goldHi);
    }

    const er = s * 0.145;
    ctx.strokeStyle = rgbA(goldHi, 0.90);
    ctx.lineWidth = Math.max(1.1, s * 0.024);
    ctx.beginPath(); ctx.arc(0, 0, er, 0, TWO_PI); ctx.stroke();
    ctx.fillStyle = '#04050a';
    ctx.beginPath(); ctx.arc(0, 0, er * 0.82, 0, TWO_PI); ctx.fill();

    const shift = Math.sin(tm * 1.4) * 0.14;
    const fg = ctx.createLinearGradient(-rx, 0, rx, 0);
    fg.addColorStop(0, rgbA(gold, 0.38));
    fg.addColorStop(clamp(0.32 + shift, 0.12, 0.80), rgbA(core, 0.99));
    fg.addColorStop(clamp(0.68 + shift * 0.5, 0.25, 0.92), rgbA(goldHi, 0.96));
    fg.addColorStop(1, rgbA(gold, 0.42));
    ctx.strokeStyle = fg;
    ctx.lineWidth = Math.max(2.4, s * 0.064);
    ctx.lineCap = 'round';
    ctx.beginPath(); ctx.ellipse(0, 0, rx, ry, 0, 0.05, Math.PI - 0.05); ctx.stroke();
    ctx.strokeStyle = rgbA(core, 0.96);
    ctx.lineWidth = Math.max(1.0, s * 0.022);
    ctx.beginPath(); ctx.ellipse(0, 0, rx * 0.86, ry * 0.86, 0, 0.15, Math.PI - 0.15); ctx.stroke();

    if (Math.sin(pAng) >= 0) {
      drawSparkle(ctx, Math.cos(pAng) * rx * 0.9, Math.sin(pAng) * ry * 0.9, Math.max(1.8, s * 0.068), 0.95, core);
    }
    ctx.restore();
    ctx.restore();
    return true;
  }

  function drawBolt(ctx, cx, cy, s, c1, c2, core, coreHex, isLite) {
    if (!ctx || typeof ctx.createRadialGradient !== 'function' || typeof ctx.createLinearGradient !== 'function') return false;
    const sc = isLite ? 0.70 : 1.02;
    const w = s * (isLite ? 0.27 : 0.36) * sc;
    const h = s * 0.56 * sc;
    const x0 = cx - w * 0.5;
    const y0 = cy - h * 0.5;
    const ga = isLite ? 0.68 : 1.0;

    fillRadialHalo(ctx, cx, cy, s * 0.34 * sc, [
      [0, rgbA(core, 0.88 * ga)],
      [0.42, rgbA(c2, 0.50 * ga)],
      [0.75, rgbA(c1, 0.18 * ga)],
      [1, rgbA(c1, 0)],
    ]);
    ctx.beginPath();
    if (isLite) {
      ctx.moveTo(x0 + 0.62 * w, y0);
      ctx.lineTo(x0 + 0.04 * w, y0 + 0.52 * h);
      ctx.lineTo(x0 + 0.44 * w, y0 + 0.52 * h);
      ctx.lineTo(x0 + 0.28 * w, y0 + h);
      ctx.lineTo(x0 + 0.96 * w, y0 + 0.44 * h);
      ctx.lineTo(x0 + 0.54 * w, y0 + 0.44 * h);
    } else {
      ctx.moveTo(x0 + 0.58 * w, y0);
      ctx.lineTo(x0, y0 + 0.56 * h);
      ctx.lineTo(x0 + 0.45 * w, y0 + 0.56 * h);
      ctx.lineTo(x0 + 0.36 * w, y0 + h);
      ctx.lineTo(x0 + w, y0 + 0.42 * h);
      ctx.lineTo(x0 + 0.54 * w, y0 + 0.42 * h);
    }
    ctx.closePath();
    const grad = ctx.createLinearGradient(cx, y0, cx, y0 + h);
    grad.addColorStop(0, coreHex);
    grad.addColorStop(0.5, rgbA(c2, 0.98));
    grad.addColorStop(1, rgbA(c1, 0.94));
    ctx.fillStyle = grad;
    ctx.fill();
    ctx.lineWidth = Math.max(0.5, s * 0.018);
    ctx.strokeStyle = rgbA(core, 0.84);
    ctx.stroke();
    return true;
  }

  function drawCornerFold(ctx, s, accentRgb) {
    if (!ctx || typeof ctx.beginPath !== 'function' || typeof ctx.clip !== 'function') return false;
    const ac = Array.isArray(accentRgb) ? accentRgb : cachedHex(accentRgb || '#fbbf24');
    const pad = s * 0.035;
    const leg = s * 0.34;
    ctx.save();
    roundRectPath(ctx, pad, pad, s - pad * 2, s - pad * 2, s * 0.20);
    ctx.clip();
    ctx.fillStyle = rgbA(ac, 0.94);
    ctx.beginPath();
    ctx.moveTo(s - pad - leg, pad);
    ctx.lineTo(s - pad, pad);
    ctx.lineTo(s - pad, pad + leg);
    ctx.closePath();
    ctx.fill();
    ctx.strokeStyle = '#fffbeb';
    ctx.lineWidth = Math.max(0.7, s * 0.016);
    ctx.beginPath();
    ctx.moveTo(s - pad - leg, pad);
    ctx.lineTo(s - pad, pad + leg);
    ctx.stroke();
    if (s >= 24) {
      const px = s - pad - leg * 0.30;
      const py = pad + leg * 0.30;
      const pr = s * 0.044;
      ctx.strokeStyle = '#090c14';
      ctx.lineWidth = Math.max(1.0, s * 0.025);
      ctx.lineCap = 'round';
      ctx.beginPath();
      ctx.moveTo(px - pr, py); ctx.lineTo(px + pr, py);
      ctx.moveTo(px, py - pr); ctx.lineTo(px, py + pr);
      ctx.stroke();
    }
    ctx.restore();
    return true;
  }

  const api = {
    draw: drawCathedral,
    drawQuasar,
    drawBolt,
    drawCornerFold,
    isCathedralKey: (k) => Boolean(CP.canonical_tier(_cu(String(k || '').toLowerCase(), 32))),
  };
  N._graphCathedral = api;
  N.cathedral = api;
})(window);
