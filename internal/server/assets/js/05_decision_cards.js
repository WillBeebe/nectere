/* BEGIN faric app -experimental-app -profile js -global __nectereDecisionCardsPolicy 05_decision_cards_policy.fari */
// Source SHA256: 732c8a151b05a1f7e3bd5037f63a1e6e3e17927f7d98315d70fffd659e35cb7d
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

const _FARI_SCH_0 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_2 = {"kind":"Utf8","min":0,"max":64};
const _FARI_SCH_3 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":16384};
const _FARI_SCH_5 = {"kind":"Utf8","min":0,"max":8192};
const _FARI_SCH_6 = {"kind":"Utf8","min":0,"max":1024};
const _FARI_SCH_7 = {"kind":"Int32"};
const _FARI_SCH_8 = {"kind":"Bool"};
const _FARI_SCH_9 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_10 = {"kind":"Utf8","min":0,"max":256};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["RedactResult"] = {"kind":"Record","name":"RedactResult","fields":[{"name":"text","jsonName":"text","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16384}},{"name":"redacted","jsonName":"redacted","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"overflowed","jsonName":"overflowed","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["DispositionStatusMeta"] = {"kind":"Record","name":"DispositionStatusMeta","fields":[{"name":"status","jsonName":"status","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"pill_class","jsonName":"pill_class","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"default_reason","jsonName":"default_reason","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"default_summary","jsonName":"default_summary","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}}]};
_FARI_TYPES["MissedMetricDecision"] = {"kind":"Record","name":"MissedMetricDecision","fields":[{"name":"is_unknown_total","jsonName":"is_unknown_total","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"pill_class","jsonName":"pill_class","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"unknown_label","jsonName":"unknown_label","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":32}},{"name":"is_exact_zero","jsonName":"is_exact_zero","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"prefix_ge","jsonName":"prefix_ge","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["ChartBarCoords"] = {"kind":"Record","name":"ChartBarCoords","fields":[{"name":"bx","jsonName":"bx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"bar_w","jsonName":"bar_w","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"cx","jsonName":"cx","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y_active","jsonName":"y_active","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"h_active","jsonName":"h_active","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y_pending","jsonName":"y_pending","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"h_pending","jsonName":"h_pending","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"y_draining","jsonName":"y_draining","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"h_draining","jsonName":"h_draining","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"ready_y","jsonName":"ready_y","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"target_y","jsonName":"target_y","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function dimension_label(dim_key) {
  dim_key = _fariValidate(_FARI_SCH_0, dim_key, "dim_key");
  const _fari_ms_1 = dim_key;
  let _fari_mr_2 = undefined;
  let _fari_mmatched_3 = false;
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "workforce")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Workforce";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "graph")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Graph";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "progress")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Progress";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "resources")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Resources";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "models")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Models";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "verification")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Verification";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "cooperation")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Cooperation";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "completion")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "Completion";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (true) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = dim_key;
      }
    }
  }
  if (!_fari_mmatched_3) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_2;
}

function disposition_pill(status) {
  status = _fariValidate(_FARI_SCH_0, status, "status");
  const _fari_ms_4 = status;
  let _fari_mr_5 = undefined;
  let _fari_mmatched_6 = false;
  if (!_fari_mmatched_6) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_4, "act")) {
      if (true) {
        _fari_mmatched_6 = true;
        _fari_mr_5 = "pill-active";
      }
    }
  }
  if (!_fari_mmatched_6) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_4, "keep")) {
      if (true) {
        _fari_mmatched_6 = true;
        _fari_mr_5 = "pill-ok";
      }
    }
  }
  if (!_fari_mmatched_6) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_4, "blocked")) {
      if (true) {
        _fari_mmatched_6 = true;
        _fari_mr_5 = "pill-warn";
      }
    }
  }
  if (!_fari_mmatched_6) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_4, "unknown")) {
      if (true) {
        _fari_mmatched_6 = true;
        _fari_mr_5 = "pill-err";
      }
    }
  }
  if (!_fari_mmatched_6) {
    if (true) {
      if (true) {
        _fari_mmatched_6 = true;
        _fari_mr_5 = "";
      }
    }
  }
  if (!_fari_mmatched_6) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_5;
}

function disposition_meta(raw_status) {
  raw_status = _fariValidate(_FARI_SCH_0, raw_status, "raw_status");
  const _fari_call_7 = disposition_pill(raw_status);
  const pill = _fari_call_7;
  const _fari_op_8 = pill;
  let _fari_if_9;
  if (!_fariEqTyped(_FARI_SCH_1, _fari_op_8, "")) {
    const _fari_op_10 = raw_status;
    _fari_if_9 = _fariStrByteSlice(_fari_op_10, 0n, 16n, 16, "plain", null);
  } else {
    _fari_if_9 = "unknown";
  }
  const st = _fari_if_9;
  const _fari_op_11 = st;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_11, "unknown")) {
    const _fari_rec_12 = _fariBrand("record", { status: "unknown", pill_class: "pill-err", default_reason: "missing_evidence", default_summary: "evidence missing" });
    return _fari_rec_12;
  }
  const _fari_op_13 = st;
  const _fari_call_14 = disposition_pill(st);
  const _fari_op_15 = _fari_call_14;
  const _fari_rec_16 = _fariBrand("record", { status: _fari_op_13, pill_class: _fari_op_15, default_reason: "no_change", default_summary: "" });
  return _fari_rec_16;
}

function card_stripe_class(status) {
  status = _fariValidate(_FARI_SCH_0, status, "status");
  const _fari_ms_17 = status;
  let _fari_mr_18 = undefined;
  let _fari_mmatched_19 = false;
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "act")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "stripe-active";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "keep")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "stripe-ok";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "blocked")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "stripe-warn";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_17, "unknown")) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "stripe-err";
      }
    }
  }
  if (!_fari_mmatched_19) {
    if (true) {
      if (true) {
        _fari_mmatched_19 = true;
        _fari_mr_18 = "stripe-muted";
      }
    }
  }
  if (!_fari_mmatched_19) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_18;
}

function is_forbidden_raw_key(key) {
  key = _fariValidate(_FARI_SCH_2, key, "key");
  const _fari_ms_20 = key;
  let _fari_mr_21 = undefined;
  let _fari_mmatched_22 = false;
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "prompt")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "prompts")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "transcript")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "transcripts")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "private_deliberation")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "deliberation")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "raw_args")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "raw_cwd")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "host_path")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (_fariEqTyped(_FARI_SCH_2, _fari_ms_20, "user_email")) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = true;
      }
    }
  }
  if (!_fari_mmatched_22) {
    if (true) {
      if (true) {
        _fari_mmatched_22 = true;
        _fari_mr_21 = false;
      }
    }
  }
  if (!_fari_mmatched_22) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_21;
}

function is_valid_sha256_hex(s) {
  s = _fariValidate(_FARI_SCH_3, s, "s");
  return _fariRegexMatch("^[0-9a-f]{64}$", s, 128, 256);
}

function normalize_ws_control(raw) {
  try {
    const _fari_op_23 = raw;
    const r0 = _fariRegexReplace("[\\u{0}-\\u{8}\\u{b}-\\u{c}\\u{e}-\\u{1f}\\u{7f}]", _fari_op_23, " ", 8192, 16384, 16384, "result", null);
    const s0 = _fariProp(r0);
    const _fari_op_24 = s0;
    const r1 = _fariRegexReplace("[\\u{9}-\\u{a}\\u{c}-\\u{d} ]+", _fari_op_24, " ", 16384, 32768, 16384, "result", null);
    const s1 = _fariProp(r1);
    return _fariOk(_fariStrTrim(s1, 16384, "plain", null));
  } catch (_p) {
    if (_p instanceof _FariPropagate) return _fariErr(_p.error);
    throw _p;
  }
}

function redact_public_text_res(raw, fallback) {
  try {
    const _fari_call_25 = normalize_ws_control(raw);
    const cleaned = _fariProp(_fari_call_25);
    const _fari_op_26 = cleaned;
    if (_fariEqTyped(_FARI_SCH_4, _fari_op_26, "")) {
      const _fari_op_27 = _fariStrConcat("", fallback, 16384, "plain", null);
      const _fari_rec_28 = _fariBrand("record", { text: _fari_op_27, redacted: false, overflowed: false });
      return _fariOk(_fari_rec_28);
    }
    const _fari_op_29 = cleaned;
    const r1 = _fariRegexReplace("\\b(?:[Pp][Rr][Oo][Mm][Pp][Tt]|[Tt][Rr][Aa][Nn][Ss\\u{17f}][Cc][Rr][Ii][Pp][Tt]|[Pp][Rr][Ii][Vv][Aa][Tt][Ee]_[Dd][Ee][Ll][Ii][Bb][Ee][Rr][Aa][Tt][Ii][Oo][Nn]|[Dd][Ee][Ll][Ii][Bb][Ee][Rr][Aa][Tt][Ii][Oo][Nn]|[Ss\\u{17f}][Yy][Ss\\u{17f}][Tt][Ee][Mm]_[Pp][Rr][Oo][Mm][Pp][Tt]|[Aa][Uu][Tt][Hh][Oo][Rr][Ii][Zz][Aa][Tt][Ii][Oo][Nn]|[Cc][Oo][Oo][Kk\\u{212a}][Ii][Ee])[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*:[\\u{9}-\\u{a}\\u{c}-\\u{d} ]*[\\u{0}-\\u{9}\\u{b}-\\u{d7ff}\\u{e000}-\\u{10ffff}]*", _fari_op_29, "[redacted]", 16384, 32768, 16384, "result", null);
    const s1 = _fariProp(r1);
    const _fari_op_30 = s1;
    const r2 = _fariRegexReplace("\\b(?:sk-[\\-0-9A-Z_a-z]{12,}|gh[o-pr-su]_[0-9A-Z_a-z]{12,}|AIza[\\-0-9A-Z_a-z]{16,}|Bearer[\\u{9}-\\u{a}\\u{c}-\\u{d} ]+[\\--.0-9A-Z_a-z]{8,})\\b", _fari_op_30, "[redacted-token]", 16384, 32768, 16384, "result", null);
    const s2 = _fariProp(r2);
    const _fari_op_31 = s2;
    const r3 = _fariRegexReplace("\\b[%+\\--.0-9A-Z_a-z]+@[\\--.0-9A-Za-z]+\\.[A-Za-z]{2,}\\b", _fari_op_31, "[redacted-email]", 16384, 32768, 16384, "result", null);
    const s3 = _fariProp(r3);
    const _fari_op_32 = s3;
    const r4 = _fariRegexReplace("\\b[Ss\\u{17f}][Ww][Mm]-[\\-0-9A-Z_a-z\\u{17f}\\u{212a}]{4,}\\b", _fari_op_32, "[redacted-swarm]", 16384, 32768, 16384, "result", null);
    const s4 = _fariProp(r4);
    const _fari_op_33 = s4;
    const r5 = _fariRegexReplace("\\b[Cc][Oo][Nn][Vv]:[\\--.0-:A-Z_a-z\\u{17f}\\u{212a}]+\\b", _fari_op_33, "[redacted-conv]", 16384, 32768, 16384, "result", null);
    const s5 = _fariProp(r5);
    const _fari_op_34 = s5;
    const r6 = _fariRegexReplace("\\b[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}\\b", _fari_op_34, "[redacted-id]", 16384, 32768, 16384, "result", null);
    const s6 = _fariProp(r6);
    const _fari_op_35 = s6;
    const r7 = _fariRegexReplace("\\b[A-Za-z]:\\\\[\\u{0}-\\u{8}\\u{b}\\u{e}-\\u{1f}!#-&(-\\u{d7ff}\\u{e000}-\\u{10ffff}]+", _fari_op_35, "[redacted-path]", 16384, 32768, 16384, "result", null);
    const s7 = _fariProp(r7);
    const _fari_op_36 = s7;
    const r8 = _fariRegexReplace("(^|[\\u{9}-\\u{a}\\u{c}-\\u{d} \"'-(=])\\/(?:usr|home|Users|var|tmp|etc|opt|google|mnt|srv|root)\\/[\\u{0}-\\u{8}\\u{b}\\u{e}-\\u{1f}!#-&(*-\\u{d7ff}\\u{e000}-\\u{10ffff}]+", _fari_op_36, "${1}[redacted-path]", 16384, 32768, 16384, "result", null);
    const s8 = _fariProp(r8);
    const _fari_op_37 = s1;
    let _fari_or_38 = true;
    if (!(!_fariEqTyped(_FARI_SCH_4, _fari_op_37, cleaned))) {
      const _fari_op_39 = s2;
      _fari_or_38 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_39, s1));
    }
    let _fari_or_40 = true;
    if (!(_fari_or_38)) {
      const _fari_op_41 = s3;
      _fari_or_40 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_41, s2));
    }
    let _fari_or_42 = true;
    if (!(_fari_or_40)) {
      const _fari_op_43 = s4;
      _fari_or_42 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_43, s3));
    }
    let _fari_or_44 = true;
    if (!(_fari_or_42)) {
      const _fari_op_45 = s5;
      _fari_or_44 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_45, s4));
    }
    let _fari_or_46 = true;
    if (!(_fari_or_44)) {
      const _fari_op_47 = s6;
      _fari_or_46 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_47, s5));
    }
    let _fari_or_48 = true;
    if (!(_fari_or_46)) {
      const _fari_op_49 = s7;
      _fari_or_48 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_49, s6));
    }
    let _fari_or_50 = true;
    if (!(_fari_or_48)) {
      const _fari_op_51 = s8;
      _fari_or_50 = Boolean(!_fariEqTyped(_FARI_SCH_4, _fari_op_51, s7));
    }
    const any_redacted = _fari_or_50;
    const trimmed = _fariStrTrim(s8, 16384, "plain", null);
    const _fari_op_52 = trimmed;
    if (_fariEqTyped(_FARI_SCH_4, _fari_op_52, "")) {
      const _fari_op_53 = _fariStrConcat("", fallback, 16384, "plain", null);
      const _fari_op_54 = any_redacted;
      const _fari_rec_55 = _fariBrand("record", { text: _fari_op_53, redacted: _fari_op_54, overflowed: false });
      return _fariOk(_fari_rec_55);
    }
    const _fari_op_56 = trimmed;
    const _fari_op_57 = any_redacted;
    const _fari_rec_58 = _fariBrand("record", { text: _fari_op_56, redacted: _fari_op_57, overflowed: false });
    return _fariOk(_fari_rec_58);
  } catch (_p) {
    if (_p instanceof _FariPropagate) return _fariErr(_p.error);
    throw _p;
  }
}

function redact_public_text(raw, fallback) {
  raw = _fariValidate(_FARI_SCH_5, raw, "raw");
  fallback = _fariValidate(_FARI_SCH_6, fallback, "fallback");
  const _fari_op_59 = raw;
  const _fari_call_60 = redact_public_text_res(_fari_op_59, fallback);
  const _fari_ms_61 = _fari_call_60;
  let _fari_mr_62 = undefined;
  let _fari_mmatched_63 = false;
  if (!_fari_mmatched_63) {
    if (_fari_ms_61 && (_fariBrandOf(_fari_ms_61) === "result" || _fariBrandOf(_fari_ms_61) === undefined) && _fari_ms_61.ok === true) {
      const res = _fari_ms_61.value;
      if (true) {
        _fari_mmatched_63 = true;
        _fari_mr_62 = res;
      }
    }
  }
  if (!_fari_mmatched_63) {
    if (_fari_ms_61 && (_fariBrandOf(_fari_ms_61) === "result" || _fariBrandOf(_fari_ms_61) === undefined) && _fari_ms_61.ok === false) {
      if (true) {
        _fari_mmatched_63 = true;
        const _fari_rec_64 = _fariBrand("record", { text: "", redacted: false, overflowed: true });
        _fari_mr_62 = _fari_rec_64;
      }
    }
  }
  if (!_fari_mmatched_63) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_62;
}

function classify_card_overall_status(unknown_count, has_act, blocked_count, total_blockers) {
  unknown_count = _fariValidate(_FARI_SCH_7, unknown_count, "unknown_count");
  has_act = _fariValidate(_FARI_SCH_8, has_act, "has_act");
  blocked_count = _fariValidate(_FARI_SCH_7, blocked_count, "blocked_count");
  total_blockers = _fariValidate(_FARI_SCH_7, total_blockers, "total_blockers");
  const _fari_op_65 = unknown_count;
  if ((_fariCmpTyped(_FARI_SCH_7, _fari_op_65, 0) > 0)) {
    return "unknown";
  }
  if (has_act) {
    return "act";
  }
  const _fari_op_66 = blocked_count;
  let _fari_or_67 = true;
  if (!((_fariCmpTyped(_FARI_SCH_7, _fari_op_66, 0) > 0))) {
    const _fari_op_68 = total_blockers;
    _fari_or_67 = Boolean((_fariCmpTyped(_FARI_SCH_7, _fari_op_68, 0) > 0));
  }
  if (_fari_or_67) {
    return "blocked";
  }
  return "keep";
}

function should_filter_outcome(forecast_separated, is_forecast, kind, has_forecast_ref, has_unchosen) {
  forecast_separated = _fariValidate(_FARI_SCH_8, forecast_separated, "forecast_separated");
  is_forecast = _fariValidate(_FARI_SCH_8, is_forecast, "is_forecast");
  kind = _fariValidate(_FARI_SCH_0, kind, "kind");
  has_forecast_ref = _fariValidate(_FARI_SCH_8, has_forecast_ref, "has_forecast_ref");
  has_unchosen = _fariValidate(_FARI_SCH_8, has_unchosen, "has_unchosen");
  let _fari_or_69 = true;
  if (!((!(forecast_separated)))) {
    _fari_or_69 = Boolean(is_forecast);
  }
  let _fari_or_70 = true;
  if (!(_fari_or_69)) {
    const _fari_op_71 = kind;
    _fari_or_70 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_71, "forecast"));
  }
  let _fari_or_72 = true;
  if (!(_fari_or_70)) {
    _fari_or_72 = Boolean(has_forecast_ref);
  }
  let _fari_or_73 = true;
  if (!(_fari_or_72)) {
    _fari_or_73 = Boolean(has_unchosen);
  }
  return _fari_or_73;
}

function classify_missed_metric(has_total, total_val, has_unknown_gaps) {
  has_total = _fariValidate(_FARI_SCH_8, has_total, "has_total");
  total_val = _fariValidate(_FARI_SCH_9, total_val, "total_val");
  has_unknown_gaps = _fariValidate(_FARI_SCH_8, has_unknown_gaps, "has_unknown_gaps");
  if ((!(has_total))) {
    const _fari_rec_74 = _fariBrand("record", { is_unknown_total: true, pill_class: "pill-warn", unknown_label: "Unknown (not zero)", is_exact_zero: false, prefix_ge: false });
    return _fari_rec_74;
  }
  let _fari_if_75;
  if (has_unknown_gaps) {
    _fari_if_75 = "pill-warn";
  } else {
    const _fari_op_76 = total_val;
    let _fari_if_77;
    if (_fariFloatRel(">", _fari_op_76, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
      _fari_if_77 = "pill-info";
    } else {
      _fari_if_77 = "pill-ok";
    }
    _fari_if_75 = _fari_if_77;
  }
  const pill = _fari_if_75;
  const _fari_op_78 = pill;
  const _fari_op_79 = total_val;
  let _fari_and_80 = false;
  if (_fariFloatRel("==", _fari_op_79, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_and_80 = Boolean((!(has_unknown_gaps)));
  }
  const _fari_op_81 = _fari_and_80;
  const _fari_rec_82 = _fariBrand("record", { is_unknown_total: false, pill_class: _fari_op_78, unknown_label: "", is_exact_zero: _fari_op_81, prefix_ge: false });
  return _fari_rec_82;
}

function safe_dom_token(raw) {
  raw = _fariValidate(_FARI_SCH_10, raw, "raw");
  const _fari_op_83 = raw;
  let _fari_if_84;
  if (_fariEqTyped(_FARI_SCH_10, _fari_op_83, "")) {
    _fari_if_84 = "item";
  } else {
    _fari_if_84 = raw;
  }
  const src = _fari_if_84;
  const _fari_op_85 = src;
  const rep = _fariRegexReplace("[\\u{0}-,.-/:-@\\[-\\^`{-\\u{d7ff}\\u{e000}-\\u{10ffff}]+", _fari_op_85, "-", 256, 512, 513, "plain", null);
  const _fari_op_86 = rep;
  const sliced = _fariStrByteSlice(_fari_op_86, 0n, 64n, 64, "plain", null);
  const _fari_op_87 = sliced;
  let _fari_if_88;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_87, "")) {
    _fari_if_88 = "item";
  } else {
    _fari_if_88 = sliced;
  }
  return _fari_if_88;
}

function card_attention_matches(has_unknown, total_blockers, blocked_dims_len, fallback) {
  has_unknown = _fariValidate(_FARI_SCH_8, has_unknown, "has_unknown");
  total_blockers = _fariValidate(_FARI_SCH_7, total_blockers, "total_blockers");
  blocked_dims_len = _fariValidate(_FARI_SCH_7, blocked_dims_len, "blocked_dims_len");
  fallback = _fariValidate(_FARI_SCH_8, fallback, "fallback");
  let _fari_or_89 = true;
  if (!(has_unknown)) {
    const _fari_op_90 = total_blockers;
    _fari_or_89 = Boolean((_fariCmpTyped(_FARI_SCH_7, _fari_op_90, 0) > 0));
  }
  let _fari_or_91 = true;
  if (!(_fari_or_89)) {
    const _fari_op_92 = blocked_dims_len;
    _fari_or_91 = Boolean((_fariCmpTyped(_FARI_SCH_7, _fari_op_92, 0) > 0));
  }
  let _fari_or_93 = true;
  if (!(_fari_or_91)) {
    _fari_or_93 = Boolean(fallback);
  }
  return _fari_or_93;
}

function action_pill_class(status) {
  status = _fariValidate(_FARI_SCH_0, status, "status");
  const _fari_op_94 = status;
  let _fari_or_95 = true;
  if (!(_fariEqTyped(_FARI_SCH_0, _fari_op_94, "rejected"))) {
    const _fari_op_96 = status;
    _fari_or_95 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_96, "stale"));
  }
  let _fari_if_97;
  if (_fari_or_95) {
    _fari_if_97 = "pill-err";
  } else {
    _fari_if_97 = "pill-info";
  }
  return _fari_if_97;
}

function outcome_pill_class(status) {
  status = _fariValidate(_FARI_SCH_0, status, "status");
  const _fari_op_98 = status;
  let _fari_if_99;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_98, "verified_progress")) {
    _fari_if_99 = "pill-ok";
  } else {
    _fari_if_99 = "pill-warn";
  }
  return _fari_if_99;
}

function compute_chart_bar_coords(active, starting, draining, ready_work, target_active, max_y_raw, idx, count) {
  active = _fariValidate(_FARI_SCH_7, active, "active");
  starting = _fariValidate(_FARI_SCH_7, starting, "starting");
  draining = _fariValidate(_FARI_SCH_7, draining, "draining");
  ready_work = _fariValidate(_FARI_SCH_7, ready_work, "ready_work");
  target_active = _fariValidate(_FARI_SCH_7, target_active, "target_active");
  max_y_raw = _fariValidate(_FARI_SCH_7, max_y_raw, "max_y_raw");
  idx = _fariValidate(_FARI_SCH_7, idx, "idx");
  count = _fariValidate(_FARI_SCH_7, count, "count");
  const w = _fariFloatGuard(360, "canonical", "reject");
  const h = _fariFloatGuard(96, "canonical", "reject");
  const pad = _fariFloatGuard(8, "canonical", "reject");
  const _fari_op_100 = h;
  const _fari_op_101 = pad;
  const inner_h = _fariFloatGuard((_fari_op_100) - (_fariFloatGuard((_fari_op_101) * (_fariFloatGuard(2, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_102 = count;
  let _fari_if_103;
  if ((_fariCmpTyped(_FARI_SCH_7, _fari_op_102, 1) > 0)) {
    _fari_if_103 = count;
  } else {
    _fari_if_103 = 1;
  }
  const denom_c = _fari_if_103;
  const _fari_op_104 = w;
  const _fari_op_105 = pad;
  const _fari_op_106 = _fariFloatGuard((_fari_op_104) - (_fariFloatGuard((_fari_op_105) * (_fariFloatGuard(2, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const step_w = _fariFloatDiv(_fari_op_106, _fariCastNumeric(denom_c, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject");
  const _fari_op_107 = step_w;
  const bw0 = _fariFloatGuard((_fari_op_107) * (_fariFloatGuard(0.6, "canonical", "reject")), "canonical", "reject");
  const _fari_op_108 = bw0;
  let _fari_if_109;
  if (_fariFloatRel("<", _fari_op_108, _fariFloatGuard(20, "canonical", "reject"), "canonical")) {
    _fari_if_109 = bw0;
  } else {
    _fari_if_109 = _fariFloatGuard(20, "canonical", "reject");
  }
  const bw1 = _fari_if_109;
  const _fari_op_110 = bw1;
  let _fari_if_111;
  if (_fariFloatRel(">", _fari_op_110, _fariFloatGuard(3, "canonical", "reject"), "canonical")) {
    _fari_if_111 = bw1;
  } else {
    _fari_if_111 = _fariFloatGuard(3, "canonical", "reject");
  }
  const bar_w = _fari_if_111;
  const _fari_op_112 = max_y_raw;
  let _fari_if_113;
  if ((_fariCmpTyped(_FARI_SCH_7, _fari_op_112, 1) > 0)) {
    _fari_if_113 = max_y_raw;
  } else {
    _fari_if_113 = 1;
  }
  const max_y = _fariCastNumeric(_fari_if_113, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_114 = pad;
  const _fari_op_115 = _fariCastNumeric(idx, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_116 = _fariFloatGuard((_fari_op_114) + (_fariFloatGuard((_fari_op_115) * (step_w), "canonical", "reject")), "canonical", "reject");
  const _fari_op_117 = step_w;
  const cx = _fariFloatGuard((_fari_op_116) + (_fariFloatGuard((_fari_op_117) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_118 = cx;
  const _fari_op_119 = bar_w;
  const bx = _fariFloatGuard((_fari_op_118) - (_fariFloatGuard((_fari_op_119) * (_fariFloatGuard(0.5, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_120 = h;
  const bot = _fariFloatGuard((_fari_op_120) - (pad), "canonical", "reject");
  const _fari_op_121 = _fariCastNumeric(active, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_122 = _fariFloatDiv(_fari_op_121, max_y, "canonical", "reject");
  const h_act = _fariFloatGuard((_fari_op_122) * (inner_h), "canonical", "reject");
  const _fari_op_123 = bot;
  const y_act = _fariFloatGuard((_fari_op_123) - (h_act), "canonical", "reject");
  const _fari_op_124 = h_act;
  let _fari_if_125;
  if (_fariFloatRel(">", _fari_op_124, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_125 = y_act;
  } else {
    _fari_if_125 = bot;
  }
  const y_after_act = _fari_if_125;
  const _fari_op_126 = _fariCastNumeric(starting, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_127 = _fariFloatDiv(_fari_op_126, max_y, "canonical", "reject");
  const h_pend = _fariFloatGuard((_fari_op_127) * (inner_h), "canonical", "reject");
  const _fari_op_128 = y_after_act;
  const y_pend = _fariFloatGuard((_fari_op_128) - (h_pend), "canonical", "reject");
  const _fari_op_129 = h_pend;
  let _fari_if_130;
  if (_fariFloatRel(">", _fari_op_129, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_130 = y_pend;
  } else {
    _fari_if_130 = y_after_act;
  }
  const y_after_pend = _fari_if_130;
  const _fari_op_131 = _fariCastNumeric(draining, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_132 = _fariFloatDiv(_fari_op_131, max_y, "canonical", "reject");
  const h_drain = _fariFloatGuard((_fari_op_132) * (inner_h), "canonical", "reject");
  const _fari_op_133 = y_after_pend;
  const y_drain = _fariFloatGuard((_fari_op_133) - (h_drain), "canonical", "reject");
  const _fari_op_134 = bot;
  const _fari_op_135 = _fariCastNumeric(ready_work, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_136 = _fariFloatDiv(_fari_op_135, max_y, "canonical", "reject");
  const ready_y = _fariFloatGuard((_fari_op_134) - (_fariFloatGuard((_fari_op_136) * (inner_h), "canonical", "reject")), "canonical", "reject");
  const _fari_op_137 = bot;
  const _fari_op_138 = _fariCastNumeric(target_active, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_139 = _fariFloatDiv(_fari_op_138, max_y, "canonical", "reject");
  const target_y = _fariFloatGuard((_fari_op_137) - (_fariFloatGuard((_fari_op_139) * (inner_h), "canonical", "reject")), "canonical", "reject");
  const _fari_op_140 = bx;
  const _fari_op_141 = bar_w;
  const _fari_op_142 = cx;
  const _fari_op_143 = y_act;
  const _fari_op_144 = h_act;
  const _fari_op_145 = y_pend;
  const _fari_op_146 = h_pend;
  const _fari_op_147 = y_drain;
  const _fari_op_148 = h_drain;
  const _fari_op_149 = ready_y;
  const _fari_rec_150 = _fariBrand("record", { bx: _fari_op_140, bar_w: _fari_op_141, cx: _fari_op_142, y_active: _fari_op_143, h_active: _fari_op_144, y_pending: _fari_op_145, h_pending: _fari_op_146, y_draining: _fari_op_147, h_draining: _fari_op_148, ready_y: _fari_op_149, target_y: target_y });
  return _fari_rec_150;
}

globalScope["__nectereDecisionCardsPolicy"] = Object.freeze({
  FariRuntimeError,
  dimension_label,
  disposition_pill,
  disposition_meta,
  card_stripe_class,
  is_forbidden_raw_key,
  is_valid_sha256_hex,
  redact_public_text,
  classify_card_overall_status,
  should_filter_outcome,
  classify_missed_metric,
  safe_dom_token,
  card_attention_matches,
  action_pill_class,
  outcome_pill_class,
  compute_chart_bar_coords,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

// Read-only Turn Loop Decision Cards & AuxPane Capacity Projection (Revision 5 §8.2).
// Strictly presentation-only: zero agent wakes, zero LLM calls, zero capacity grants.
// Mounts onto window.__nectere.decisionCards for standalone or AuxPane hosting.
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});

  const SCHEMA_VERSION = 'nectere/turnloop-decision-cards/v1';
  const P = root.__nectereDecisionCardsPolicy;
  const MAX_RETAINED_CARDS = 64;
  const MAX_TIMELINE_POINTS = 64;
  const MAX_DETAIL_CACHE = 24;
  const DEFAULT_PAGE_SIZE = 20;
  const PAGE_STEP = 20;
  const MAX_RENDERED_TEXT_CHARS = 2400;

  const EIGHT_DIMENSIONS = [
    'workforce', 'graph', 'progress', 'resources',
    'models', 'verification', 'cooperation', 'completion',
  ];

  const clampUtf8 = (v, max) => (N.fmt?._clampUtf8 ? N.fmt._clampUtf8(v, max) : String(v ?? '').slice(0, max));

  function redactPublicText(raw, fallback) {
    const fb = typeof fallback === 'string' ? clampUtf8(fallback, 1024) : '';
    if (raw === null || raw === undefined) return { text: fb, redacted: false };
    const s = String(raw);
    const clean = clampUtf8(s, 8192);
    if (clean.length === s.length) {
      const res = P.redact_public_text(clean, fb);
      if (!res.overflowed) return { text: res.text, redacted: res.redacted };
    }
    const r = P.redact_public_text(clampUtf8(s, 4096), fb);
    return { text: r.text || fb, redacted: true };
  }

  function redactCardText(raw) {
    if (raw === null || raw === undefined) return { text: '', redacted: false };
    const lines = String(raw).replace(/\r\n/g, '\n').split('\n').slice(0, 24);
    let anyRedacted = false;
    const cleanLines = lines.map((line) => {
      if (!line.trim()) return '';
      const r = redactPublicText(line, '[redacted]');
      if (r.redacted) anyRedacted = true;
      return r.text;
    });
    let joined = cleanLines.join('\n').trim();
    if (joined.length > MAX_RENDERED_TEXT_CHARS) {
      joined = joined.slice(0, MAX_RENDERED_TEXT_CHARS) + '...';
    }
    return { text: joined, redacted: anyRedacted };
  }

  function asInt(v, defVal) {
    const n = Number(v);
    return Number.isFinite(n) ? Math.trunc(n) : (defVal === undefined ? 0 : defVal);
  }

  function asNonNegInt(v, defVal) {
    const n = asInt(v, defVal);
    return n < 0 ? 0 : n;
  }

  function asNumOrNull(v) {
    if (v === null || v === undefined || v === '') return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }

  function cleanLabel(raw, defLabel) {
    return redactPublicText(raw, defLabel || '').text;
  }

  function hasForbiddenPayloadFields(obj, depth) {
    if (!obj || typeof obj !== 'object' || depth > 5) return false;
    if (Array.isArray(obj)) {
      return obj.some((item) => hasForbiddenPayloadFields(item, depth + 1));
    }
    const keys = Object.keys(obj);
    for (let i = 0; i < keys.length; i++) {
      if (P.is_forbidden_raw_key(clampUtf8(keys[i], 64))) return true;
      if (hasForbiddenPayloadFields(obj[keys[i]], depth + 1)) return true;
    }
    return false;
  }

  function normalizeEvidenceRefs(refs) {
    if (!Array.isArray(refs)) return [];
    const out = [];
    for (let i = 0; i < refs.length && out.length < 16; i++) {
      const ref = refs[i];
      if (!ref || typeof ref !== 'object') continue;
      const kind = cleanLabel(ref.kind, '');
      const refId = cleanLabel(ref.ref_id, '');
      if (!kind || !refId) continue;
      const item = { kind: kind, ref_id: refId };
      if (typeof ref.digest === 'string' && ref.digest.length === 64 && clampUtf8(ref.digest, 64) === ref.digest && P.is_valid_sha256_hex(ref.digest)) item.digest = ref.digest;
      out.push(item);
    }
    return out;
  }

  function normalizeDisposition(dimKey, raw) {
    const src = raw && typeof raw === 'object' ? raw : {};
    const meta = P.disposition_meta(clampUtf8(src.status, 32));
    const reason = cleanLabel(src.reason, meta.default_reason);
    const summaryRes = redactPublicText(src.summary, meta.default_summary || reason);
    return {
      dimension: dimKey,
      label: P.dimension_label(clampUtf8(dimKey, 32)),
      status: meta.status,
      reason: reason,
      limiting_dimension: cleanLabel(src.limiting_dimension, ''),
      reused_from_snapshot_id: cleanLabel(src.reused_from_snapshot_id, ''),
      summary: summaryRes.text,
      evidence_refs: normalizeEvidenceRefs(src.evidence_refs),
      client_redacted: summaryRes.redacted,
    };
  }

  function normalizeDispositions(rawDisps) {
    if (Array.isArray(rawDisps)) {
      const byDim = {};
      for (let i = 0; i < rawDisps.length; i++) {
        const d = rawDisps[i];
        if (d && typeof d.dimension === 'string') byDim[d.dimension] = d;
      }
      return EIGHT_DIMENSIONS.map((dim) => normalizeDisposition(dim, byDim[dim]));
    }
    const obj = rawDisps && typeof rawDisps === 'object' ? rawDisps : {};
    return EIGHT_DIMENSIONS.map((dim) => normalizeDisposition(dim, obj[dim]));
  }

  function normalizeBlockerCounts(raw) {
    const out = {};
    if (!raw || typeof raw !== 'object') return out;
    const keys = Object.keys(raw).sort();
    for (let i = 0; i < keys.length; i++) {
      const k = cleanLabel(keys[i], '');
      const cnt = asNonNegInt(raw[keys[i]], 0);
      if (k && cnt > 0) out[k] = cnt;
    }
    return out;
  }

  function normalizeCardItem(raw) {
    if (!raw || typeof raw !== 'object') return null;
    const cardRaw = raw.card && typeof raw.card === 'object' ? raw.card : raw;
    const wfRaw = cardRaw.workforce && typeof cardRaw.workforce === 'object' ? cardRaw.workforce : {};
    const decisionId = cleanLabel(raw.decision_id || cardRaw.decision_id, '');
    if (!decisionId) return null;

    const dispositions = normalizeDispositions(cardRaw.dispositions);
    const unknownDims = dispositions.filter((d) => d.status === 'unknown').map((d) => d.dimension);
    const blockedDims = dispositions.filter((d) => d.status === 'blocked').map((d) => d.dimension);
    const blockers = normalizeBlockerCounts(cardRaw.blocker_counts);
    const totalBlockers = Object.keys(blockers).reduce((acc, k) => acc + blockers[k], 0);
    const actionSummary = Array.isArray(cardRaw.action_summary)
      ? cardRaw.action_summary.slice(0, 16).map((s) => redactPublicText(s, '').text).filter(Boolean)
      : [];

    const pickInt = (a, b) => asNonNegInt(a !== undefined ? a : b, 0);
    const turnSequence = pickInt(raw.turn_sequence, cardRaw.turn_sequence);
    const active = pickInt(raw.active, wfRaw.active);
    const pendingLaunches = pickInt(raw.pending_launches, wfRaw.starting);
    const draining = pickInt(raw.draining, wfRaw.draining);
    const additionalOpenings = pickInt(raw.additional_openings, wfRaw.additional_openings);
    const targetActive = pickInt(raw.target_active, cardRaw.target_active);

    const unusedExpl = redactPublicText(cardRaw.unused_slots_explanation, '').text;
    const outcomeSummary = redactPublicText(
      raw.outcome_summary !== undefined ? raw.outcome_summary : cardRaw.outcome_summary,
      'pending observed outcomes'
    ).text;

    const overallStatus = P.classify_card_overall_status(
      unknownDims.length,
      dispositions.some((d) => d.status === 'act'),
      blockedDims.length,
      totalBlockers,
    );

    return {
      seq: pickInt(raw.seq, turnSequence),
      decision_id: decisionId,
      turn_sequence: turnSequence,
      phase: cleanLabel(raw.phase || cardRaw.phase, 'unknown'),
      policy_version: cleanLabel(raw.policy_version || cardRaw.policy_version, 'unknown'),
      fallback: Boolean(raw.fallback || cardRaw.fallback),
      active: active,
      pending_launches: pendingLaunches,
      draining: draining,
      additional_openings: additionalOpenings,
      ready_work_count: pickInt(raw.ready_work_count, cardRaw.ready_work_count),
      eligible_review_count: pickInt(raw.eligible_review_count, cardRaw.eligible_review_count),
      split_candidate_count: asNonNegInt(cardRaw.split_candidate_count, 0),
      target_active: targetActive,
      action_count: asNonNegInt(raw.action_count, actionSummary.length),
      no_change_reason: cleanLabel(raw.no_change_reason, ''),
      outcome_summary: outcomeSummary,
      unused_slots_explanation: unusedExpl,
      why_not_expanded: redactPublicText(raw.why_not_expanded, unusedExpl).text,
      rendered_text: redactCardText(raw.rendered_text).text,
      evaluated_at: cleanLabel(raw.evaluated_at, ''),
      has_unknown_checks: unknownDims.length > 0 || Boolean(raw.has_unknown_checks),
      unknown_dimensions: unknownDims,
      blocked_dimensions: blockedDims,
      blocker_counts: blockers,
      total_blockers: Math.max(asNonNegInt(raw.total_blockers, 0), totalBlockers),
      action_summary: actionSummary,
      dispositions: dispositions,
      overall_status: overallStatus,
      workforce: {
        desired: asNonNegInt(wfRaw.desired, targetActive),
        admitted: asNonNegInt(wfRaw.admitted, active + pendingLaunches),
        starting: pendingLaunches,
        active: active,
        parked: asNonNegInt(wfRaw.parked, 0),
        draining: draining,
        additional_openings: additionalOpenings,
        max_member_slots: asNonNegInt(wfRaw.max_member_slots, active + pendingLaunches + additionalOpenings),
      },
    };
  }

  function normalizeTimelinePoint(raw) {
    if (!raw || typeof raw !== 'object') return null;
    return {
      seq: asNonNegInt(raw.seq, 0),
      observed_at: cleanLabel(raw.observed_at, ''),
      phase: cleanLabel(raw.phase, ''),
      active: asNonNegInt(raw.active, 0),
      starting: asNonNegInt(raw.starting, 0),
      draining: asNonNegInt(raw.draining, 0),
      additional_openings: asNonNegInt(raw.additional_openings, 0),
      target_active: asNonNegInt(raw.target_active, 0),
      ready_work_count: asNonNegInt(raw.ready_work_count, 0),
      eligible_review_count: asNonNegInt(raw.eligible_review_count, 0),
      evaluation_latency_ms: Math.max(0, Number(raw.evaluation_latency_ms) || 0),
      fallback: Boolean(raw.fallback),
    };
  }

  function normalizeMissedParallelism(raw) {
    if (!raw || typeof raw !== 'object') {
      return {
        known: false, total_missed_task_seconds: null, exact_missed_task_seconds: 0,
        lower_bound_missed_task_seconds: 0, contains_lower_bound: false,
        known_interval_count: 0, known_interval_seconds: 0,
        unknown_interval_count: 0, unknown_interval_seconds: 0,
        has_unknown_gaps: true, current_latent_split_count: 0,
        max_latent_split_count: 0, blockers_by_reason: {},
      };
    }
    const total = asNumOrNull(raw.total_missed_task_seconds);
    const knownCount = asNonNegInt(raw.known_interval_count, 0);
    const unknownCount = asNonNegInt(raw.unknown_interval_count, 0);
    return {
      known: total !== null && knownCount > 0,
      total_missed_task_seconds: total,
      exact_missed_task_seconds: Math.max(0, Number(raw.exact_missed_task_seconds) || 0),
      lower_bound_missed_task_seconds: Math.max(0, Number(raw.lower_bound_missed_task_seconds) || 0),
      contains_lower_bound: Boolean(raw.contains_lower_bound),
      known_interval_count: knownCount,
      known_interval_seconds: Math.max(0, Number(raw.known_interval_seconds) || 0),
      unknown_interval_count: unknownCount,
      unknown_interval_seconds: Math.max(0, Number(raw.unknown_interval_seconds) || 0),
      has_unknown_gaps: Boolean(raw.has_unknown_gaps) || unknownCount > 0 || total === null,
      current_latent_split_count: asNonNegInt(raw.current_latent_split_count, 0),
      max_latent_split_count: asNonNegInt(raw.max_latent_split_count, 0),
      blockers_by_reason: normalizeBlockerCounts(raw.blockers_by_reason),
    };
  }

  function normalizePool(raw) {
    if (!raw || typeof raw !== 'object') return null;
    const p = raw.pressure && typeof raw.pressure === 'object' ? raw.pressure : {};
    return {
      known: Boolean(raw.known),
      pool_label: cleanLabel(raw.pool_label, 'local-pool'),
      owner_epoch: asNonNegInt(raw.owner_epoch, 0),
      pool_rev: asNonNegInt(raw.pool_rev, 0),
      running_count: asNonNegInt(raw.running_count, 0),
      starting_count: asNonNegInt(raw.starting_count, 0),
      draining_count: asNonNegInt(raw.draining_count, 0),
      queued_count: asNonNegInt(raw.queued_count, 0),
      quarantined_count: asNonNegInt(raw.quarantined_count, 0),
      free_cpu_milli: asNonNegInt(raw.free_cpu_milli, 0),
      free_memory_mib: asNonNegInt(raw.free_memory_mib, 0),
      cordoned: Boolean(raw.cordoned),
      cordon_reason: cleanLabel(raw.cordon_reason, ''),
      pressure: {
        cpu_pressure_high: Boolean(p.cpu_pressure_high),
        memory_pressure_high: Boolean(p.memory_pressure_high),
        pause_starts: Boolean(p.pause_starts),
      },
    };
  }

  function normalizeCoverageGaps(rawList) {
    if (!Array.isArray(rawList)) return [];
    const out = [];
    for (let i = 0; i < rawList.length && out.length < 16; i++) {
      const g = rawList[i];
      if (!g || typeof g !== 'object') continue;
      out.push({
        runtime: cleanLabel(g.runtime, 'unknown'),
        role: cleanLabel(g.role, 'unknown'),
        adapter_mode: cleanLabel(g.adapter_mode, ''),
        coverage_gap: Boolean(g.coverage_gap),
        gap_reason: cleanLabel(g.gap_reason, ''),
        missing_boundaries: Array.isArray(g.missing_boundaries)
          ? g.missing_boundaries.slice(0, 8).map((b) => cleanLabel(b, '')).filter(Boolean)
          : [],
        observed_turns: asNonNegInt(g.observed_turns, 0),
        evaluated_all_eight: asNonNegInt(g.evaluated_all_eight, 0),
        missing_hooks: asNonNegInt(g.missing_hooks, 0),
        sequence_gaps: asNonNegInt(g.sequence_gaps, 0),
      });
    }
    return out;
  }

  function mergeBoundedList(existing, incoming, maxItems, keyFn, cmpFn, keepTail) {
    const byKey = {};
    const combined = [];
    const pushItem = (item) => {
      if (!item) return;
      const k = keyFn(item);
      if (!k) return;
      if (Object.prototype.hasOwnProperty.call(byKey, k)) {
        combined[byKey[k]] = item;
        return;
      }
      byKey[k] = combined.length;
      combined.push(item);
    };
    if (Array.isArray(existing)) existing.forEach(pushItem);
    if (Array.isArray(incoming)) incoming.forEach(pushItem);
    combined.sort(cmpFn);
    const evicted = combined.length > maxItems ? combined.length - maxItems : 0;
    const items = evicted === 0
      ? combined
      : (keepTail ? combined.slice(combined.length - maxItems) : combined.slice(0, maxItems));
    return { items: items, evicted: evicted };
  }

  function mergeBoundedCards(existing, incoming, maxCards) {
    const res = mergeBoundedList(
      existing,
      incoming,
      maxCards > 0 ? maxCards : MAX_RETAINED_CARDS,
      (c) => c.decision_id,
      (a, b) => {
        if (a.seq !== b.seq) return b.seq - a.seq;
        if (a.turn_sequence !== b.turn_sequence) return b.turn_sequence - a.turn_sequence;
        return a.decision_id < b.decision_id ? 1 : (a.decision_id > b.decision_id ? -1 : 0);
      },
      false
    );
    return { cards: res.items, evicted: res.evicted };
  }

  function mergeBoundedTimeline(existing, incoming, maxPts) {
    return mergeBoundedList(
      existing,
      incoming,
      maxPts > 0 ? maxPts : MAX_TIMELINE_POINTS,
      (pt) => String(pt.seq) + '|' + pt.observed_at,
      (a, b) => a.seq - b.seq,
      true
    ).items;
  }

  function normalizePayload(raw, prevCommitted) {
    if (!raw || typeof raw !== 'object') throw new Error('decision cards payload must be an object');
    if (raw.read_only === false) throw new Error('refusing non-read-only decision card payload');
    if (raw.schema_version && raw.schema_version !== SCHEMA_VERSION) {
      throw new Error('unsupported decision card schema version: ' + String(raw.schema_version));
    }
    if (hasForbiddenPayloadFields(raw, 0)) throw new Error('rejected payload containing forbidden private field');

    const available = raw.available !== undefined ? Boolean(raw.available) : true;
    const sinceSeq = asNonNegInt(raw.since_seq, 0);
    const deltaTruncated = Boolean(raw.delta_truncated);
    const canAppendDelta = Boolean(
      prevCommitted && prevCommitted.available && available && sinceSeq > 0 && !deltaTruncated &&
      (!prevCommitted.swarm_cohort || !raw.swarm_cohort || prevCommitted.swarm_cohort === raw.swarm_cohort)
    );

    const incomingCards = Array.isArray(raw.cards) ? raw.cards.map(normalizeCardItem).filter(Boolean) : [];
    const latestCard = raw.latest_card ? normalizeCardItem(raw.latest_card) : null;
    if (latestCard && !incomingCards.some((c) => c.decision_id === latestCard.decision_id)) {
      incomingCards.unshift(latestCard);
    }

    const mergedCards = canAppendDelta
      ? mergeBoundedCards(prevCommitted.cards, incomingCards, MAX_RETAINED_CARDS)
      : mergeBoundedCards([], incomingCards, MAX_RETAINED_CARDS);

    const incomingTL = Array.isArray(raw.timeline) ? raw.timeline.map(normalizeTimelinePoint).filter(Boolean) : [];
    const mergedTL = canAppendDelta
      ? mergeBoundedTimeline(prevCommitted.timeline, incomingTL, MAX_TIMELINE_POINTS)
      : mergeBoundedTimeline([], incomingTL, MAX_TIMELINE_POINTS);

    return {
      schema_version: SCHEMA_VERSION,
      available: available,
      unavailable_reason: cleanLabel(raw.unavailable_reason, available ? '' : 'native_turn_loop_disabled'),
      read_only: true,
      swarm_cohort: cleanLabel(raw.swarm_cohort, ''),
      revision: asNonNegInt(raw.revision, mergedCards.cards[0]?.seq || 0),
      since_seq: sinceSeq,
      delta_truncated: deltaTruncated,
      timeline_truncated: Boolean(raw.timeline_truncated),
      history_bounded: true,
      history_limit: asNonNegInt(raw.history_limit, MAX_RETAINED_CARDS),
      retained_turn_count: Math.max(asNonNegInt(raw.retained_turn_count, 0), mergedCards.cards.length),
      retained_turn_cap: Math.max(asNonNegInt(raw.retained_turn_cap, 0), mergedCards.cards.length),
      evicted_turn_count: asNonNegInt(raw.evicted_turn_count, 0),
      client_evicted_count: (canAppendDelta ? asNonNegInt(prevCommitted.client_evicted_count, 0) : 0) + mergedCards.evicted,
      latest_card: latestCard || mergedCards.cards[0] || null,
      cards: mergedCards.cards,
      timeline: mergedTL,
      missed_parallelism: normalizeMissedParallelism(raw.missed_parallelism),
      pool: normalizePool(raw.pool),
      coverage_gaps: normalizeCoverageGaps(raw.coverage_gaps),
      forecasts_excluded: asNonNegInt(raw.forecasts_excluded, 0),
      held_out_excluded: asNonNegInt(raw.held_out_excluded, 0),
    };
  }

  function normalizeDetailPayload(raw) {
    if (!raw || typeof raw !== 'object') throw new Error('decision card detail must be an object');
    if (raw.read_only === false) throw new Error('refusing non-read-only decision card detail');
    if (raw.schema_version && raw.schema_version !== SCHEMA_VERSION) throw new Error('unsupported decision card detail schema');
    if (hasForbiddenPayloadFields(raw, 0)) throw new Error('rejected detail containing forbidden private field');

    const det = raw.detail && typeof raw.detail === 'object' ? raw.detail : raw;
    const baseCard = normalizeCardItem({
      seq: det.seq,
      decision_id: det.card?.decision_id,
      turn_sequence: det.card?.turn_sequence,
      phase: det.card?.phase,
      policy_version: det.card?.policy_version,
      fallback: det.card?.fallback,
      evaluated_at: det.evaluated_at,
      no_change_reason: det.no_change_reason,
      why_not_expanded: det.why_not_expanded,
      rendered_text: det.rendered_text,
      card: det.card || {},
    });
    if (!baseCard) throw new Error('decision card detail missing card identity');

    const actions = (Array.isArray(det.actions) ? det.actions : []).slice(0, 64).map((a, idx) => {
      const obj = a && typeof a === 'object' ? a : {};
      return {
        action_id: cleanLabel(obj.action_id, 'act-' + (idx + 1)),
        kind: cleanLabel(obj.kind, 'unknown'),
        dimension: cleanLabel(obj.dimension, 'workforce'),
        authority_mode: cleanLabel(obj.authority_mode, 'advisory'),
        reason: cleanLabel(obj.reason, 'no_change'),
        summary: redactPublicText(obj.summary, cleanLabel(obj.kind, 'action')).text,
        status: cleanLabel(obj.status, 'unknown'),
        status_reason: cleanLabel(obj.status_reason, ''),
        receipt_ref: cleanLabel(obj.receipt_ref, ''),
        pending_launch_count: asNonNegInt(obj.pending_launch_count, 0),
        evidence_refs: normalizeEvidenceRefs(obj.evidence_refs),
      };
    });

    const outcomesRaw = Array.isArray(det.outcomes) ? det.outcomes : [];
    const outcomes = [];
    let clientFilteredForecasts = 0;
    for (let i = 0; i < outcomesRaw.length && outcomes.length < 32; i++) {
      const o = outcomesRaw[i];
      if (!o || typeof o !== 'object') continue;
      const hasUnchosen = Array.isArray(o.unchosen_alternatives) && o.unchosen_alternatives.length > 0;
      if (P.should_filter_outcome(o.forecast_separated === true, o.is_forecast === true, clampUtf8(o.kind, 32), Boolean(o.forecast_ref), hasUnchosen)) {
        clientFilteredForecasts++;
        continue;
      }
      const vp = o.verified_progress && typeof o.verified_progress === 'object' ? o.verified_progress : {};
      const u = o.observed_usage && typeof o.observed_usage === 'object' ? o.observed_usage : null;
      outcomes.push({
        outcome_id: cleanLabel(o.outcome_id, 'out-' + (i + 1)),
        status: cleanLabel(o.status, 'inconclusive'),
        policy_version: cleanLabel(o.policy_version, 'unknown'),
        workload_class: cleanLabel(o.workload_class, ''),
        profile_id: cleanLabel(o.profile_id, ''),
        verified_progress: {
          accepted_outputs: asNonNegInt(vp.accepted_outputs, 0),
          verified_checkpoints: asNonNegInt(vp.verified_checkpoints, 0),
          unlocked_dependencies: asNonNegInt(vp.unlocked_dependencies, 0),
          resolved_uncertainties: asNonNegInt(vp.resolved_uncertainties, 0),
        },
        observed_usage: u
          ? { known: Boolean(u.known), peak_cpu_milli: asNonNegInt(u.peak_cpu_milli, 0), peak_memory_mib: asNonNegInt(u.peak_memory_mib, 0) }
          : { known: false, peak_cpu_milli: 0, peak_memory_mib: 0 },
        evidence_refs: normalizeEvidenceRefs(o.evidence_refs),
        recorded_at: cleanLabel(o.recorded_at, ''),
        forecast_separated: true,
      });
    }

    return {
      decision_id: baseCard.decision_id,
      seq: asNonNegInt(det.seq, baseCard.seq),
      evaluated_at: cleanLabel(det.evaluated_at, baseCard.evaluated_at),
      evaluation_latency_ms: Math.max(0, Number(det.evaluation_latency_ms) || 0),
      card: baseCard,
      dispositions: normalizeDispositions(det.dispositions || det.card?.dispositions),
      actions: actions,
      actions_truncated: Boolean(raw.actions_truncated),
      outcomes: outcomes,
      outcomes_truncated: Boolean(raw.outcomes_truncated),
      no_change_reason: cleanLabel(det.no_change_reason, ''),
      no_change_explanation: redactPublicText(det.no_change_explanation, '').text,
      why_not_expanded: redactPublicText(det.why_not_expanded, baseCard.why_not_expanded).text,
      rendered_text: redactCardText(det.rendered_text || baseCard.rendered_text).text,
      redacted_fields: asNonNegInt(det.redacted_fields, 0),
      snapshot_digest: cleanLabel(det.snapshot_digest, ''),
      pending_receipts: asNonNegInt(det.pending_receipts, 0),
      observed_outcomes: outcomes.length,
      forecasts_excluded: asNonNegInt(det.forecasts_excluded, 0) + clientFilteredForecasts,
      client_filtered_forecasts: clientFilteredForecasts,
    };
  }

  function computeChartSeries(committed) {
    if (!committed) return [];
    let pts = Array.isArray(committed.timeline) && committed.timeline.length > 0 ? committed.timeline : [];
    if (pts.length === 0 && Array.isArray(committed.cards) && committed.cards.length > 0) {
      pts = committed.cards.slice(0, MAX_TIMELINE_POINTS).slice().reverse().map((c) => ({
        seq: c.seq || c.turn_sequence,
        observed_at: c.evaluated_at,
        phase: c.phase,
        active: c.active,
        starting: c.pending_launches,
        draining: c.draining,
        additional_openings: c.additional_openings,
        target_active: c.target_active,
        ready_work_count: c.ready_work_count,
        eligible_review_count: c.eligible_review_count,
      }));
    }
    return pts.slice(-MAX_TIMELINE_POINTS);
  }

  function formatMissedMetric(mp) {
    if (!mp) return { label: 'Unknown', pillClass: 'pill-muted', detail: 'Missed parallelism telemetry unavailable.' };
    const hasTotal = mp.total_missed_task_seconds !== null && mp.total_missed_task_seconds !== undefined;
    const rawVal = hasTotal ? Number(mp.total_missed_task_seconds) : 0;
    const val = Number.isFinite(rawVal) ? rawVal : 0;
    const dec = P.classify_missed_metric(hasTotal, val, Boolean(mp.has_unknown_gaps));
    if (dec.is_unknown_total) {
      const parts = [mp.known_interval_count + ' known intervals', mp.unknown_interval_count + ' unknown gaps'];
      if (mp.unknown_interval_seconds > 0) parts.push(mp.unknown_interval_seconds.toFixed(1) + 's unmeasured');
      if (mp.max_latent_split_count > 0) parts.push(mp.max_latent_split_count + ' latent splits (excluded)');
      return { label: dec.unknown_label, pillClass: dec.pill_class, detail: parts.join(' · ') };
    }
    const label = (mp.contains_lower_bound ? '>=' : '') + val.toFixed(1) + ' task-s' + (dec.is_exact_zero ? ' (exact zero)' : '');
    const parts = [mp.known_interval_count + ' known intervals (' + mp.known_interval_seconds.toFixed(1) + 's)'];
    if (mp.has_unknown_gaps) parts.push(mp.unknown_interval_count + ' unknown gaps (' + mp.unknown_interval_seconds.toFixed(1) + 's unmeasured)');
    if (mp.contains_lower_bound) parts.push('includes lower bound (' + mp.lower_bound_missed_task_seconds.toFixed(1) + ' task-s)');
    if (mp.max_latent_split_count > 0) parts.push(mp.max_latent_split_count + ' latent splits tracked separately');
    return { label: label, pillClass: dec.pill_class, detail: parts.join(' · ') };
  }

  function safeDomToken(raw) {
    return P.safe_dom_token(clampUtf8(raw || 'item', 256));
  }

  function formatBlockersMap(blockers) {
    const keys = blockers ? Object.keys(blockers).sort() : [];
    return keys.length === 0 ? 'none' : keys.map((k) => blockers[k] + ' ' + k).join(' · ');
  }

  function getDoc(container) {
    if (container && container.ownerDocument) return container.ownerDocument;
    if (typeof root.document !== 'undefined' && root.document) return root.document;
    return typeof document !== 'undefined' ? document : null;
  }

  function appendChildCompat(parent, child) {
    if (!parent || child === null || child === undefined) return;
    if (typeof parent.append === 'function') parent.append(child);
    else if (typeof parent.appendChild === 'function') parent.appendChild(child);
    else if (Array.isArray(parent.children)) parent.children.push(child);
  }

  function replaceChildrenCompat(parent, children) {
    if (!parent) return;
    if (typeof parent.replaceChildren === 'function') {
      parent.replaceChildren.apply(parent, children);
      return;
    }
    if (Array.isArray(parent.children)) parent.children.length = 0;
    while (parent.firstChild && typeof parent.removeChild === 'function') parent.removeChild(parent.firstChild);
    children.forEach((c) => appendChildCompat(parent, c));
  }

  function createDomHelper(doc) {
    const setAttrs = (node, attrs) => {
      if (!attrs) return;
      Object.keys(attrs).forEach((k) => {
        if (attrs[k] === undefined || attrs[k] === null) return;
        if (typeof node.setAttribute === 'function') node.setAttribute(k, String(attrs[k]));
        else node[k] = String(attrs[k]);
      });
    };
    const el = (tagName, opts, children) => {
      const node = doc.createElement(tagName);
      const o = opts || {};
      if (o.id) setAttrs(node, { id: o.id });
      if (o.className) {
        if (typeof node.setAttribute === 'function') node.setAttribute('class', o.className);
        node.className = o.className;
      }
      if (tagName === 'button') {
        const btnType = o.type || 'button';
        setAttrs(node, { type: btnType });
        node.type = btnType;
      }
      setAttrs(node, o.attrs);
      if (o.hidden) {
        setAttrs(node, { hidden: 'hidden' });
        node.hidden = true;
      }
      if (o.text !== undefined && o.text !== null) node.textContent = String(o.text);
      if (o.onClick) {
        if (typeof node.addEventListener === 'function') node.addEventListener('click', o.onClick);
        else node.onclick = o.onClick;
      }
      if (Array.isArray(children)) children.forEach((c) => appendChildCompat(node, c));
      return node;
    };
    const svgEl = (tagName, attrs, children) => {
      const node = typeof doc.createElementNS === 'function'
        ? doc.createElementNS('http://www.w3.org/2000/svg', tagName)
        : doc.createElement(tagName);
      setAttrs(node, attrs);
      if (Array.isArray(children)) children.forEach((c) => appendChildCompat(node, c));
      return node;
    };
    const pillEl = (cls, txt, tip) =>
      el('span', { className: 'pill ' + (cls || 'pill-muted'), text: txt, attrs: tip ? { title: tip } : null });
    return { el: el, svgEl: svgEl, pillEl: pillEl };
  }

  function renderChartSection(h, committed, scopePrefix) {
    const series = computeChartSeries(committed);
    const chartTitleId = scopePrefix + '-chart-heading';
    const wrap = h.el('figure', { className: 'dc-chart-wrap', attrs: { 'aria-labelledby': chartTitleId } }, [
      h.el('div', { className: 'dc-chart-header' }, [
        h.el('h3', { id: chartTitleId, className: 'dc-section-title', text: 'Active / Pending / Draining vs Useful Ready Work' }),
        h.el('div', { className: 'dc-chart-legend' }, [
          h.pillEl('pill-ok', 'Active'),
          h.pillEl('pill-active', 'Pending'),
          h.pillEl('pill-warn', 'Draining'),
          h.pillEl('pill-info', 'Ready work'),
        ]),
      ]),
    ]);
    if (series.length === 0) {
      appendChildCompat(wrap, h.el('figcaption', {
        className: 'empty-hint',
        text: committed.available ? 'No timeline samples recorded yet (0 turns).' : 'Timeline paused because native turn loop is unavailable.',
      }));
      return wrap;
    }

    const maxY = series.reduce((m, pt) => Math.max(m, pt.active + pt.starting + pt.draining, pt.ready_work_count, pt.target_active), 1);
    const W = 360;
    const H = 96;
    const pad = 8;
    const svgChildren = [];
    const readyPts = [];
    const targetPts = [];

    series.forEach((pt, i) => {
      const c = P.compute_chart_bar_coords(pt.active | 0, pt.starting | 0, pt.draining | 0, pt.ready_work_count | 0, pt.target_active | 0, maxY | 0, i, series.length);
      [
        [c.h_active, c.y_active, 'dc-bar-active'],
        [c.h_pending, c.y_pending, 'dc-bar-pending'],
        [c.h_draining, c.y_draining, 'dc-bar-draining'],
      ].forEach(([segH, curY, cls]) => {
        if (segH <= 0) return;
        svgChildren.push(h.svgEl('rect', {
          x: c.bx.toFixed(1), y: curY.toFixed(1), width: c.bar_w.toFixed(1), height: segH.toFixed(1), class: cls,
        }));
      });
      readyPts.push(c.cx.toFixed(1) + ',' + c.ready_y.toFixed(1));
      targetPts.push(c.cx.toFixed(1) + ',' + c.target_y.toFixed(1));
    });

    const toPoly = (pts) => (pts.length === 1 ? pts[0] + ' ' + (W - pad) + ',' + pts[0].split(',')[1] : pts.join(' '));
    svgChildren.push(h.svgEl('polyline', { fill: 'none', 'stroke-width': '2', points: toPoly(readyPts), class: 'dc-line-ready' }));
    svgChildren.push(h.svgEl('polyline', { fill: 'none', 'stroke-width': '1.5', 'stroke-dasharray': '3,3', points: toPoly(targetPts), class: 'dc-line-target' }));

    appendChildCompat(wrap, h.svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, className: 'dc-chart-svg', 'aria-hidden': 'true', focusable: 'false' }, svgChildren));

    const latest = series[series.length - 1];
    appendChildCompat(wrap, h.el('figcaption', {
      className: 'dc-chart-caption',
      text: 'Latest: ' + latest.active + ' active · ' + latest.starting + ' pending launches · ' + latest.draining + ' draining · ' +
        latest.ready_work_count + ' useful ready work · ' + latest.eligible_review_count + ' eligible reviews · target ' +
        latest.target_active + ' (' + series.length + ' samples shown).',
    }));

    const rows = series.slice(-6).reverse().map((pt) => h.el('li', {
      text: 'Seq #' + pt.seq + ': ' + pt.active + ' active, ' + pt.starting + ' pending, ' + pt.draining + ' draining, ' +
        pt.ready_work_count + ' ready, target ' + pt.target_active,
    }));
    appendChildCompat(wrap, h.el('details', { className: 'dc-chart-details' }, [
      h.el('summary', { text: 'Timeline numeric summary (' + rows.length + ' latest)' }),
      h.el('ul', { className: 'dc-chart-list' }, rows),
    ]));
    return wrap;
  }

  function renderDispositionsGrid(h, disps, dense) {
    return h.el('div', {
      className: dense ? 'dc-disp-strip' : 'dc-disp-grid',
      attrs: { role: 'list', 'aria-label': 'Eight evaluation checks' },
    }, disps.map((d) => {
      const pillCls = P.disposition_pill(clampUtf8(d.status, 32)) || 'pill-err';
      if (dense) {
        return h.el('span', {
          className: 'pill ' + pillCls + ' dc-disp-chip',
          attrs: { role: 'listitem', title: d.label + ': ' + d.status + ' (' + d.reason + ') - ' + d.summary },
          text: d.label + ': ' + d.status,
        });
      }
      const meta = [d.reason];
      if (d.limiting_dimension) meta.push('limit: ' + d.limiting_dimension);
      if (d.reused_from_snapshot_id) meta.push('reused: ' + d.reused_from_snapshot_id);
      const refsText = d.evidence_refs.map((r) => r.kind + ':' + r.ref_id).join(', ');
      return h.el('div', { className: 'dc-disp-cell', attrs: { role: 'listitem' } }, [
        h.el('div', { className: 'dc-disp-head' }, [h.el('strong', { text: d.label }), h.pillEl(pillCls, d.status, d.reason)]),
        h.el('div', { className: 'dc-disp-meta mono', text: meta.join(' · ') }),
        h.el('div', { className: 'dc-disp-sum', text: d.summary }),
        refsText ? h.el('div', { className: 'dc-disp-refs mono', text: 'Refs: ' + refsText }) : null,
      ]);
    }));
  }

  function dcCalloutGlyph(h, tone) {
    const g = h.el('span', { className: 'callout-glyph', attrs: { 'aria-hidden': 'true' } });
    if (N.dom?.calloutGlyphSvg) g.innerHTML = N.dom.calloutGlyphSvg(tone, 14);
    return g;
  }

  function renderTurnDetailBody(h, card, detailEntry, onRetryDetail) {
    const body = h.el('div', { className: 'dc-detail-body' });
    if (detailEntry && detailEntry.loading) {
      appendChildCompat(body, h.el('div', { className: 'inline-banner callout callout-info' }, [
        dcCalloutGlyph(h, 'info'),
        h.el('span', { className: 'callout-body', text: 'Loading full turn disposition and outcome detail...' }),
      ]));
    }
    if (detailEntry && detailEntry.error) {
      appendChildCompat(body, h.el('div', { className: 'inline-banner err callout callout-err', attrs: { role: 'alert' } }, [
        dcCalloutGlyph(h, 'err'),
        h.el('span', { className: 'callout-body', text: 'Detail load error: ' + detailEntry.error + ' ' }),
        typeof onRetryDetail === 'function'
          ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Retry detail (' + card.decision_id + ')', onClick: () => onRetryDetail(card.decision_id) })
          : null,
      ]));
    }

    const detail = detailEntry && detailEntry.data ? detailEntry.data : null;
    appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Eight Evaluation Checks' }));
    appendChildCompat(body, renderDispositionsGrid(h, detail ? detail.dispositions : card.dispositions, false));

    const whyText = (detail && (detail.why_not_expanded || detail.no_change_explanation)) ||
      card.why_not_expanded || card.unused_slots_explanation ||
      (card.additional_openings > 0
        ? card.additional_openings + ' additional openings left unallocated; see workforce/blocker checks.'
        : 'All eligible parallel capacity accounted for.');

    appendChildCompat(body, h.el('div', { className: 'kv-grid dc-why-grid' }, [
      h.el('div', { className: 'kv-k', text: 'Why expand / pause' }),
      h.el('div', { className: 'kv-v', text: whyText }),
      h.el('div', { className: 'kv-k', text: 'Blockers' }),
      h.el('div', {
        className: 'kv-v tnum',
        text: formatBlockersMap(card.blocker_counts) +
          (card.split_candidate_count > 0 ? ' · ' + card.split_candidate_count + ' split candidates (unapproved until join)' : ''),
      }),
      h.el('div', { className: 'kv-k', text: 'Target active' }),
      h.el('div', { className: 'kv-v tnum', text: card.target_active + ' (' + card.additional_openings + ' additional openings)' }),
    ]));

    if (detail) {
      appendChildCompat(body, h.el('h4', {
        className: 'dc-subhead',
        text: 'Authorized Actions (' + detail.actions.length + ')' + (detail.actions_truncated ? ' · truncated' : ''),
      }));
      if (detail.actions.length === 0) {
        appendChildCompat(body, h.el('div', {
          className: 'empty-hint',
          text: detail.no_change_reason
            ? 'No actions (' + detail.no_change_reason + '): ' + (detail.no_change_explanation || 'state unchanged.')
            : 'No actions emitted on this turn.',
        }));
      } else {
        appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, detail.actions.map((a) => h.el('li', { className: 'dc-action-row' }, [
          h.pillEl(P.action_pill_class(clampUtf8(a.status, 32)), a.kind + ' · ' + a.status),
          h.el('span', { className: 'mono', text: ' [' + a.dimension + ' · ' + a.authority_mode + '] ' + a.reason }),
          h.el('span', { text: ' — ' + a.summary }),
          a.receipt_ref ? h.el('span', { className: 'mono', text: ' (receipt: ' + a.receipt_ref + ')' }) : null,
        ]))));
      }

      appendChildCompat(body, h.el('h4', {
        className: 'dc-subhead',
        text: 'Observed Outcomes (' + detail.outcomes.length + ', forecasts separated)' + (detail.outcomes_truncated ? ' · truncated' : ''),
      }));
      if (detail.forecasts_excluded > 0) {
        appendChildCompat(body, h.el('div', {
          className: 'inline-banner callout callout-info',
        }, [
          dcCalloutGlyph(h, 'info'),
          h.el('span', { className: 'callout-body', text: detail.forecasts_excluded + ' forecast / predicted entries strictly excluded from observed outcomes.' }),
        ]));
      }
      if (detail.outcomes.length === 0) {
        appendChildCompat(body, h.el('div', {
          className: 'empty-hint',
          text: card.outcome_summary || 'Pending dispatch receipts; no verified observed outcomes yet.',
        }));
      } else {
        appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, detail.outcomes.map((o) => {
          const vp = o.verified_progress;
          const progTxt = vp.accepted_outputs + ' accepted · ' + vp.verified_checkpoints + ' checkpoints · ' + vp.unlocked_dependencies + ' unlocked';
          const usageTxt = o.observed_usage && o.observed_usage.known
            ? 'CPU ' + o.observed_usage.peak_cpu_milli + 'm · RAM ' + o.observed_usage.peak_memory_mib + ' MiB'
            : 'Usage unknown';
          return h.el('li', { className: 'dc-outcome-row' }, [
            h.pillEl(P.outcome_pill_class(clampUtf8(o.status, 32)), o.status),
            h.el('span', { className: 'mono', text: ' ' + o.outcome_id + ' (' + o.policy_version + (o.workload_class ? ' · ' + o.workload_class : '') + ') ' }),
            h.el('span', { text: progTxt + ' · ' + usageTxt }),
          ]);
        })));
      }
    } else if (card.action_summary.length > 0) {
      appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Action Summary' }));
      appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, card.action_summary.map((line) => h.el('li', { text: line }))));
    }

    const preText = (detail && detail.rendered_text) || card.rendered_text;
    if (preText) {
      appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Operator Decision Card Snapshot' }));
      appendChildCompat(body, h.el('pre', { className: 'output-pre dc-card-pre', text: preText }));
    }
    return body;
  }

  function renderOverviewSummary(h, committed) {
    const missedFmt = formatMissedMetric(committed.missed_parallelism);
    const latest = committed.latest_card;
    const poolTxt = committed.pool && committed.pool.known
      ? committed.pool.pool_label + ' · epoch ' + committed.pool.owner_epoch + ' · ' + committed.pool.free_cpu_milli + 'm CPU · ' +
        committed.pool.free_memory_mib + ' MiB free' + (committed.pool.cordoned ? ' · CORDONED (' + (committed.pool.cordon_reason || 'cordoned') + ')' : '')
      : 'Pool capacity unknown';
    return h.el('div', { className: 'h-metrics dc-overview-metrics' }, [
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Missed Parallelism' }),
        h.pillEl(missedFmt.pillClass, missedFmt.label, missedFmt.detail),
        h.el('div', { className: 'dc-metric-sub', text: missedFmt.detail }),
      ]),
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Workforce Slots' }),
        h.el('span', {
          className: 'kv-v tnum',
          text: latest
            ? latest.active + ' active · ' + latest.pending_launches + ' pending · ' + latest.draining + ' draining · ' + latest.additional_openings + ' openings'
            : '0 turns recorded',
        }),
      ]),
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Pool Headroom' }),
        h.el('span', { className: 'kv-v tnum', text: poolTxt }),
      ]),
    ]);
  }

  function renderCardArticle(h, card, isExpanded, scopePrefix, detailEntry, onSelect, onRetryDetail, registerBtn) {
    const detailId = scopePrefix + '-detail-' + safeDomToken(card.decision_id);
    const toggleBtn = h.el('button', {
      className: 'btn-ghost btn-sm dc-card-toggle',
      attrs: { 'aria-expanded': isExpanded ? 'true' : 'false', 'aria-controls': detailId, 'data-decision-id': card.decision_id },
      text: 'Turn #' + card.turn_sequence + ' · ' + card.decision_id + ' · ' + card.phase + (isExpanded ? ' (collapse)' : ' (inspect)'),
      onClick: () => onSelect(isExpanded ? '' : card.decision_id),
    });
    registerBtn(card.decision_id, toggleBtn);

    const kpiLine = card.active + ' active · ' + card.additional_openings + ' additional openings · ' + card.pending_launches +
      ' starts pending · ' + card.draining + ' draining · ' + card.ready_work_count + ' ready (' + card.eligible_review_count +
      ' reviews) -> target ' + card.target_active;

    return h.el('article', {
      className: 'stripe-card ' + P.card_stripe_class(clampUtf8(card.overall_status, 32)) + ' dc-card',
      attrs: { role: 'listitem', 'data-decision-id': card.decision_id },
    }, [
      h.el('div', { className: 'dc-card-head' }, [
        toggleBtn,
        h.el('div', { className: 'dc-card-pills' }, [
          h.pillEl('pill-muted', card.policy_version),
          card.has_unknown_checks ? h.pillEl('pill-err', 'unknown check') : null,
          card.total_blockers > 0 ? h.pillEl('pill-warn', card.total_blockers + ' blockers') : null,
          card.fallback ? h.pillEl('pill-warn', 'fallback') : null,
        ]),
      ]),
      h.el('div', { className: 'dc-card-kpis tnum', text: kpiLine }),
      card.why_not_expanded ? h.el('div', { className: 'dc-card-why', text: 'Why: ' + card.why_not_expanded }) : null,
      h.el('div', { className: 'dc-card-outcome', text: 'Outcome: ' + card.outcome_summary }),
      renderDispositionsGrid(h, card.dispositions, true),
      isExpanded
        ? h.el('div', { id: detailId, className: 'dc-detail-panel' }, [renderTurnDetailBody(h, card, detailEntry, onRetryDetail)])
        : h.el('div', { id: detailId, className: 'dc-detail-panel hidden', hidden: true }),
    ]);
  }

  function create(container, opts) {
    if (!container) throw new Error('decisionCards.create requires a DOM container');
    const options = opts || {};
    const doc = getDoc(container);
    if (!doc) throw new Error('decisionCards.create requires document');

    const scopePrefix = 'dc-' + safeDomToken(options.swarmId || 'local');
    const detailCache = new Map();
    const controlRefs = {};
    const hooks = options._testHooks || {};

    const state = {
      swarmId: options.swarmId ? String(options.swarmId) : '',
      committed: null,
      selectedDecisionId: '',
      filterMode: 'all',
      visibleLimit: DEFAULT_PAGE_SIZE,
      loading: false,
      error: '',
      statusText: '',
      reqSeq: 0,
      detailSeq: 0,
      destroyed: false,
    };

    function setCacheDetail(id, entry) {
      if (detailCache.has(id)) detailCache.delete(id);
      detailCache.set(id, entry);
      while (detailCache.size > MAX_DETAIL_CACHE) detailCache.delete(detailCache.keys().next().value);
    }

    function filteredCards(committed) {
      if (!committed || !Array.isArray(committed.cards)) return [];
      if (state.filterMode === 'attention') {
        return committed.cards.filter((c) => P.card_attention_matches(Boolean(c.has_unknown_checks), c.total_blockers | 0, c.blocked_dimensions.length | 0, Boolean(c.fallback)));
      }
      return committed.cards;
    }

    function renderDOM(focusTargetId) {
      if (state.destroyed) return;
      const h = createDomHelper(doc);
      const committed = state.committed;
      const section = h.el('section', { className: 'dc-aux-root', attrs: { 'aria-label': 'Native Turn Loop Decision Cards' } }, [
        h.el('div', { className: 'dc-header-row' }, [
          h.el('h2', { className: 'dc-title', text: 'Turn Decision Cards' }),
          h.el('div', { className: 'dc-badges' }, [
            h.pillEl('pill-muted', 'READ-ONLY · NO WAKES', 'Operator read-only view; causes zero wakes, zero model calls, and zero capacity grants.'),
            committed && committed.history_bounded ? h.pillEl('pill-info', 'Bounded ' + committed.cards.length + '/' + committed.retained_turn_cap) : null,
            committed && committed.forecasts_excluded > 0 ? h.pillEl('pill-ok', committed.forecasts_excluded + ' forecasts excluded') : null,
            committed && committed.held_out_excluded > 0 ? h.pillEl('pill-ok', committed.held_out_excluded + ' held-out excluded') : null,
            typeof options.onClose === 'function'
              ? h.el('button', {
                  id: 'btn-decision-cards-close',
                  className: 'btn-ghost btn-icon',
                  attrs: { 'aria-label': 'Close turn decision cards', title: 'Close' },
                  text: '✕',
                  onClick: () => options.onClose(),
                })
              : null,
          ]),
        ]),
        h.el('div', { className: 'dc-live-status', attrs: { role: 'status', 'aria-live': 'polite' }, text: state.statusText }),
        state.error ? h.el('div', { className: 'inline-banner err dc-error-banner callout callout-err', attrs: { role: 'alert' } }, [
          dcCalloutGlyph(h, 'err'),
          h.el('span', { className: 'callout-body', text: state.error }),
        ]) : null,
      ]);

      if (!committed) {
        appendChildCompat(section, h.el('div', {
          className: 'empty-hint',
          text: state.loading ? 'Loading turn decision cards...' : 'No turn decision cards staged yet.',
        }));
        replaceChildrenCompat(container, [section]);
        return;
      }

      if (!committed.available) {
        appendChildCompat(section, h.el('div', { className: 'stripe-card stripe-muted dc-unavailable-card' }, [
          h.el('h3', { className: 'dc-section-title', text: 'Native Turn Loop Unavailable' }),
          h.el('p', {
            text: 'State is unavailable (' + (committed.unavailable_reason || 'native_turn_loop_disabled') +
              '), which is distinct from zero turns. No missed-parallelism intervals are assumed zero.',
          }),
        ]));
      }

      appendChildCompat(section, renderOverviewSummary(h, committed));

      if (committed.coverage_gaps.length > 0) {
        appendChildCompat(section, h.el('div', { className: 'dc-coverage-wrap' }, [
          h.el('h3', { className: 'dc-section-title', text: 'Runtime Coverage Matrix' }),
          h.el('div', { className: 'dc-coverage-pills' }, committed.coverage_gaps.map((g) => {
            const msg = g.runtime + '/' + g.role + ': ' +
              (g.coverage_gap ? 'gap (' + (g.gap_reason || g.missing_boundaries.join(', ') || 'missing_hooks') + ')' : g.evaluated_all_eight + '/' + g.observed_turns + ' all-8');
            return h.pillEl(g.coverage_gap ? 'pill-warn' : 'pill-ok', msg, g.adapter_mode ? 'adapter: ' + g.adapter_mode : '');
          })),
        ]));
      }

      const evictedTotal = committed.evicted_turn_count + committed.client_evicted_count;
      if (committed.delta_truncated || committed.timeline_truncated || evictedTotal > 0) {
        appendChildCompat(section, h.el('div', {
          className: 'inline-banner dc-bounded-notice callout callout-info',
        }, [
          dcCalloutGlyph(h, 'info'),
          h.el('span', {
            className: 'callout-body',
            text: 'Bounded history active' + (evictedTotal > 0 ? ': ' + evictedTotal + ' older turns evicted.' : '.') +
              (committed.delta_truncated ? ' Delta resynced from bounded window.' : ''),
          }),
        ]));
      }

      appendChildCompat(section, renderChartSection(h, committed, scopePrefix));

      const allCards = committed.cards;
      const attentionCount = allCards.filter((c) => c.has_unknown_checks || c.total_blockers > 0 || c.blocked_dimensions.length > 0 || c.fallback).length;
      appendChildCompat(section, h.el('div', { className: 'dc-toolbar' }, [
        h.el('h3', { className: 'dc-section-title', text: 'Decision History' }),
        h.el('div', { className: 'dc-filter-group' }, [
          h.el('button', { className: 'btn-ghost btn-sm', attrs: { 'aria-pressed': state.filterMode === 'all' ? 'true' : 'false' }, text: 'All turns (' + allCards.length + ')', onClick: () => setFilter('all') }),
          h.el('button', { className: 'btn-ghost btn-sm', attrs: { 'aria-pressed': state.filterMode === 'attention' ? 'true' : 'false' }, text: 'Unknown / Blocked (' + attentionCount + ')', onClick: () => setFilter('attention') }),
          typeof options.onRefresh === 'function' || typeof options.fetchOverview === 'function'
            ? h.el('button', {
                className: 'btn-ghost btn-sm',
                attrs: state.loading ? { 'aria-busy': 'true', disabled: 'disabled' } : null,
                text: state.loading ? 'Refreshing...' : 'Refresh',
                onClick: () => { refresh(); },
              })
            : null,
        ]),
      ]));

      const shownList = filteredCards(committed);
      if (shownList.length === 0) {
        appendChildCompat(section, h.el('div', {
          className: 'empty-hint',
          text: state.filterMode === 'attention'
            ? 'No turns currently have unknown checks or blockers.'
            : (committed.available ? 'No turn decision cards recorded yet (0 turns).' : 'Turn history unavailable while turn loop is disabled.'),
        }));
      } else {
        const listEl = h.el('div', { className: 'dc-cards-list', attrs: { role: 'list' } }, shownList.slice(0, state.visibleLimit).map((card) =>
          renderCardArticle(h, card, state.selectedDecisionId === card.decision_id, scopePrefix, detailCache.get(card.decision_id), selectTurn, hydrateDetail, (id, btn) => {
            controlRefs[id] = btn;
          })
        ));
        appendChildCompat(section, listEl);

        if (shownList.length > DEFAULT_PAGE_SIZE) {
          appendChildCompat(section, h.el('div', { className: 'list-window-foot' }, [
            state.visibleLimit < shownList.length
              ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Show more (' + Math.min(PAGE_STEP, shownList.length - state.visibleLimit) + ' older)', onClick: () => showMore() })
              : null,
            state.visibleLimit > DEFAULT_PAGE_SIZE
              ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Show fewer', onClick: () => showLess() })
              : null,
          ]));
        }
      }

      if (typeof section.addEventListener === 'function') {
        section.addEventListener('keydown', (ev) => {
          if (ev && ev.key === 'Escape' && state.selectedDecisionId && !ev.ctrlKey && !ev.metaKey && !ev.altKey) {
            if (typeof ev.stopPropagation === 'function') ev.stopPropagation();
            const prevId = state.selectedDecisionId;
            state.selectedDecisionId = '';
            state.statusText = 'Collapsed turn ' + prevId + '.';
            renderDOM(prevId);
          }
        });
      }

      replaceChildrenCompat(container, [section]);
      if (focusTargetId && controlRefs[focusTargetId] && typeof controlRefs[focusTargetId].focus === 'function') {
        controlRefs[focusTargetId].focus();
      }
    }

    function commitStageCandidate(rawPayload, commitOpts) {
      const cOpts = commitOpts || {};
      const expectedSeq = cOpts.reqSeq !== undefined ? cOpts.reqSeq : state.reqSeq;
      const expectedScope = cOpts.swarmId !== undefined ? String(cOpts.swarmId) : state.swarmId;
      if (state.destroyed || expectedSeq !== state.reqSeq || expectedScope !== state.swarmId) {
        return { committed: false, reason: 'stale_or_destroyed' };
      }
      // Pre-visibility: validate, redact, normalize & bound strictly before swapping committed state.
      const normalized = normalizePayload(rawPayload, cOpts.replace ? null : state.committed);
      if (typeof hooks.beforeCommit === 'function') hooks.beforeCommit(normalized);

      const prev = state.committed;
      const unchanged = Boolean(
        prev && prev.available === normalized.available && prev.revision === normalized.revision &&
        prev.cards.length === normalized.cards.length &&
        (prev.cards[0]?.decision_id || '') === (normalized.cards[0]?.decision_id || '') &&
        (prev.cards[0]?.seq || 0) === (normalized.cards[0]?.seq || 0) &&
        prev.timeline.length === normalized.timeline.length && prev.missed_parallelism.known_interval_count === normalized.missed_parallelism.known_interval_count
      );

      // Invalidate any cached TurnDetail whose card.seq advanced from in-place action/outcome updates.
      let invalidatedSelected = false;
      normalized.cards.forEach((c) => {
        if (!c || !c.decision_id || !detailCache.has(c.decision_id)) return;
        const cached = detailCache.get(c.decision_id);
        if (cached && cached.data && c.seq > cached.data.seq) {
          detailCache.delete(c.decision_id);
          if (c.decision_id === state.selectedDecisionId) invalidatedSelected = true;
        }
      });

      // Visibility commit point.
      state.committed = normalized;
      state.error = '';
      if (state.selectedDecisionId && !normalized.cards.some((c) => c.decision_id === state.selectedDecisionId)) {
        state.selectedDecisionId = '';
        invalidatedSelected = false;
      }
      state.statusText = normalized.available
        ? (unchanged ? 'Turn decision cards up to date (rev ' + normalized.revision + ').' : 'Updated ' + normalized.cards.length + ' turn decision cards (rev ' + normalized.revision + ').')
        : 'Native turn loop unavailable (' + normalized.unavailable_reason + ').';

      if (typeof hooks.afterCommitBeforeDOM === 'function') hooks.afterCommitBeforeDOM(state.committed);
      renderDOM();
      if (invalidatedSelected && state.selectedDecisionId) hydrateDetail(state.selectedDecisionId);
      return { committed: true, duplicate: unchanged, revision: normalized.revision };
    }

    function stage(rawPayload, stageOpts) {
      if (state.destroyed) return { committed: false, reason: 'destroyed' };
      const nextSeq = ++state.reqSeq;
      try {
        return commitStageCandidate(rawPayload, Object.assign({}, stageOpts || {}, { reqSeq: nextSeq }));
      } catch (err) {
        state.error = err && err.message ? err.message : String(err);
        state.statusText = 'Rejected unsafe or invalid decision card update; showing previous snapshot.';
        renderDOM();
        return { committed: false, error: state.error };
      }
    }

    async function hydrateDetail(decisionId) {
      if (!decisionId || typeof options.fetchDetail !== 'function' || state.destroyed) return null;
      const dSeq = ++state.detailSeq;
      const targetSwarm = state.swarmId;
      setCacheDetail(decisionId, { loading: true, data: detailCache.get(decisionId)?.data || null, error: '' });
      renderDOM();
      try {
        const raw = await options.fetchDetail(decisionId, targetSwarm);
        if (state.destroyed || dSeq !== state.detailSeq || targetSwarm !== state.swarmId) return null;
        const clean = normalizeDetailPayload(raw);
        if (typeof hooks.beforeDetailCommit === 'function') hooks.beforeDetailCommit(clean);
        setCacheDetail(decisionId, { loading: false, data: clean, error: '' });
        state.statusText = 'Loaded detail for turn ' + decisionId + '.';
        renderDOM();
        return clean;
      } catch (err) {
        if (state.destroyed || dSeq !== state.detailSeq || targetSwarm !== state.swarmId) return null;
        setCacheDetail(decisionId, { loading: false, data: detailCache.get(decisionId)?.data || null, error: err && err.message ? err.message : String(err) });
        state.statusText = 'Detail hydration failed for ' + decisionId + '.';
        renderDOM();
        return null;
      }
    }

    async function refresh(refreshOpts) {
      if (state.destroyed) return { committed: false, reason: 'destroyed' };
      if (typeof options.fetchOverview !== 'function') {
        if (typeof options.onRefresh === 'function') options.onRefresh();
        return { committed: false, reason: 'no_fetcher' };
      }
      const rSeq = ++state.reqSeq;
      const targetSwarm = state.swarmId;
      const sinceSeq = refreshOpts && refreshOpts.full ? 0 : (state.committed ? state.committed.revision : 0);
      state.loading = true;
      renderDOM();
      try {
        const raw = await options.fetchOverview({ swarmId: targetSwarm, sinceSeq: sinceSeq });
        if (state.destroyed || rSeq !== state.reqSeq || targetSwarm !== state.swarmId) return { committed: false, reason: 'superseded' };
        state.loading = false;
        return commitStageCandidate(raw, { reqSeq: rSeq, swarmId: targetSwarm, replace: sinceSeq === 0 });
      } catch (err) {
        if (state.destroyed || rSeq !== state.reqSeq || targetSwarm !== state.swarmId) return { committed: false, reason: 'superseded' };
        state.loading = false;
        state.error = err && err.message ? err.message : String(err);
        state.statusText = 'Refresh failed; preserving previous snapshot.';
        renderDOM();
        return { committed: false, error: state.error };
      }
    }

    function selectTurn(decisionId) {
      const nextId = cleanLabel(decisionId, '');
      state.selectedDecisionId = (!nextId || nextId === state.selectedDecisionId) ? '' : nextId;
      state.statusText = state.selectedDecisionId ? 'Expanded turn ' + state.selectedDecisionId + '.' : 'Collapsed turn detail.';
      if (state.selectedDecisionId) {
        const cardsList = (state.committed && state.committed.cards) || [];
        const selectedCard = cardsList.find((c) => c.decision_id === state.selectedDecisionId);
        const cached = detailCache.get(state.selectedDecisionId);
        const stale = Boolean(cached && cached.data && selectedCard && selectedCard.seq > cached.data.seq);
        if (stale) detailCache.delete(state.selectedDecisionId);
        renderDOM();
        if (!cached || !cached.data || stale) hydrateDetail(state.selectedDecisionId);
        return;
      }
      renderDOM();
    }

    function setFilter(mode) {
      state.filterMode = mode === 'attention' ? 'attention' : 'all';
      const cnt = filteredCards(state.committed).length;
      state.statusText = state.filterMode === 'attention' ? 'Showing ' + cnt + ' unknown or blocked turns.' : 'Showing all ' + cnt + ' turns.';
      renderDOM();
    }

    function showMore() { state.visibleLimit += PAGE_STEP; renderDOM(); }
    function showLess() { state.visibleLimit = DEFAULT_PAGE_SIZE; renderDOM(); }

    function setScope(nextSwarmId) {
      const next = nextSwarmId ? String(nextSwarmId) : '';
      if (next === state.swarmId) return;
      state.reqSeq++;
      state.detailSeq++;
      state.swarmId = next;
      state.committed = null;
      state.selectedDecisionId = '';
      state.error = '';
      state.loading = false;
      detailCache.clear();
      renderDOM();
    }

    function clear() {
      state.reqSeq++;
      state.detailSeq++;
      state.committed = null;
      state.selectedDecisionId = '';
      state.error = '';
      state.loading = false;
      state.statusText = '';
      detailCache.clear();
      replaceChildrenCompat(container, []);
    }

    function destroy() { clear(); state.destroyed = true; }

    if (options.initialPayload) stage(options.initialPayload);

    return {
      stage: stage, refresh: refresh, selectTurn: selectTurn, setFilter: setFilter,
      showMore: showMore, showLess: showLess, setScope: setScope, clear: clear, destroy: destroy,
      getState: () => ({
        swarmId: state.swarmId, committed: state.committed, selectedDecisionId: state.selectedDecisionId,
        filterMode: state.filterMode, visibleLimit: state.visibleLimit, loading: state.loading,
        error: state.error, detailCacheSize: detailCache.size,
      }),
    };
  }

  const attachedByContainer = typeof WeakMap === 'function' ? new WeakMap() : null;

  function attach(container, opts) {
    if (!container) return null;
    if (attachedByContainer && attachedByContainer.has(container)) {
      const existing = attachedByContainer.get(container);
      if (opts && opts.swarmId !== undefined) existing.setScope(opts.swarmId);
      if (opts && opts.initialPayload) existing.stage(opts.initialPayload);
      return existing;
    }
    const ctrl = create(container, opts);
    if (attachedByContainer) attachedByContainer.set(container, ctrl);
    return ctrl;
  }

  function render(container, payload, opts) {
    if (!container) return null;
    if (payload === null || payload === undefined) {
      if (attachedByContainer && attachedByContainer.has(container)) attachedByContainer.get(container).clear();
      else replaceChildrenCompat(container, []);
      return null;
    }
    const ctrl = attach(container, opts);
    ctrl.stage(payload, { replace: true });
    return ctrl;
  }

  function exampleFivePlusSixty() {
    return {
      schema_version: SCHEMA_VERSION, available: true, read_only: true, swarm_cohort: 'cohort-demo-5p60',
      revision: 147, history_bounded: true, history_limit: 50, retained_turn_count: 1, retained_turn_cap: 256,
      forecasts_excluded: 0, held_out_excluded: 0,
      missed_parallelism: {
        total_missed_task_seconds: 0, exact_missed_task_seconds: 0, lower_bound_missed_task_seconds: 0,
        contains_lower_bound: false, known_interval_count: 1, known_interval_seconds: 10,
        unknown_interval_count: 0, unknown_interval_seconds: 0, has_unknown_gaps: false, max_latent_split_count: 4,
      },
      pool: {
        known: true, pool_label: 'pool-local-1', owner_epoch: 1, pool_rev: 10,
        running_count: 5, starting_count: 0, draining_count: 0, queued_count: 0, quarantined_count: 0,
        free_cpu_milli: 70000, free_memory_mib: 143360, pressure: {},
      },
      timeline: [{
        seq: 147, observed_at: '2026-12-20T00:00:02Z', phase: 'post_turn', active: 5, starting: 0, draining: 0,
        additional_openings: 60, target_active: 30, ready_work_count: 24, eligible_review_count: 6, evaluation_latency_ms: 1.0,
      }],
      cards: [{
        seq: 147, decision_id: 'dec-5p60-1b', turn_sequence: 147, phase: 'post_turn', policy_version: 'cogitamus-v5',
        active: 5, pending_launches: 0, draining: 0, additional_openings: 60, ready_work_count: 24, eligible_review_count: 6,
        target_active: 30, action_count: 2, outcome_summary: 'Pending dispatch receipts; not yet 30 active',
        why_not_expanded: '35 additional openings remain idle because only 19 independent tasks and 6 eligible reviews are ready; 3 tasks wait on input dependencies and 2 have workspace conflicts',
        total_blockers: 5, evaluated_at: '2026-12-20T00:00:02Z',
        card: {
          decision_id: 'dec-5p60-1b', turn_sequence: 147, phase: 'post_turn', policy_version: 'cogitamus-v5',
          workforce: { desired: 30, admitted: 5, starting: 0, active: 5, parked: 0, draining: 0, additional_openings: 60, max_member_slots: 65 },
          ready_work_count: 24, eligible_review_count: 6, split_candidate_count: 4, target_active: 30,
          blocker_counts: { waiting_dependency: 3, workspace_conflict: 2 },
          unused_slots_explanation: '35 additional openings remain idle because only 19 independent tasks and 6 eligible reviews are ready; 3 tasks wait on input dependencies and 2 have workspace conflicts',
          outcome_summary: 'Pending dispatch receipts; not yet 30 active',
          action_summary: ['19 work assignments + 6 independent reviews'],
          dispositions: {
            workforce: { dimension: 'workforce', status: 'act', reason: 'ok', summary: 'activate 19 workers and 6 independent reviewers for 30 active' },
            graph: { dimension: 'graph', status: 'keep', reason: 'no_change', summary: '4 split candidates noted; children not counted before commit' },
            progress: { dimension: 'progress', status: 'keep', reason: 'ok', summary: 'verified progress active' },
            resources: { dimension: 'resources', status: 'keep', reason: 'ok', summary: 'capacity fits' },
            models: { dimension: 'models', status: 'keep', reason: 'no_change', summary: 'model tiers fit' },
            verification: { dimension: 'verification', status: 'act', reason: 'ok', summary: 'start 6 eligible independent reviews in parallel' },
            cooperation: { dimension: 'cooperation', status: 'keep', reason: 'no_change', summary: 'no waiting sibling swarms' },
            completion: { dimension: 'completion', status: 'keep', reason: 'no_change', summary: 'goal work in progress' },
          },
        },
      }],
    };
  }

  const api = {
    SCHEMA_VERSION: SCHEMA_VERSION, MAX_RETAINED_CARDS: MAX_RETAINED_CARDS,
    MAX_TIMELINE_POINTS: MAX_TIMELINE_POINTS, MAX_DETAIL_CACHE: MAX_DETAIL_CACHE,
    DEFAULT_PAGE_SIZE: DEFAULT_PAGE_SIZE, EIGHT_DIMENSIONS: EIGHT_DIMENSIONS.slice(),
    create: create, attach: attach, render: render, exampleFivePlusSixty: exampleFivePlusSixty,
    normalizePayload: normalizePayload, normalizeDetailPayload: normalizeDetailPayload,
    redactPublicText: redactPublicText, redactCardText: redactCardText,
    mergeBoundedCards: mergeBoundedCards, computeChartSeries: computeChartSeries,
  };

  N.decisionCards = api;
  if (N.swarm && typeof N.swarm === 'object') {
    if (typeof N.swarm.renderDecisionCards !== 'function') N.swarm.renderDecisionCards = api.render;
    if (typeof N.swarm.attachDecisionCards !== 'function') N.swarm.attachDecisionCards = api.attach;
  }
})(globalThis);
