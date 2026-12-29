/* BEGIN faric app -experimental-app -profile js -global __nectereGraphPolicy 04_graph_policy.fari */
// Source SHA256: f2b0585f238ad519a641dec6d576feacac647ba84a0876418ba48ca4e1f72883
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
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":4};
const _FARI_SCH_2 = {"kind":"Int32"};
const _FARI_SCH_3 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_4 = {"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"};
const _FARI_SCH_5 = {"kind":"Seq","min":0,"max":8,"elem":{"kind":"Int32"}};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["VectorGlyphSpec"] = {"kind":"Record","name":"VectorGlyphSpec","fields":[{"name":"found","jsonName":"found","omitIfMissing":false,"type":{"kind":"Bool"}},{"name":"w","jsonName":"w","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"d","jsonName":"d","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":256}}]};
_FARI_TYPES["GyroPlaneSpec"] = {"kind":"Record","name":"GyroPlaneSpec","fields":[{"name":"r_frac","jsonName":"r_frac","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"count","jsonName":"count","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"tilt_x","jsonName":"tilt_x","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"tilt_z","jsonName":"tilt_z","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"speed","jsonName":"speed","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"prec","jsonName":"prec","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"lum","jsonName":"lum","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}},{"name":"outer","jsonName":"outer","omitIfMissing":false,"type":{"kind":"Bool"}}]};
_FARI_TYPES["RgbaPacked"] = {"kind":"Record","name":"RgbaPacked","fields":[{"name":"r","jsonName":"r","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"g","jsonName":"g","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"b","jsonName":"b","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"qa","jsonName":"qa","omitIfMissing":false,"type":{"kind":"Int32"}},{"name":"key","jsonName":"key","omitIfMissing":false,"type":{"kind":"Float64","nan":"canonical","inf":"reject","rounding":"half_even"}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function recovery_status_rank(st) {
  st = _fariValidate(_FARI_SCH_0, st, "st");
  const _fari_ms_1 = st;
  let _fari_mr_2 = undefined;
  let _fari_mmatched_3 = false;
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "accepted")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = 4;
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "reviewed")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = 3;
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "reported")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = 2;
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, "active")) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = 1;
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (true) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = 0;
      }
    }
  }
  if (!_fari_mmatched_3) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_2;
}

function is_hot_bucket(b) {
  b = _fariValidate(_FARI_SCH_0, b, "b");
  const _fari_op_4 = b;
  let _fari_or_5 = true;
  if (!(_fariEqTyped(_FARI_SCH_0, _fari_op_4, "running"))) {
    const _fari_op_6 = b;
    _fari_or_5 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_6, "blocked"));
  }
  let _fari_or_7 = true;
  if (!(_fari_or_5)) {
    const _fari_op_8 = b;
    _fari_or_7 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_8, "failed"));
  }
  return _fari_or_7;
}

function glyph_id_override(b) {
  b = _fariValidate(_FARI_SCH_0, b, "b");
  const _fari_ms_9 = b;
  let _fari_mr_10 = undefined;
  let _fari_mmatched_11 = false;
  if (!_fari_mmatched_11) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_9, "superseded")) {
      if (true) {
        _fari_mmatched_11 = true;
        _fari_mr_10 = "g-superseded";
      }
    }
  }
  if (!_fari_mmatched_11) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_9, "bypassed")) {
      if (true) {
        _fari_mmatched_11 = true;
        _fari_mr_10 = "g-skipped";
      }
    }
  }
  if (!_fari_mmatched_11) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_9, "waiting_hold")) {
      if (true) {
        _fari_mmatched_11 = true;
        _fari_mr_10 = "g-hold";
      }
    }
  }
  if (!_fari_mmatched_11) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_9, "hold")) {
      if (true) {
        _fari_mmatched_11 = true;
        _fari_mr_10 = "g-hold";
      }
    }
  }
  if (!_fari_mmatched_11) {
    if (true) {
      if (true) {
        _fari_mmatched_11 = true;
        _fari_mr_10 = "";
      }
    }
  }
  if (!_fari_mmatched_11) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_10;
}

function bitmap_digit_row(ch, row) {
  ch = _fariValidate(_FARI_SCH_1, ch, "ch");
  row = _fariValidate(_FARI_SCH_2, row, "row");
  const _fari_op_12 = row;
  let _fari_or_13 = true;
  if (!((_fariCmpTyped(_FARI_SCH_2, _fari_op_12, 0) < 0))) {
    const _fari_op_14 = row;
    _fari_or_13 = Boolean((_fariCmpTyped(_FARI_SCH_2, _fari_op_14, 4) > 0));
  }
  if (_fari_or_13) {
    return -1;
  }
  const _fari_ms_15 = ch;
  let _fari_mr_16 = undefined;
  let _fari_mmatched_17 = false;
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "0")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_18 = [7, 5, 5, 5, 7];
        _fari_mr_16 = _fari_seq_18;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "1")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_19 = [2, 6, 2, 2, 7];
        _fari_mr_16 = _fari_seq_19;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "2")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_20 = [7, 1, 7, 4, 7];
        _fari_mr_16 = _fari_seq_20;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "3")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_21 = [7, 1, 7, 1, 7];
        _fari_mr_16 = _fari_seq_21;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "4")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_22 = [5, 5, 7, 1, 1];
        _fari_mr_16 = _fari_seq_22;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "5")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_23 = [7, 4, 7, 1, 7];
        _fari_mr_16 = _fari_seq_23;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "6")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_24 = [7, 4, 7, 5, 7];
        _fari_mr_16 = _fari_seq_24;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "7")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_25 = [7, 1, 1, 1, 1];
        _fari_mr_16 = _fari_seq_25;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "8")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_26 = [7, 5, 7, 5, 7];
        _fari_mr_16 = _fari_seq_26;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_15, "9")) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_27 = [7, 5, 7, 1, 7];
        _fari_mr_16 = _fari_seq_27;
      }
    }
  }
  if (!_fari_mmatched_17) {
    if (true) {
      if (true) {
        _fari_mmatched_17 = true;
        const _fari_seq_28 = [];
        _fari_mr_16 = _fari_seq_28;
      }
    }
  }
  if (!_fari_mmatched_17) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  const bits = _fari_mr_16;
  const _fari_op_29 = bits;
  const _fari_op_30 = _fariSeqGet(_fari_op_29, _fariCastNumeric(row, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
  let _fari_uwo_31;
  if (_fari_op_30 && (_fariBrandOf(_fari_op_30) === "option" || _fariBrandOf(_fari_op_30) === undefined) && _fari_op_30.tag === "some") {
    _fari_uwo_31 = _fari_op_30.value;
  } else {
    _fari_uwo_31 = -1;
  }
  return _fari_uwo_31;
}

function vector_glyph_spec(ch) {
  ch = _fariValidate(_FARI_SCH_1, ch, "ch");
  const _fari_ms_32 = ch;
  let _fari_mr_33 = undefined;
  let _fari_mmatched_34 = false;
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "3")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_35 = _fariFloatGuard(5, "canonical", "reject");
        const _fari_rec_36 = _fariBrand("record", { found: true, w: _fari_op_35, d: "M0.6,1.3 C1.2,0.4 2.1,0.2 3.0,0.2 C4.1,0.2 4.7,0.9 4.7,2.0 C4.7,3.1 3.9,3.9 2.6,4.0 H1.8 M2.6,4.0 C4.1,4.1 4.9,4.9 4.9,6.1 C4.9,7.4 4.0,8.2 2.7,8.2 C1.6,8.2 0.8,7.7 0.4,6.9" });
        _fari_mr_33 = _fari_rec_36;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "A")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_37 = _fariFloatGuard(5.8, "canonical", "reject");
        const _fari_rec_38 = _fariBrand("record", { found: true, w: _fari_op_37, d: "M0.4,8.2 L2.9,0.2 L5.4,8.2 M1.2,5.6 H4.6" });
        _fari_mr_33 = _fari_rec_38;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "B")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_39 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_40 = _fariBrand("record", { found: true, w: _fari_op_39, d: "M0.5,0.2 V8.2 H3.4 C4.7,8.2 5.1,7.3 5.1,6.2 C5.1,5.0 4.5,4.1 3.2,4.1 H0.5 M0.5,0.2 H3.2 C4.4,0.2 4.9,1.0 4.9,2.1 C4.9,3.2 4.3,4.1 3.2,4.1" });
        _fari_mr_33 = _fari_rec_40;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "C")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_41 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_42 = _fariBrand("record", { found: true, w: _fari_op_41, d: "M5.0,1.4 C4.5,0.5 3.6,0.2 2.7,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.7,8.2 C3.7,8.2 4.6,7.8 5.0,6.9" });
        _fari_mr_33 = _fari_rec_42;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "E")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_43 = _fariFloatGuard(5, "canonical", "reject");
        const _fari_rec_44 = _fariBrand("record", { found: true, w: _fari_op_43, d: "M4.6,0.2 H0.5 V8.2 H4.7 M0.5,4.1 H4.0" });
        _fari_mr_33 = _fari_rec_44;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "F")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_45 = _fariFloatGuard(4.8, "canonical", "reject");
        const _fari_rec_46 = _fariBrand("record", { found: true, w: _fari_op_45, d: "M4.5,0.2 H0.5 V8.2 M0.5,4.1 H3.9" });
        _fari_mr_33 = _fari_rec_46;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "G")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_47 = _fariFloatGuard(5.8, "canonical", "reject");
        const _fari_rec_48 = _fariBrand("record", { found: true, w: _fari_op_47, d: "M5.1,1.4 C4.6,0.5 3.7,0.2 2.8,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.9,8.2 C4.2,8.2 5.2,7.3 5.2,5.8 V4.5 H3.1" });
        _fari_mr_33 = _fari_rec_48;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "H")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_49 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_50 = _fariBrand("record", { found: true, w: _fari_op_49, d: "M0.5,0.2 V8.2 M4.9,0.2 V8.2 M0.5,4.1 H4.9" });
        _fari_mr_33 = _fari_rec_50;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "K")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_51 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_52 = _fariBrand("record", { found: true, w: _fari_op_51, d: "M0.5,0.2 V8.2 M4.9,0.3 L0.7,4.3 L5.0,8.2" });
        _fari_mr_33 = _fari_rec_52;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "L")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_53 = _fariFloatGuard(4.6, "canonical", "reject");
        const _fari_rec_54 = _fariBrand("record", { found: true, w: _fari_op_53, d: "M0.5,0.2 V8.2 H4.4" });
        _fari_mr_33 = _fari_rec_54;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "N")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_55 = _fariFloatGuard(5.6, "canonical", "reject");
        const _fari_rec_56 = _fariBrand("record", { found: true, w: _fari_op_55, d: "M0.5,8.2 V0.2 L5.1,8.2 V0.2" });
        _fari_mr_33 = _fari_rec_56;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "O")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_57 = _fariFloatGuard(5.8, "canonical", "reject");
        const _fari_rec_58 = _fariBrand("record", { found: true, w: _fari_op_57, d: "M2.9,0.2 C1.2,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.2,8.2 2.9,8.2 C4.6,8.2 5.5,6.6 5.5,4.2 C5.5,1.8 4.6,0.2 2.9,0.2 Z" });
        _fari_mr_33 = _fari_rec_58;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "P")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_59 = _fariFloatGuard(5.2, "canonical", "reject");
        const _fari_rec_60 = _fariBrand("record", { found: true, w: _fari_op_59, d: "M0.5,8.2 V0.2 H3.2 C4.4,0.2 5.0,1.0 5.0,2.3 C5.0,3.6 4.4,4.4 3.2,4.4 H0.5" });
        _fari_mr_33 = _fari_rec_60;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "S")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_61 = _fariFloatGuard(5.2, "canonical", "reject");
        const _fari_rec_62 = _fariBrand("record", { found: true, w: _fari_op_61, d: "M4.7,1.4 C4.3,0.5 3.5,0.2 2.5,0.2 C1.2,0.2 0.4,1.0 0.4,2.1 C0.4,3.3 1.4,3.8 2.7,4.2 C4.1,4.6 4.9,5.2 4.9,6.3 C4.9,7.5 3.9,8.2 2.5,8.2 C1.4,8.2 0.6,7.7 0.3,6.8" });
        _fari_mr_33 = _fari_rec_62;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "T")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_63 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_64 = _fariBrand("record", { found: true, w: _fari_op_63, d: "M0.3,0.2 H5.1 M2.7,0.2 V8.2" });
        _fari_mr_33 = _fari_rec_64;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "X")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_65 = _fariFloatGuard(5.4, "canonical", "reject");
        const _fari_rec_66 = _fariBrand("record", { found: true, w: _fari_op_65, d: "M0.4,0.2 L5.0,8.2 M5.0,0.2 L0.4,8.2" });
        _fari_mr_33 = _fari_rec_66;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "a")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_67 = _fariFloatGuard(4.6, "canonical", "reject");
        const _fari_rec_68 = _fariBrand("record", { found: true, w: _fari_op_67, d: "M0.8,3.4 C1.4,2.7 2.4,2.5 3.2,2.8 C3.9,3.1 4.2,3.8 4.2,4.8 V8.2 M4.2,5.2 C2.9,5.0 0.4,5.2 0.4,6.7 C0.4,7.8 1.3,8.3 2.3,8.2 C3.2,8.1 3.8,7.6 4.2,6.9" });
        _fari_mr_33 = _fari_rec_68;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "e")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_69 = _fariFloatGuard(4.8, "canonical", "reject");
        const _fari_rec_70 = _fariBrand("record", { found: true, w: _fari_op_69, d: "M0.4,5.4 H4.5 C4.5,3.7 3.6,2.6 2.4,2.6 C1.1,2.6 0.3,3.8 0.3,5.4 C0.3,7.2 1.2,8.2 2.6,8.2 C3.5,8.2 4.1,7.8 4.5,7.2" });
        _fari_mr_33 = _fari_rec_70;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "g")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_71 = _fariFloatGuard(4.8, "canonical", "reject");
        const _fari_rec_72 = _fariBrand("record", { found: true, w: _fari_op_71, d: "M4.3,2.7 V7.9 C4.3,9.5 3.4,10.2 2.1,10.2 C1.3,10.2 0.7,9.8 0.4,9.2 M4.3,5.2 C4.3,3.7 3.4,2.6 2.2,2.6 C1.0,2.6 0.3,3.7 0.3,5.3 C0.3,6.9 1.0,7.9 2.2,7.9 C3.2,7.9 3.9,7.2 4.3,6.1" });
        _fari_mr_33 = _fari_rec_72;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "i")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_73 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_rec_74 = _fariBrand("record", { found: true, w: _fari_op_73, d: "M1.0,2.8 V8.2 M1.0,0.4 V0.7" });
        _fari_mr_33 = _fari_rec_74;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "l")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_75 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_rec_76 = _fariBrand("record", { found: true, w: _fari_op_75, d: "M1.0,0.2 V8.2" });
        _fari_mr_33 = _fari_rec_76;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "o")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_77 = _fariFloatGuard(4.8, "canonical", "reject");
        const _fari_rec_78 = _fariBrand("record", { found: true, w: _fari_op_77, d: "M2.4,2.6 C1.1,2.6 0.3,3.8 0.3,5.4 C0.3,7.0 1.1,8.2 2.4,8.2 C3.7,8.2 4.5,7.0 4.5,5.4 C4.5,3.8 3.7,2.6 2.4,2.6 Z" });
        _fari_mr_33 = _fari_rec_78;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "p")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_79 = _fariFloatGuard(4.8, "canonical", "reject");
        const _fari_rec_80 = _fariBrand("record", { found: true, w: _fari_op_79, d: "M0.5,2.7 V10.2 M0.5,4.9 C0.9,3.5 1.7,2.6 2.7,2.6 C3.9,2.6 4.5,3.7 4.5,5.3 C4.5,6.9 3.8,8.0 2.7,8.0 C1.7,8.0 0.9,7.2 0.5,6.0" });
        _fari_mr_33 = _fari_rec_80;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (_fariEqTyped(_FARI_SCH_1, _fari_ms_32, "r")) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_81 = _fariFloatGuard(3.4, "canonical", "reject");
        const _fari_rec_82 = _fariBrand("record", { found: true, w: _fari_op_81, d: "M0.6,2.7 V8.2 M0.6,4.5 C1.1,3.2 2.0,2.6 3.1,2.7" });
        _fari_mr_33 = _fari_rec_82;
      }
    }
  }
  if (!_fari_mmatched_34) {
    if (true) {
      if (true) {
        _fari_mmatched_34 = true;
        const _fari_op_83 = _fariFloatGuard(0, "canonical", "reject");
        const _fari_rec_84 = _fariBrand("record", { found: false, w: _fari_op_83, d: "" });
        _fari_mr_33 = _fari_rec_84;
      }
    }
  }
  if (!_fari_mmatched_34) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_33;
}

function gyro_preset_planes(key) {
  key = _fariValidate(_FARI_SCH_3, key, "key");
  const pi = _fariFloatGuard(3.141592653589793, "canonical", "reject");
  const _fari_ms_85 = key;
  let _fari_mr_86 = undefined;
  let _fari_mmatched_87 = false;
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "h")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_88 = _fariFloatGuard(0.35, "canonical", "reject");
        const _fari_op_89 = _fariFloatGuard(0.98, "canonical", "reject");
        const _fari_op_90 = _fariFloatGuard(-(_fariFloatGuard(0.52, "canonical", "reject")), "canonical", "reject");
        const _fari_op_91 = _fariFloatGuard(2.35, "canonical", "reject");
        const _fari_op_92 = _fariFloatGuard(0.22, "canonical", "reject");
        const _fari_op_93 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_94 = _fariBrand("record", { r_frac: _fari_op_88, count: 1, tilt_x: _fari_op_89, tilt_z: _fari_op_90, speed: _fari_op_91, prec: _fari_op_92, lum: _fari_op_93, outer: true });
        const _fari_seq_95 = [_fari_rec_94];
        _fari_mr_86 = _fari_seq_95;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "ne")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_96 = _fariFloatGuard(0.175, "canonical", "reject");
        const _fari_op_97 = _fariFloatGuard(1.1, "canonical", "reject");
        const _fari_op_98 = _fariFloatGuard(0.2, "canonical", "reject");
        const _fari_op_99 = _fariFloatGuard(3.1, "canonical", "reject");
        const _fari_op_100 = _fariFloatGuard(-(_fariFloatGuard(0.18, "canonical", "reject")), "canonical", "reject");
        const _fari_op_101 = _fariFloatGuard(0.6, "canonical", "reject");
        const _fari_rec_102 = _fariBrand("record", { r_frac: _fari_op_96, count: 2, tilt_x: _fari_op_97, tilt_z: _fari_op_98, speed: _fari_op_99, prec: _fari_op_100, lum: _fari_op_101, outer: false });
        const _fari_op_103 = _fari_rec_102;
        const _fari_op_104 = _fariFloatGuard(0.365, "canonical", "reject");
        const _fari_op_105 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_106 = _fariFloatGuard(-(_fariFloatGuard(0.68, "canonical", "reject")), "canonical", "reject");
        const _fari_op_107 = _fariFloatGuard(1.55, "canonical", "reject");
        const _fari_op_108 = _fariFloatGuard(0.14, "canonical", "reject");
        const _fari_op_109 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_110 = _fariBrand("record", { r_frac: _fari_op_104, count: 4, tilt_x: _fari_op_105, tilt_z: _fari_op_106, speed: _fari_op_107, prec: _fari_op_108, lum: _fari_op_109, outer: true });
        const _fari_op_111 = _fari_rec_110;
        const _fari_op_112 = _fariFloatGuard(0.365, "canonical", "reject");
        const _fari_op_113 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_114 = _fariFloatGuard(0.89, "canonical", "reject");
        const _fari_op_115 = _fariFloatGuard(-(_fariFloatGuard(1.55, "canonical", "reject")), "canonical", "reject");
        const _fari_op_116 = _fariFloatGuard(0.14, "canonical", "reject");
        const _fari_op_117 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_118 = _fariBrand("record", { r_frac: _fari_op_112, count: 4, tilt_x: _fari_op_113, tilt_z: _fari_op_114, speed: _fari_op_115, prec: _fari_op_116, lum: _fari_op_117, outer: true });
        const _fari_seq_119 = [_fari_op_103, _fari_op_111, _fari_rec_118];
        _fari_mr_86 = _fari_seq_119;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "ti")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_120 = _fariFloatGuard(0.12, "canonical", "reject");
        const _fari_op_121 = _fariFloatGuard(1.05, "canonical", "reject");
        const _fari_op_122 = _fariFloatGuard(0, "canonical", "reject");
        const _fari_op_123 = _fariFloatGuard(3.6, "canonical", "reject");
        const _fari_op_124 = _fariFloatGuard(-(_fariFloatGuard(0.2, "canonical", "reject")), "canonical", "reject");
        const _fari_op_125 = _fariFloatGuard(0.38, "canonical", "reject");
        const _fari_rec_126 = _fariBrand("record", { r_frac: _fari_op_120, count: 2, tilt_x: _fari_op_121, tilt_z: _fari_op_122, speed: _fari_op_123, prec: _fari_op_124, lum: _fari_op_125, outer: false });
        const _fari_op_127 = _fari_rec_126;
        const _fari_op_128 = _fariFloatGuard(0.205, "canonical", "reject");
        const _fari_op_129 = _fariFloatGuard(0.88, "canonical", "reject");
        const _fari_op_130 = _fariFloatGuard(0.55, "canonical", "reject");
        const _fari_op_131 = _fariFloatGuard(2.35, "canonical", "reject");
        const _fari_op_132 = _fariFloatGuard(0.12, "canonical", "reject");
        const _fari_op_133 = _fariFloatGuard(0.5, "canonical", "reject");
        const _fari_rec_134 = _fariBrand("record", { r_frac: _fari_op_128, count: 4, tilt_x: _fari_op_129, tilt_z: _fari_op_130, speed: _fari_op_131, prec: _fari_op_132, lum: _fari_op_133, outer: false });
        const _fari_op_135 = _fari_rec_134;
        const _fari_op_136 = _fariFloatGuard(0.205, "canonical", "reject");
        const _fari_op_137 = _fariFloatGuard(0.88, "canonical", "reject");
        const _fari_op_138 = _fariFloatGuard(-(_fariFloatGuard(1.02, "canonical", "reject")), "canonical", "reject");
        const _fari_op_139 = _fariFloatGuard(-(_fariFloatGuard(2.35, "canonical", "reject")), "canonical", "reject");
        const _fari_op_140 = _fariFloatGuard(0.12, "canonical", "reject");
        const _fari_op_141 = _fariFloatGuard(0.5, "canonical", "reject");
        const _fari_rec_142 = _fariBrand("record", { r_frac: _fari_op_136, count: 4, tilt_x: _fari_op_137, tilt_z: _fari_op_138, speed: _fari_op_139, prec: _fari_op_140, lum: _fari_op_141, outer: false });
        const _fari_op_143 = _fari_rec_142;
        const _fari_op_144 = _fariFloatGuard(0.305, "canonical", "reject");
        const _fari_op_145 = _fariFloatGuard(0.96, "canonical", "reject");
        const _fari_op_146 = _fariFloatGuard(-(_fariFloatGuard(0.45, "canonical", "reject")), "canonical", "reject");
        const _fari_op_147 = _fariFloatGuard(1.65, "canonical", "reject");
        const _fari_op_148 = _fariFloatGuard(-(_fariFloatGuard(0.1, "canonical", "reject")), "canonical", "reject");
        const _fari_op_149 = _fariFloatGuard(0.76, "canonical", "reject");
        const _fari_rec_150 = _fariBrand("record", { r_frac: _fari_op_144, count: 5, tilt_x: _fari_op_145, tilt_z: _fari_op_146, speed: _fari_op_147, prec: _fari_op_148, lum: _fari_op_149, outer: false });
        const _fari_op_151 = _fari_rec_150;
        const _fari_op_152 = _fariFloatGuard(0.305, "canonical", "reject");
        const _fari_op_153 = _fariFloatGuard(0.96, "canonical", "reject");
        const _fari_op_154 = _fariFloatGuard(1.12, "canonical", "reject");
        const _fari_op_155 = _fariFloatGuard(-(_fariFloatGuard(1.65, "canonical", "reject")), "canonical", "reject");
        const _fari_op_156 = _fariFloatGuard(-(_fariFloatGuard(0.1, "canonical", "reject")), "canonical", "reject");
        const _fari_op_157 = _fariFloatGuard(0.76, "canonical", "reject");
        const _fari_rec_158 = _fariBrand("record", { r_frac: _fari_op_152, count: 5, tilt_x: _fari_op_153, tilt_z: _fari_op_154, speed: _fari_op_155, prec: _fari_op_156, lum: _fari_op_157, outer: false });
        const _fari_op_159 = _fari_rec_158;
        const _fari_op_160 = _fariFloatGuard(0.395, "canonical", "reject");
        const _fari_op_161 = _fariFloatGuard(0.78, "canonical", "reject");
        const _fari_op_162 = _fariFloatGuard(0.28, "canonical", "reject");
        const _fari_op_163 = _fariFloatGuard(1.15, "canonical", "reject");
        const _fari_op_164 = _fariFloatGuard(0.16, "canonical", "reject");
        const _fari_op_165 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_166 = _fariBrand("record", { r_frac: _fari_op_160, count: 2, tilt_x: _fari_op_161, tilt_z: _fari_op_162, speed: _fari_op_163, prec: _fari_op_164, lum: _fari_op_165, outer: true });
        const _fari_seq_167 = [_fari_op_127, _fari_op_135, _fari_op_143, _fari_op_151, _fari_op_159, _fari_rec_166];
        _fari_mr_86 = _fari_seq_167;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "kr")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_168 = _fariFloatGuard(0.11, "canonical", "reject");
        const _fari_op_169 = _fariFloatGuard(1.08, "canonical", "reject");
        const _fari_op_170 = _fariFloatGuard(0.1, "canonical", "reject");
        const _fari_op_171 = _fariFloatGuard(3.8, "canonical", "reject");
        const _fari_op_172 = _fariFloatGuard(-(_fariFloatGuard(0.22, "canonical", "reject")), "canonical", "reject");
        const _fari_op_173 = _fariFloatGuard(0.3, "canonical", "reject");
        const _fari_rec_174 = _fariBrand("record", { r_frac: _fari_op_168, count: 2, tilt_x: _fari_op_169, tilt_z: _fari_op_170, speed: _fari_op_171, prec: _fari_op_172, lum: _fari_op_173, outer: false });
        const _fari_op_175 = _fari_rec_174;
        const _fari_op_176 = _fariFloatGuard(0.19, "canonical", "reject");
        const _fari_op_177 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_178 = _fariFloatGuard(0.4, "canonical", "reject");
        const _fari_op_179 = _fariFloatGuard(2.5, "canonical", "reject");
        const _fari_op_180 = _fariFloatGuard(0.14, "canonical", "reject");
        const _fari_op_181 = _fariFloatGuard(0.42, "canonical", "reject");
        const _fari_rec_182 = _fariBrand("record", { r_frac: _fari_op_176, count: 4, tilt_x: _fari_op_177, tilt_z: _fari_op_178, speed: _fari_op_179, prec: _fari_op_180, lum: _fari_op_181, outer: false });
        const _fari_op_183 = _fari_rec_182;
        const _fari_op_184 = _fariFloatGuard(0.19, "canonical", "reject");
        const _fari_op_185 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_186 = _fariFloatGuard(0.4, "canonical", "reject");
        const _fari_op_187 = pi;
        const _fari_op_188 = _fariFloatGuard((_fari_op_186) + (_fariFloatDiv(_fari_op_187, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_189 = _fariFloatGuard(-(_fariFloatGuard(2.5, "canonical", "reject")), "canonical", "reject");
        const _fari_op_190 = _fariFloatGuard(0.14, "canonical", "reject");
        const _fari_op_191 = _fariFloatGuard(0.42, "canonical", "reject");
        const _fari_rec_192 = _fariBrand("record", { r_frac: _fari_op_184, count: 4, tilt_x: _fari_op_185, tilt_z: _fari_op_188, speed: _fari_op_189, prec: _fari_op_190, lum: _fari_op_191, outer: false });
        const _fari_op_193 = _fari_rec_192;
        const _fari_op_194 = _fariFloatGuard(0.295, "canonical", "reject");
        const _fari_op_195 = _fariFloatGuard(0.96, "canonical", "reject");
        const _fari_op_196 = _fariFloatGuard(0, "canonical", "reject");
        const _fari_op_197 = _fariFloatGuard(1.65, "canonical", "reject");
        const _fari_op_198 = _fariFloatGuard(-(_fariFloatGuard(0.1, "canonical", "reject")), "canonical", "reject");
        const _fari_op_199 = _fariFloatGuard(0.68, "canonical", "reject");
        const _fari_rec_200 = _fariBrand("record", { r_frac: _fari_op_194, count: 6, tilt_x: _fari_op_195, tilt_z: _fari_op_196, speed: _fari_op_197, prec: _fari_op_198, lum: _fari_op_199, outer: false });
        const _fari_op_201 = _fari_rec_200;
        const _fari_op_202 = _fariFloatGuard(0.295, "canonical", "reject");
        const _fari_op_203 = _fariFloatGuard(0.96, "canonical", "reject");
        const _fari_op_204 = pi;
        const _fari_op_205 = _fariFloatDiv(_fari_op_204, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject");
        const _fari_op_206 = _fariFloatGuard(-(_fariFloatGuard(1.65, "canonical", "reject")), "canonical", "reject");
        const _fari_op_207 = _fariFloatGuard(-(_fariFloatGuard(0.1, "canonical", "reject")), "canonical", "reject");
        const _fari_op_208 = _fariFloatGuard(0.68, "canonical", "reject");
        const _fari_rec_209 = _fariBrand("record", { r_frac: _fari_op_202, count: 6, tilt_x: _fari_op_203, tilt_z: _fari_op_205, speed: _fari_op_206, prec: _fari_op_207, lum: _fari_op_208, outer: false });
        const _fari_op_210 = _fari_rec_209;
        const _fari_op_211 = _fariFloatGuard(0.295, "canonical", "reject");
        const _fari_op_212 = _fariFloatGuard(0.96, "canonical", "reject");
        const _fari_op_213 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_op_214 = _fariFloatGuard((_fari_op_213) * (pi), "canonical", "reject");
        const _fari_op_215 = _fariFloatDiv(_fari_op_214, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject");
        const _fari_op_216 = _fariFloatGuard(1.65, "canonical", "reject");
        const _fari_op_217 = _fariFloatGuard(-(_fariFloatGuard(0.1, "canonical", "reject")), "canonical", "reject");
        const _fari_op_218 = _fariFloatGuard(0.68, "canonical", "reject");
        const _fari_rec_219 = _fariBrand("record", { r_frac: _fari_op_211, count: 6, tilt_x: _fari_op_212, tilt_z: _fari_op_215, speed: _fari_op_216, prec: _fari_op_217, lum: _fari_op_218, outer: false });
        const _fari_op_220 = _fari_rec_219;
        const _fari_op_221 = _fariFloatGuard(0.395, "canonical", "reject");
        const _fari_op_222 = _fariFloatGuard(0.84, "canonical", "reject");
        const _fari_op_223 = _fariFloatGuard(-(_fariFloatGuard(0.58, "canonical", "reject")), "canonical", "reject");
        const _fari_op_224 = _fariFloatGuard(1.15, "canonical", "reject");
        const _fari_op_225 = _fariFloatGuard(0.13, "canonical", "reject");
        const _fari_op_226 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_227 = _fariBrand("record", { r_frac: _fari_op_221, count: 4, tilt_x: _fari_op_222, tilt_z: _fari_op_223, speed: _fari_op_224, prec: _fari_op_225, lum: _fari_op_226, outer: true });
        const _fari_op_228 = _fari_rec_227;
        const _fari_op_229 = _fariFloatGuard(0.395, "canonical", "reject");
        const _fari_op_230 = _fariFloatGuard(0.84, "canonical", "reject");
        const _fari_op_231 = _fariFloatGuard(-(_fariFloatGuard(0.58, "canonical", "reject")), "canonical", "reject");
        const _fari_op_232 = pi;
        const _fari_op_233 = _fariFloatGuard((_fari_op_231) + (_fariFloatDiv(_fari_op_232, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_234 = _fariFloatGuard(-(_fariFloatGuard(1.15, "canonical", "reject")), "canonical", "reject");
        const _fari_op_235 = _fariFloatGuard(0.13, "canonical", "reject");
        const _fari_op_236 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_237 = _fariBrand("record", { r_frac: _fari_op_229, count: 4, tilt_x: _fari_op_230, tilt_z: _fari_op_233, speed: _fari_op_234, prec: _fari_op_235, lum: _fari_op_236, outer: true });
        const _fari_seq_238 = [_fari_op_175, _fari_op_183, _fari_op_193, _fari_op_201, _fari_op_210, _fari_op_220, _fari_op_228, _fari_rec_237];
        _fari_mr_86 = _fari_seq_238;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "xe")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_239 = _fariFloatGuard(0.095, "canonical", "reject");
        const _fari_op_240 = _fariFloatGuard(1.06, "canonical", "reject");
        const _fari_op_241 = _fariFloatGuard(0.15, "canonical", "reject");
        const _fari_op_242 = _fariFloatGuard(4.1, "canonical", "reject");
        const _fari_op_243 = _fariFloatGuard(-(_fariFloatGuard(0.24, "canonical", "reject")), "canonical", "reject");
        const _fari_op_244 = _fariFloatGuard(0.24, "canonical", "reject");
        const _fari_rec_245 = _fariBrand("record", { r_frac: _fari_op_239, count: 2, tilt_x: _fari_op_240, tilt_z: _fari_op_241, speed: _fari_op_242, prec: _fari_op_243, lum: _fari_op_244, outer: false });
        const _fari_op_246 = _fari_rec_245;
        const _fari_op_247 = _fariFloatGuard(0.16, "canonical", "reject");
        const _fari_op_248 = _fariFloatGuard(0.9, "canonical", "reject");
        const _fari_op_249 = _fariFloatGuard(0.35, "canonical", "reject");
        const _fari_op_250 = _fariFloatGuard(2.8, "canonical", "reject");
        const _fari_op_251 = _fariFloatGuard(0.15, "canonical", "reject");
        const _fari_op_252 = _fariFloatGuard(0.32, "canonical", "reject");
        const _fari_rec_253 = _fariBrand("record", { r_frac: _fari_op_247, count: 4, tilt_x: _fari_op_248, tilt_z: _fari_op_249, speed: _fari_op_250, prec: _fari_op_251, lum: _fari_op_252, outer: false });
        const _fari_op_254 = _fari_rec_253;
        const _fari_op_255 = _fariFloatGuard(0.16, "canonical", "reject");
        const _fari_op_256 = _fariFloatGuard(0.9, "canonical", "reject");
        const _fari_op_257 = _fariFloatGuard(0.35, "canonical", "reject");
        const _fari_op_258 = pi;
        const _fari_op_259 = _fariFloatGuard((_fari_op_257) + (_fariFloatDiv(_fari_op_258, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_260 = _fariFloatGuard(-(_fariFloatGuard(2.8, "canonical", "reject")), "canonical", "reject");
        const _fari_op_261 = _fariFloatGuard(0.15, "canonical", "reject");
        const _fari_op_262 = _fariFloatGuard(0.32, "canonical", "reject");
        const _fari_rec_263 = _fariBrand("record", { r_frac: _fari_op_255, count: 4, tilt_x: _fari_op_256, tilt_z: _fari_op_259, speed: _fari_op_260, prec: _fari_op_261, lum: _fari_op_262, outer: false });
        const _fari_op_264 = _fari_rec_263;
        const _fari_op_265 = _fariFloatGuard(0.235, "canonical", "reject");
        const _fari_op_266 = _fariFloatGuard(0.98, "canonical", "reject");
        const _fari_op_267 = _fariFloatGuard(0.2, "canonical", "reject");
        const _fari_op_268 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_op_269 = _fariFloatGuard(-(_fariFloatGuard(0.12, "canonical", "reject")), "canonical", "reject");
        const _fari_op_270 = _fariFloatGuard(0.46, "canonical", "reject");
        const _fari_rec_271 = _fariBrand("record", { r_frac: _fari_op_265, count: 6, tilt_x: _fari_op_266, tilt_z: _fari_op_267, speed: _fari_op_268, prec: _fari_op_269, lum: _fari_op_270, outer: false });
        const _fari_op_272 = _fari_rec_271;
        const _fari_op_273 = _fariFloatGuard(0.235, "canonical", "reject");
        const _fari_op_274 = _fariFloatGuard(0.98, "canonical", "reject");
        const _fari_op_275 = _fariFloatGuard(0.2, "canonical", "reject");
        const _fari_op_276 = pi;
        const _fari_op_277 = _fariFloatGuard((_fari_op_275) + (_fariFloatDiv(_fari_op_276, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_278 = _fariFloatGuard(-(_fariFloatGuard(2, "canonical", "reject")), "canonical", "reject");
        const _fari_op_279 = _fariFloatGuard(-(_fariFloatGuard(0.12, "canonical", "reject")), "canonical", "reject");
        const _fari_op_280 = _fariFloatGuard(0.46, "canonical", "reject");
        const _fari_rec_281 = _fariBrand("record", { r_frac: _fari_op_273, count: 6, tilt_x: _fari_op_274, tilt_z: _fari_op_277, speed: _fari_op_278, prec: _fari_op_279, lum: _fari_op_280, outer: false });
        const _fari_op_282 = _fari_rec_281;
        const _fari_op_283 = _fariFloatGuard(0.235, "canonical", "reject");
        const _fari_op_284 = _fariFloatGuard(0.98, "canonical", "reject");
        const _fari_op_285 = _fariFloatGuard(0.2, "canonical", "reject");
        const _fari_op_286 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_op_287 = _fariFloatGuard((_fari_op_286) * (pi), "canonical", "reject");
        const _fari_op_288 = _fariFloatGuard((_fari_op_285) + (_fariFloatDiv(_fari_op_287, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_289 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_op_290 = _fariFloatGuard(-(_fariFloatGuard(0.12, "canonical", "reject")), "canonical", "reject");
        const _fari_op_291 = _fariFloatGuard(0.46, "canonical", "reject");
        const _fari_rec_292 = _fariBrand("record", { r_frac: _fari_op_283, count: 6, tilt_x: _fari_op_284, tilt_z: _fari_op_288, speed: _fari_op_289, prec: _fari_op_290, lum: _fari_op_291, outer: false });
        const _fari_op_293 = _fari_rec_292;
        const _fari_op_294 = _fariFloatGuard(0.32, "canonical", "reject");
        const _fari_op_295 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_296 = _fariFloatGuard(0.72, "canonical", "reject");
        const _fari_op_297 = _fariFloatGuard(-(_fariFloatGuard(1.45, "canonical", "reject")), "canonical", "reject");
        const _fari_op_298 = _fariFloatGuard(0.09, "canonical", "reject");
        const _fari_op_299 = _fariFloatGuard(0.7, "canonical", "reject");
        const _fari_rec_300 = _fariBrand("record", { r_frac: _fari_op_294, count: 6, tilt_x: _fari_op_295, tilt_z: _fari_op_296, speed: _fari_op_297, prec: _fari_op_298, lum: _fari_op_299, outer: false });
        const _fari_op_301 = _fari_rec_300;
        const _fari_op_302 = _fariFloatGuard(0.32, "canonical", "reject");
        const _fari_op_303 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_304 = _fariFloatGuard(0.72, "canonical", "reject");
        const _fari_op_305 = pi;
        const _fari_op_306 = _fariFloatGuard((_fari_op_304) + (_fariFloatDiv(_fari_op_305, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_307 = _fariFloatGuard(1.45, "canonical", "reject");
        const _fari_op_308 = _fariFloatGuard(0.09, "canonical", "reject");
        const _fari_op_309 = _fariFloatGuard(0.7, "canonical", "reject");
        const _fari_rec_310 = _fariBrand("record", { r_frac: _fari_op_302, count: 6, tilt_x: _fari_op_303, tilt_z: _fari_op_306, speed: _fari_op_307, prec: _fari_op_308, lum: _fari_op_309, outer: false });
        const _fari_op_311 = _fari_rec_310;
        const _fari_op_312 = _fariFloatGuard(0.32, "canonical", "reject");
        const _fari_op_313 = _fariFloatGuard(0.92, "canonical", "reject");
        const _fari_op_314 = _fariFloatGuard(0.72, "canonical", "reject");
        const _fari_op_315 = _fariFloatGuard(2, "canonical", "reject");
        const _fari_op_316 = _fariFloatGuard((_fari_op_315) * (pi), "canonical", "reject");
        const _fari_op_317 = _fariFloatGuard((_fari_op_314) + (_fariFloatDiv(_fari_op_316, _fariFloatGuard(3, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_318 = _fariFloatGuard(-(_fariFloatGuard(1.45, "canonical", "reject")), "canonical", "reject");
        const _fari_op_319 = _fariFloatGuard(0.09, "canonical", "reject");
        const _fari_op_320 = _fariFloatGuard(0.7, "canonical", "reject");
        const _fari_rec_321 = _fariBrand("record", { r_frac: _fari_op_312, count: 6, tilt_x: _fari_op_313, tilt_z: _fari_op_317, speed: _fari_op_318, prec: _fari_op_319, lum: _fari_op_320, outer: false });
        const _fari_op_322 = _fari_rec_321;
        const _fari_op_323 = _fariFloatGuard(0.405, "canonical", "reject");
        const _fari_op_324 = _fariFloatGuard(0.82, "canonical", "reject");
        const _fari_op_325 = _fariFloatGuard(-(_fariFloatGuard(0.42, "canonical", "reject")), "canonical", "reject");
        const _fari_op_326 = _fariFloatGuard(1.05, "canonical", "reject");
        const _fari_op_327 = _fariFloatGuard(-(_fariFloatGuard(0.11, "canonical", "reject")), "canonical", "reject");
        const _fari_op_328 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_329 = _fariBrand("record", { r_frac: _fari_op_323, count: 4, tilt_x: _fari_op_324, tilt_z: _fari_op_325, speed: _fari_op_326, prec: _fari_op_327, lum: _fari_op_328, outer: true });
        const _fari_op_330 = _fari_rec_329;
        const _fari_op_331 = _fariFloatGuard(0.405, "canonical", "reject");
        const _fari_op_332 = _fariFloatGuard(0.82, "canonical", "reject");
        const _fari_op_333 = _fariFloatGuard(-(_fariFloatGuard(0.42, "canonical", "reject")), "canonical", "reject");
        const _fari_op_334 = pi;
        const _fari_op_335 = _fariFloatGuard((_fari_op_333) + (_fariFloatDiv(_fari_op_334, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_336 = _fariFloatGuard(-(_fariFloatGuard(1.05, "canonical", "reject")), "canonical", "reject");
        const _fari_op_337 = _fariFloatGuard(-(_fariFloatGuard(0.11, "canonical", "reject")), "canonical", "reject");
        const _fari_op_338 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_339 = _fariBrand("record", { r_frac: _fari_op_331, count: 4, tilt_x: _fari_op_332, tilt_z: _fari_op_335, speed: _fari_op_336, prec: _fari_op_337, lum: _fari_op_338, outer: true });
        const _fari_seq_340 = [_fari_op_246, _fari_op_254, _fari_op_264, _fari_op_272, _fari_op_282, _fari_op_293, _fari_op_301, _fari_op_311, _fari_op_322, _fari_op_330, _fari_rec_339];
        _fari_mr_86 = _fari_seq_340;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "pro-next")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_341 = _fariFloatGuard(0.37, "canonical", "reject");
        const _fari_op_342 = _fariFloatGuard(0.94, "canonical", "reject");
        const _fari_op_343 = _fariFloatGuard(-(_fariFloatGuard(0.78, "canonical", "reject")), "canonical", "reject");
        const _fari_op_344 = _fariFloatGuard(2.2, "canonical", "reject");
        const _fari_op_345 = _fariFloatGuard(0.16, "canonical", "reject");
        const _fari_op_346 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_347 = _fariBrand("record", { r_frac: _fari_op_341, count: 2, tilt_x: _fari_op_342, tilt_z: _fari_op_343, speed: _fari_op_344, prec: _fari_op_345, lum: _fari_op_346, outer: true });
        const _fari_op_348 = _fari_rec_347;
        const _fari_op_349 = _fariFloatGuard(0.37, "canonical", "reject");
        const _fari_op_350 = _fariFloatGuard(0.94, "canonical", "reject");
        const _fari_op_351 = _fariFloatGuard(0.78, "canonical", "reject");
        const _fari_op_352 = _fariFloatGuard(-(_fariFloatGuard(2.2, "canonical", "reject")), "canonical", "reject");
        const _fari_op_353 = _fariFloatGuard(-(_fariFloatGuard(0.16, "canonical", "reject")), "canonical", "reject");
        const _fari_op_354 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_355 = _fariBrand("record", { r_frac: _fari_op_349, count: 2, tilt_x: _fari_op_350, tilt_z: _fari_op_351, speed: _fari_op_352, prec: _fari_op_353, lum: _fari_op_354, outer: true });
        const _fari_seq_356 = [_fari_op_348, _fari_rec_355];
        _fari_mr_86 = _fari_seq_356;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "flash-next")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_357 = _fariFloatGuard(0.27, "canonical", "reject");
        const _fari_op_358 = _fariFloatGuard(1.04, "canonical", "reject");
        const _fari_op_359 = _fariFloatGuard(0.42, "canonical", "reject");
        const _fari_op_360 = _fariFloatGuard(-(_fariFloatGuard(3.2, "canonical", "reject")), "canonical", "reject");
        const _fari_op_361 = _fariFloatGuard(-(_fariFloatGuard(0.22, "canonical", "reject")), "canonical", "reject");
        const _fari_op_362 = _fariFloatGuard(0.68, "canonical", "reject");
        const _fari_rec_363 = _fariBrand("record", { r_frac: _fari_op_357, count: 2, tilt_x: _fari_op_358, tilt_z: _fari_op_359, speed: _fari_op_360, prec: _fari_op_361, lum: _fari_op_362, outer: false });
        const _fari_op_364 = _fari_rec_363;
        const _fari_op_365 = _fariFloatGuard(0.38, "canonical", "reject");
        const _fari_op_366 = _fariFloatGuard(0.86, "canonical", "reject");
        const _fari_op_367 = _fariFloatGuard(-(_fariFloatGuard(0.46, "canonical", "reject")), "canonical", "reject");
        const _fari_op_368 = _fariFloatGuard(4.4, "canonical", "reject");
        const _fari_op_369 = _fariFloatGuard(0.28, "canonical", "reject");
        const _fari_op_370 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_371 = _fariBrand("record", { r_frac: _fari_op_365, count: 3, tilt_x: _fari_op_366, tilt_z: _fari_op_367, speed: _fari_op_368, prec: _fari_op_369, lum: _fari_op_370, outer: true });
        const _fari_seq_372 = [_fari_op_364, _fari_rec_371];
        _fari_mr_86 = _fari_seq_372;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "flash-lite")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_373 = _fariFloatGuard(0.34, "canonical", "reject");
        const _fari_op_374 = _fariFloatGuard(0.9, "canonical", "reject");
        const _fari_op_375 = _fariFloatGuard(-(_fariFloatGuard(0.48, "canonical", "reject")), "canonical", "reject");
        const _fari_op_376 = _fariFloatGuard(3.6, "canonical", "reject");
        const _fari_op_377 = _fariFloatGuard(0.18, "canonical", "reject");
        const _fari_op_378 = _fariFloatGuard(0.95, "canonical", "reject");
        const _fari_rec_379 = _fariBrand("record", { r_frac: _fari_op_373, count: 1, tilt_x: _fari_op_374, tilt_z: _fari_op_375, speed: _fari_op_376, prec: _fari_op_377, lum: _fari_op_378, outer: true });
        const _fari_seq_380 = [_fari_rec_379];
        _fari_mr_86 = _fari_seq_380;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (_fariEqTyped(_FARI_SCH_3, _fari_ms_85, "3p")) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_op_381 = _fariFloatGuard(0.365, "canonical", "reject");
        const _fari_op_382 = _fariFloatGuard(0.9, "canonical", "reject");
        const _fari_op_383 = _fariFloatGuard(-(_fariFloatGuard(0.52, "canonical", "reject")), "canonical", "reject");
        const _fari_op_384 = _fariFloatGuard(1.75, "canonical", "reject");
        const _fari_op_385 = _fariFloatGuard(0.14, "canonical", "reject");
        const _fari_op_386 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_387 = _fariBrand("record", { r_frac: _fari_op_381, count: 3, tilt_x: _fari_op_382, tilt_z: _fari_op_383, speed: _fari_op_384, prec: _fari_op_385, lum: _fari_op_386, outer: true });
        const _fari_op_388 = _fari_rec_387;
        const _fari_op_389 = _fariFloatGuard(0.365, "canonical", "reject");
        const _fari_op_390 = _fariFloatGuard(0.9, "canonical", "reject");
        const _fari_op_391 = _fariFloatGuard(-(_fariFloatGuard(0.52, "canonical", "reject")), "canonical", "reject");
        const _fari_op_392 = pi;
        const _fari_op_393 = _fariFloatGuard((_fari_op_391) + (_fariFloatDiv(_fari_op_392, _fariFloatGuard(2, "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_394 = _fariFloatGuard(-(_fariFloatGuard(1.75, "canonical", "reject")), "canonical", "reject");
        const _fari_op_395 = _fariFloatGuard(-(_fariFloatGuard(0.14, "canonical", "reject")), "canonical", "reject");
        const _fari_op_396 = _fariFloatGuard(1, "canonical", "reject");
        const _fari_rec_397 = _fariBrand("record", { r_frac: _fari_op_389, count: 3, tilt_x: _fari_op_390, tilt_z: _fari_op_393, speed: _fari_op_394, prec: _fari_op_395, lum: _fari_op_396, outer: true });
        const _fari_seq_398 = [_fari_op_388, _fari_rec_397];
        _fari_mr_86 = _fari_seq_398;
      }
    }
  }
  if (!_fari_mmatched_87) {
    if (true) {
      if (true) {
        _fari_mmatched_87 = true;
        const _fari_seq_399 = [];
        _fari_mr_86 = _fari_seq_399;
      }
    }
  }
  if (!_fari_mmatched_87) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_86;
}

function shell_lum_factor(m, i) {
  const _fari_op_400 = m;
  let _fari_or_401 = true;
  if (!(_fariEqTyped(_FARI_SCH_2, _fari_op_400, 1))) {
    const _fari_op_402 = i;
    const _fari_op_403 = m;
    _fari_or_401 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_402, _fariIntSub("Int32", _fari_op_403, 1, "checked")));
  }
  if (_fari_or_401) {
    return _fariFloatGuard(1, "canonical", "reject");
  }
  const _fari_op_404 = i;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_404, 0)) {
    return _fariFloatGuard(0.3, "canonical", "reject");
  }
  const _fari_op_405 = m;
  let _fari_and_406 = false;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_405, 3)) {
    const _fari_op_407 = i;
    _fari_and_406 = Boolean(_fariEqTyped(_FARI_SCH_2, _fari_op_407, 1));
  }
  if (_fari_and_406) {
    return _fariFloatGuard(0.49, "canonical", "reject");
  }
  const _fari_op_408 = m;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_408, 4)) {
    const _fari_op_409 = i;
    let _fari_if_410;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_409, 1)) {
      _fari_if_410 = _fariFloatGuard(0.41, "canonical", "reject");
    } else {
      _fari_if_410 = _fariFloatGuard(0.58, "canonical", "reject");
    }
    return _fari_if_410;
  }
  const _fari_op_411 = m;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_411, 5)) {
    const _fari_op_412 = i;
    let _fari_if_413;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_412, 1)) {
      _fari_if_413 = _fariFloatGuard(0.37, "canonical", "reject");
    } else {
      const _fari_op_414 = i;
      let _fari_if_415;
      if (_fariEqTyped(_FARI_SCH_2, _fari_op_414, 2)) {
        _fari_if_415 = _fariFloatGuard(0.49, "canonical", "reject");
      } else {
        _fari_if_415 = _fariFloatGuard(0.63, "canonical", "reject");
      }
      _fari_if_413 = _fari_if_415;
    }
    return _fari_if_413;
  }
  return _fariFloatGuard(0.45, "canonical", "reject");
}

function build_gyro_planes_list(shells) {
  shells = _fariValidate(_FARI_SCH_5, shells, "shells");
  const m = _fariCastNumeric(BigInt(shells.length), "UInt64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_416 = m;
  let _fari_if_417;
  if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_416, 5) >= 0)) {
    _fari_if_417 = _fariFloatGuard(0.095, "canonical", "reject");
  } else {
    const _fari_op_418 = m;
    let _fari_if_419;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_418, 4)) {
      _fari_if_419 = _fariFloatGuard(0.115, "canonical", "reject");
    } else {
      const _fari_op_420 = m;
      let _fari_if_421;
      if (_fariEqTyped(_FARI_SCH_2, _fari_op_420, 3)) {
        _fari_if_421 = _fariFloatGuard(0.145, "canonical", "reject");
      } else {
        const _fari_op_422 = m;
        let _fari_if_423;
        if (_fariEqTyped(_FARI_SCH_2, _fari_op_422, 2)) {
          _fari_if_423 = _fariFloatGuard(0.175, "canonical", "reject");
        } else {
          _fari_if_423 = _fariFloatGuard(0.35, "canonical", "reject");
        }
        _fari_if_421 = _fari_if_423;
      }
      _fari_if_419 = _fari_if_421;
    }
    _fari_if_417 = _fari_if_419;
  }
  const min_r = _fari_if_417;
  const _fari_op_424 = m;
  let _fari_if_425;
  if (_fariEqTyped(_FARI_SCH_2, _fari_op_424, 1)) {
    _fari_if_425 = _fariFloatGuard(0.35, "canonical", "reject");
  } else {
    _fari_if_425 = _fariFloatGuard(0.395, "canonical", "reject");
  }
  const max_r = _fari_if_425;
  const pi = _fariFloatGuard(3.141592653589793, "canonical", "reject");
  let i = 0;
  const _fari_seq_426 = [];
  let acc = _fari_seq_426;
  let _fari_rep_res_427 = null;
  let _fari_rep_brk_428 = false;
  _fari_rep_1: for (let _fari_rit_429 = 0n; _fari_rit_429 < 10n; _fari_rit_429++) {
    const _fari_op_430 = i;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_430, m) >= 0)) {
      _fari_rep_res_427 = acc;
      _fari_rep_brk_428 = true;
      break _fari_rep_1;
    }
    const _fari_op_431 = shells;
    const _fari_op_432 = _fariSeqGet(_fari_op_431, _fariCastNumeric(i, "Int32", "UInt64", 0, 0, "half_even", "checked", "reject", "reject"), "option", null);
    let _fari_uwo_433;
    if (_fari_op_432 && (_fariBrandOf(_fari_op_432) === "option" || _fariBrandOf(_fari_op_432) === undefined) && _fari_op_432.tag === "some") {
      _fari_uwo_433 = _fari_op_432.value;
    } else {
      _fari_uwo_433 = 1;
    }
    const raw_n = _fari_uwo_433;
    const _fari_op_434 = raw_n;
    let _fari_if_435;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_434, 1) < 0)) {
      _fari_if_435 = 1;
    } else {
      _fari_if_435 = raw_n;
    }
    const n = _fari_if_435;
    const _fari_op_436 = m;
    let _fari_if_437;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_436, 1)) {
      _fari_if_437 = _fariFloatGuard(1, "canonical", "reject");
    } else {
      const _fari_op_438 = _fariCastNumeric(i, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
      const _fari_op_439 = m;
      _fari_if_437 = _fariFloatDiv(_fari_op_438, _fariCastNumeric(_fariIntSub("Int32", _fari_op_439, 1, "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject");
    }
    const frac = _fari_if_437;
    const _fari_op_440 = m;
    let _fari_if_441;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_440, 1)) {
      _fari_if_441 = _fariFloatGuard(0.35, "canonical", "reject");
    } else {
      const _fari_op_442 = min_r;
      const _fari_op_443 = frac;
      const _fari_op_444 = max_r;
      _fari_if_441 = _fariFloatGuard((_fari_op_442) + (_fariFloatGuard((_fari_op_443) * (_fariFloatGuard((_fari_op_444) - (min_r), "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    }
    const r_frac = _fari_if_441;
    const _fari_op_445 = i;
    const _fari_op_446 = m;
    const outer = _fariEqTyped(_FARI_SCH_2, _fari_op_445, _fariIntSub("Int32", _fari_op_446, 1, "checked"));
    const _fari_op_447 = m;
    const _fari_call_448 = shell_lum_factor(_fari_op_447, i);
    const lum = _fari_call_448;
    const _fari_op_449 = _fariFloatGuard(3.5, "canonical", "reject");
    const _fari_op_450 = frac;
    const base_spd = _fariFloatGuard((_fari_op_449) - (_fariFloatGuard((_fari_op_450) * (_fariFloatGuard(2.25, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    const _fari_op_451 = i;
    const _fari_op_452 = _fariIntMod("Int32", _fari_op_451, 2, "checked");
    let _fari_if_453;
    if (_fariEqTyped(_FARI_SCH_2, _fari_op_452, 0)) {
      _fari_if_453 = _fariFloatGuard(-(_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
    } else {
      _fari_if_453 = _fariFloatGuard(1, "canonical", "reject");
    }
    const _fari_op_454 = _fari_if_453;
    const _fari_op_455 = _fariFloatGuard(0.2, "canonical", "reject");
    const _fari_op_456 = frac;
    const prec = _fariFloatGuard((_fari_op_454) * (_fariFloatGuard((_fari_op_455) - (_fariFloatGuard((_fari_op_456) * (_fariFloatGuard(0.08, "canonical", "reject")), "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    let _fari_if_457;
    if (outer) {
      _fari_if_457 = _fariFloatGuard(0.88, "canonical", "reject");
    } else {
      const _fari_op_458 = _fariFloatGuard(0.94, "canonical", "reject");
      const _fari_op_459 = i;
      const _fari_op_460 = _fariCastNumeric(_fariIntMod("Int32", _fari_op_459, 2, "checked"), "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
      _fari_if_457 = _fariFloatGuard((_fari_op_458) + (_fariFloatGuard((_fari_op_460) * (_fariFloatGuard(0.08, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
    }
    const tilt_x = _fari_if_457;
    const _fari_op_461 = _fariCastNumeric(i, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
    const _fari_op_462 = _fariFloatGuard((_fari_op_461) * (_fariFloatGuard(0.62, "canonical", "reject")), "canonical", "reject");
    const base_z = _fariFloatGuard((_fari_op_462) - (_fariFloatGuard(0.38, "canonical", "reject")), "canonical", "reject");
    const _fari_op_463 = n;
    let _fari_if_464;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_463, 3) <= 0)) {
      _fari_if_464 = 1;
    } else {
      const _fari_op_465 = n;
      let _fari_if_466;
      if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_465, 10) <= 0)) {
        _fari_if_466 = 2;
      } else {
        const _fari_op_467 = n;
        let _fari_if_468;
        if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_467, 18) <= 0)) {
          _fari_if_468 = 3;
        } else {
          _fari_if_468 = 4;
        }
        _fari_if_466 = _fari_if_468;
      }
      _fari_if_464 = _fari_if_466;
    }
    const k = _fari_if_464;
    let p = 0;
    let rem = n;
    let planes = acc;
    let _fari_rep_res_469 = null;
    let _fari_rep_brk_470 = false;
    _fari_rep_2: for (let _fari_rit_471 = 0n; _fari_rit_471 < 6n; _fari_rit_471++) {
      const _fari_op_472 = p;
      if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_472, k) >= 0)) {
        const _fari_op_473 = rem;
        const _fari_tup_474 = [_fari_op_473, planes];
        _fari_rep_res_469 = _fari_tup_474;
        _fari_rep_brk_470 = true;
        break _fari_rep_2;
      }
      const _fari_op_475 = k;
      const den = _fariIntSub("Int32", _fari_op_475, p, "checked");
      const _fari_op_476 = rem;
      const _fari_op_477 = _fariIntAdd("Int32", _fari_op_476, den, "checked");
      const _fari_op_478 = _fariIntSub("Int32", _fari_op_477, 1, "checked");
      const cnt = _fariIntDiv("Int32", _fari_op_478, den, "checked");
      const _fari_op_479 = rem;
      const next_rem = _fariIntSub("Int32", _fari_op_479, cnt, "checked");
      const _fari_op_480 = cnt;
      let _fari_if_481;
      if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_480, 0) > 0)) {
        const _fari_op_482 = planes;
        const _fari_op_483 = r_frac;
        const _fari_op_484 = cnt;
        const _fari_op_485 = tilt_x;
        const _fari_op_486 = base_z;
        const _fari_op_487 = _fariCastNumeric(p, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
        const _fari_op_488 = _fariFloatGuard((_fari_op_487) * (pi), "canonical", "reject");
        const _fari_op_489 = _fariFloatGuard((_fari_op_486) + (_fariFloatDiv(_fari_op_488, _fariCastNumeric(k, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject"), "canonical", "reject")), "canonical", "reject");
        const _fari_op_490 = p;
        const _fari_op_491 = _fariIntMod("Int32", _fari_op_490, 2, "checked");
        let _fari_if_492;
        if (_fariEqTyped(_FARI_SCH_2, _fari_op_491, 0)) {
          _fari_if_492 = _fariFloatGuard(1, "canonical", "reject");
        } else {
          _fari_if_492 = _fariFloatGuard(-(_fariFloatGuard(1, "canonical", "reject")), "canonical", "reject");
        }
        const _fari_op_493 = _fari_if_492;
        const _fari_op_494 = _fariFloatGuard((_fari_op_493) * (base_spd), "canonical", "reject");
        const _fari_op_495 = prec;
        const _fari_op_496 = lum;
        const _fari_rec_497 = _fariBrand("record", { r_frac: _fari_op_483, count: _fari_op_484, tilt_x: _fari_op_485, tilt_z: _fari_op_489, speed: _fari_op_494, prec: _fari_op_495, lum: _fari_op_496, outer: outer });
        const ap = _fariSeqAppend(_fari_op_482, _fari_rec_497, 32, "result", null);
        const _fari_ms_498 = ap;
        let _fari_mr_499 = undefined;
        let _fari_mmatched_500 = false;
        if (!_fari_mmatched_500) {
          if (_fari_ms_498 && (_fariBrandOf(_fari_ms_498) === "result" || _fariBrandOf(_fari_ms_498) === undefined) && _fari_ms_498.ok === true) {
            const v = _fari_ms_498.value;
            if (true) {
              _fari_mmatched_500 = true;
              _fari_mr_499 = v;
            }
          }
        }
        if (!_fari_mmatched_500) {
          if (_fari_ms_498 && (_fariBrandOf(_fari_ms_498) === "result" || _fariBrandOf(_fari_ms_498) === undefined) && _fari_ms_498.ok === false) {
            if (true) {
              _fari_mmatched_500 = true;
              _fari_mr_499 = planes;
            }
          }
        }
        if (!_fari_mmatched_500) _fariFail("F5-COVER", "non-exhaustive match at runtime");
        _fari_if_481 = _fari_mr_499;
      } else {
        _fari_if_481 = planes;
      }
      const next_planes = _fari_if_481;
      const _fari_op_501 = p;
      const _fari_cont_502 = _fariIntAdd("Int32", _fari_op_501, 1, "checked");
      const _fari_cont_503 = next_rem;
      const _fari_cont_504 = next_planes;
      p = _fari_cont_502;
      rem = _fari_cont_503;
      planes = _fari_cont_504;
      continue _fari_rep_2;
    }
    if (!_fari_rep_brk_470) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
    const inner_done = _fari_rep_res_469;
    const _fari_op_505 = i;
    const _fari_cont_506 = _fariIntAdd("Int32", _fari_op_505, 1, "checked");
    const _fari_cont_507 = inner_done[1];
    i = _fari_cont_506;
    acc = _fari_cont_507;
    continue _fari_rep_1;
  }
  if (!_fari_rep_brk_428) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_427;
}

function pack_rgba_key(r_in, g_in, b_in, a) {
  r_in = _fariValidate(_FARI_SCH_2, r_in, "r_in");
  g_in = _fariValidate(_FARI_SCH_2, g_in, "g_in");
  b_in = _fariValidate(_FARI_SCH_2, b_in, "b_in");
  a = _fariValidate(_FARI_SCH_4, a, "a");
  const _fari_op_508 = r_in;
  let _fari_if_509;
  if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_508, 0) < 0)) {
    _fari_if_509 = 0;
  } else {
    const _fari_op_510 = r_in;
    let _fari_if_511;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_510, 255) > 0)) {
      _fari_if_511 = 255;
    } else {
      _fari_if_511 = r_in;
    }
    _fari_if_509 = _fari_if_511;
  }
  const r = _fari_if_509;
  const _fari_op_512 = g_in;
  let _fari_if_513;
  if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_512, 0) < 0)) {
    _fari_if_513 = 0;
  } else {
    const _fari_op_514 = g_in;
    let _fari_if_515;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_514, 255) > 0)) {
      _fari_if_515 = 255;
    } else {
      _fari_if_515 = g_in;
    }
    _fari_if_513 = _fari_if_515;
  }
  const g = _fari_if_513;
  const _fari_op_516 = b_in;
  let _fari_if_517;
  if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_516, 0) < 0)) {
    _fari_if_517 = 0;
  } else {
    const _fari_op_518 = b_in;
    let _fari_if_519;
    if ((_fariCmpTyped(_FARI_SCH_2, _fari_op_518, 255) > 0)) {
      _fari_if_519 = 255;
    } else {
      _fari_if_519 = b_in;
    }
    _fari_if_517 = _fari_if_519;
  }
  const b = _fari_if_517;
  const _fari_op_520 = a;
  let _fari_if_521;
  if (_fariFloatRel("<", _fari_op_520, _fariFloatGuard(0, "canonical", "reject"), "canonical")) {
    _fari_if_521 = _fariFloatGuard(0, "canonical", "reject");
  } else {
    const _fari_op_522 = a;
    let _fari_if_523;
    if (_fariFloatRel(">", _fari_op_522, _fariFloatGuard(1, "canonical", "reject"), "canonical")) {
      _fari_if_523 = _fariFloatGuard(1, "canonical", "reject");
    } else {
      _fari_if_523 = a;
    }
    _fari_if_521 = _fari_if_523;
  }
  const ac = _fari_if_521;
  const _fari_op_524 = ac;
  const _fari_op_525 = _fariFloatGuard((_fari_op_524) * (_fariFloatGuard(255, "canonical", "reject")), "canonical", "reject");
  const qa = _fariCastNumeric(_fariFloatGuard((_fari_op_525) + (_fariFloatGuard(0, "canonical", "reject")), "canonical", "reject"), "Float64", "Int32", 0, 0, "half_even", "checked", "reject", "reject");
  const _fari_op_526 = _fariCastNumeric(r, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_527 = _fariFloatGuard((_fari_op_526) * (_fariFloatGuard(1.6777216e+07, "canonical", "reject")), "canonical", "reject");
  const _fari_op_528 = _fariCastNumeric(g, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_529 = _fariFloatGuard((_fari_op_527) + (_fariFloatGuard((_fari_op_528) * (_fariFloatGuard(65536, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const _fari_op_530 = _fariCastNumeric(b, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject");
  const _fari_op_531 = _fariFloatGuard((_fari_op_529) + (_fariFloatGuard((_fari_op_530) * (_fariFloatGuard(256, "canonical", "reject")), "canonical", "reject")), "canonical", "reject");
  const key = _fariFloatGuard((_fari_op_531) + (_fariCastNumeric(qa, "Int32", "Float64", 0, 0, "half_even", "checked", "canonical", "reject")), "canonical", "reject");
  const _fari_op_532 = r;
  const _fari_op_533 = g;
  const _fari_op_534 = b;
  const _fari_op_535 = qa;
  const _fari_rec_536 = _fariBrand("record", { r: _fari_op_532, g: _fari_op_533, b: _fari_op_534, qa: _fari_op_535, key: key });
  return _fari_rec_536;
}

globalScope["__nectereGraphPolicy"] = Object.freeze({
  FariRuntimeError,
  recovery_status_rank,
  is_hot_bucket,
  glyph_id_override,
  bitmap_digit_row,
  vector_glyph_spec,
  gyro_preset_planes,
  build_gyro_planes_list,
  pack_rgba_key,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */

(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const GP = root.__nectereGraphPolicy;
  const { trim, glyphIdForBucket, sentenceCase, formatStatusLabel, isGhostTaskStatus } = N.fmt;
  const isGhostBucket = (b) => (typeof isGhostTaskStatus === 'function'
    ? isGhostTaskStatus(b)
    : ['skipped', 'cancelled', 'superseded', 'bypassed'].includes(String(b || '').trim().toLowerCase()));
  const setAttrs = N.dom?.setAttrs || ((el, attrs) => {
    for (const [k, v] of Object.entries(attrs || {})) if (v != null) el.setAttribute(k, String(v));
    return el;
  });
  const svgEl = N.dom?.svgEl || ((tag, attrs = {}, txt) => {
    const el = setAttrs(document.createElementNS('http://www.w3.org/2000/svg', tag), attrs);
    if (txt !== undefined) el.textContent = txt;
    return el;
  });

  const RECOVERY_STATUS_RANK = { accepted: GP.recovery_status_rank('accepted'), reviewed: GP.recovery_status_rank('reviewed'), reported: GP.recovery_status_rank('reported'), active: GP.recovery_status_rank('active') };
  const clearEl = (el) => {
    while (el?.firstChild) el.removeChild(el.firstChild);
  };
  const addSvg = (p, tag, attrs, txt) => p.appendChild(svgEl(tag, attrs, txt));
  const addTip = (p, txt) => addSvg(p, 'title', {}, txt);
  const addSpecs = (p, specs) => specs.forEach(([t, a, x]) => addSvg(p, t, a, x));
  const showEl = (el, on) => {
    if (!el) return;
    const want = on ? '' : 'none';
    if (el.style.display !== want) el.style.display = want;
  };
  const _cu = (v, n) => (N.fmt?._clampUtf8 ? N.fmt._clampUtf8(v, n) : String(v ?? '').slice(0, n));
  const glyphIdForNode = (b, o = {}) => GP.glyph_id_override(_cu(b, 32)) || glyphIdForBucket(b, o);
  const isHotBucket = (b) => GP.is_hot_bucket(_cu(b, 32));
  const tx = (x, y) => `translate(${x},${y})`;
  const mkPill = (p, cls, tipTxt, w, h, rx, tCls, txX, txY, extra = {}) => {
    const g = addSvg(p, 'g', { class: cls, ...extra, style: 'display:none' });
    return { g, tip: addTip(g, tipTxt), bg: addSvg(g, 'rect', { class: `${cls.split('-').slice(0, 2).join('-')}-bg`, width: w, height: h, rx }), txt: addSvg(g, 'text', { class: tCls, x: txX, y: txY }) };
  };


  function populateGlyphHost(host, glyphId) {
    clearEl(host);
    if (glyphId === 'g-running') {
      return addSpecs(host, [
        ['circle', { cx: 6, cy: 6, r: 4.1, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.35, opacity: 0.24 }],
        ['path', { class: 'glyph-spinner-arc', d: 'M6 1.9A4.1 4.1 0 1 1 2.2 7.5', fill: 'none', stroke: 'currentColor',
          'stroke-width': 1.6, 'stroke-linecap': 'round' }],
        ['circle', { class: 'glyph-spinner-static', cx: 6, cy: 6, r: 1.8, fill: 'currentColor' }],
      ]);
    }
    if (glyphId === 'g-superseded') {
      const st = { fill: 'none', stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' };
      return addSpecs(host, [['path', { ...st, d: 'M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2' }], ['path', { ...st, d: 'M7.1 5.8L9.5 8L7.1 10.2' }]]);
    }
    if (glyphId === 'g-hold' || glyphId === 'g-pause') {
      return addSpecs(host, [
        ['circle', { cx: 6, cy: 6, r: 4.3, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.25, opacity: 0.55 }],
        ['line', { x1: 4.6, y1: 4.1, x2: 4.6, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }],
        ['line', { x1: 7.4, y1: 4.1, x2: 7.4, y2: 7.9, stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round' }],
      ]);
    }
    addSvg(host, 'use', { width: 12, height: 12, href: `#${glyphId}` });
  }

  function bitmapNumPath(numStr, startX, startY, s = 0.8) {
    let [d, cx] = ['', startX];
    for (const ch of String(numStr ?? '').trim()) {
      const c4 = _cu(ch, 4);
      if (GP.bitmap_digit_row(c4, 0) < 0) continue;
      for (let r = 0; r < 5; r++) {
        const bits = GP.bitmap_digit_row(c4, r);
        for (let c = 0; c < 3; c++) if (bits & (1 << (2 - c))) d += `M${(cx + c * s).toFixed(2)},${(startY + r * s).toFixed(2)}h${s}v${s}h-${s}z`;
      }
      cx += 4 * s;
    }
    return d;
  }
  function novaPath(cx, cy, r, pinch = 0.27) {
    const d = r * pinch * Math.SQRT1_2;
    const f = (v) => v.toFixed(2);
    return `M ${cx} ${cy - r} L ${f(cx + d)} ${f(cy - d)} L ${cx + r} ${cy} L ${f(cx + d)} ${f(cy + d)} `
      + `L ${cx} ${cy + r} L ${f(cx - d)} ${f(cy + d)} L ${cx - r} ${cy} L ${f(cx - d)} ${f(cy - d)} Z`;
  }
  function boltPath(x, y, w, h) {
    const p = (fx, fy) => `${(x + fx * w).toFixed(2)},${(y + fy * h).toFixed(2)}`;
    return `M${p(0.58, 0)} L${p(0, 0.56)} L${p(0.45, 0.56)} L${p(0.36, 1)} L${p(1, 0.42)} L${p(0.54, 0.42)}Z`;
  }
  function vectorSymbolPaths(text, cx, baselineY) {
    const specs = Array.from(String(text || '').trim(), (ch) => GP.vector_glyph_spec(_cu(ch, 4))).filter((g) => g.found);
    if (!specs.length) specs.push(GP.vector_glyph_spec('E'));
    const gap = 1.6;
    const totalW = specs.reduce((s, g, i) => s + g.w + (i > 0 ? gap : 0), 0);
    let x = cx - totalW / 2;
    return specs.map((g) => {
      const item = { d: g.d, x, y: baselineY - 8.4 };
      x += g.w + gap;
      return item;
    });
  }

  const OCT_PTS = '7,1.1 17,1.1 22.9,7 22.9,17 17,22.9 7,22.9 1.1,17 1.1,7';
  const VEC_STYLE = 'stroke:var(--model-ink,currentColor)';

  const OCT_SHEEN = '8.1,3.2 15.9,3.2 20.8,8.1 20.8,15.9 15.9,20.8 8.1,20.8 3.2,15.9 3.2,8.1';
  const BADGE_ORBIT_BASE = { cx: 12, cy: 12, 'stroke-width': 0.9 };

  // ==================== 3D GYROSCOPIC PRECESSION ENGINE (REAL PLASMA) ====================
  const mapGyroPlane = (p) => ({ rFrac: p.r_frac, count: p.count, tiltX: p.tilt_x, tiltZ: p.tilt_z, speed: p.speed, prec: p.prec, lum: p.lum, outer: p.outer });
  function buildGyroPlanes(shells) {
    const arr = Array.isArray(shells) && shells.length ? shells.slice(0, 8).map((n) => Math.max(1, Number(n) || 1) | 0) : [2];
    return GP.build_gyro_planes_list(arr).map(mapGyroPlane);
  }

  function hexRgb(hex) {
    const h = String(hex || '#60a5fa').replace('#', '');
    return [parseInt(h.slice(0, 2), 16) || 96, parseInt(h.slice(2, 4), 16) || 165, parseInt(h.slice(4, 6), 16) || 250];
  }
  const RGBA_CACHE_MAX = 64;
  const GYRO_GRAD_MAX = 64;
  const GYRO_GRAD_REF = 64;
  const rgbaCache = new Map();
  let gyroGradCache = new WeakMap();
  const rgbA = (rgb, a) => {
    const { r, g, b, qa, key } = GP.pack_rgba_key(rgb[0] | 0, rgb[1] | 0, rgb[2] | 0, Number.isFinite(Number(a)) ? Number(a) : 0);
    const hit = rgbaCache.get(key);
    if (hit !== undefined) {
      rgbaCache.delete(key);
      rgbaCache.set(key, hit);
      return hit;
    }
    const str = `rgba(${r},${g},${b},${(qa / 255).toFixed(3)})`;
    if (rgbaCache.size >= RGBA_CACHE_MAX) rgbaCache.delete(rgbaCache.keys().next().value);
    rgbaCache.set(key, str);
    return str;
  };
  function getGyroCtxGrad(ctx, key, builder, a, b, c) {
    let map = gyroGradCache.get(ctx);
    if (!map) {
      map = new Map();
      gyroGradCache.set(ctx, map);
    } else {
      const hit = map.get(key);
      if (hit !== undefined) {
        map.delete(key);
        map.set(key, hit);
        return hit;
      }
    }
    const grad = builder(ctx, a, b, c);
    if (map.size >= GYRO_GRAD_MAX) map.delete(map.keys().next().value);
    map.set(key, grad);
    return grad;
  }
  function fillScaledGyroRadial(ctx, key, x, y, r, builder, a, b, c) {
    if (!(r > 0) || !ctx || typeof ctx.createRadialGradient !== 'function' || typeof ctx.transform !== 'function') return false;
    const sc = r / GYRO_GRAD_REF;
    ctx.save();
    ctx.transform(sc, 0, 0, sc, x, y);
    ctx.fillStyle = getGyroCtxGrad(ctx, key, builder, a, b, c);
    ctx.beginPath();
    ctx.arc(0, 0, GYRO_GRAD_REF, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
    return true;
  }

  const GYRO_SPEC_MAX = 64;
  const gyroSpecCache = new Map();
  function resolveGyroSpec(elKey) {
    const raw = String(elKey || '').toLowerCase();
    if (gyroSpecCache.has(raw)) return gyroSpecCache.get(raw);
    const isNext = raw.endsWith(':next');
    const key = isNext ? raw.slice(0, -5) : raw;
    const plasma = N.fmt?.ELEMENT_PLASMA?.[key] || N.fmt?.ELEMENT_PLASMA?.ti
      || { z: 10, shells: [2, 8], colors: ['#ff5722', '#ff9800', '#fff3c4'] };
    const [c1Hex, c2Hex, coreHex] = plasma.colors;
    const preset = GP.gyro_preset_planes(_cu(key, 16));
    const spec = {
      key, rawKey: raw, isNext, z: plasma.z || 10, coreType: plasma.core || 'nucleus',
      celestial: Boolean(plasma.celestial), cathedral: Boolean(plasma.cathedral), emblem: Boolean(plasma.emblem),
      c1: hexRgb(c1Hex), c2: hexRgb(c2Hex), core: hexRgb(coreHex), coreHex,
      planes: preset.length ? preset.map(mapGyroPlane) : buildGyroPlanes(plasma.shells),
    };
    if (gyroSpecCache.size >= GYRO_SPEC_MAX) gyroSpecCache.delete(gyroSpecCache.keys().next().value);
    gyroSpecCache.set(raw, spec);
    return spec;
  }

  function gyroRoundRect(ctx, x, y, w, h, r) {
    ctx.beginPath();
    if (typeof ctx.roundRect === 'function') {
      ctx.roundRect(x, y, w, h, r);
      return;
    }
    const rr = Math.min(r, w / 2, h / 2);
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t) {
    if (spec.coreType === 'bolt' && N._graphCathedral?.drawBolt?.(ctx, cx, cy, s, c1, c2, core, coreHex, spec.key === 'flash-lite')) {
      return;
    }
    G.drawGyroCore?.(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t);
  }

  function zeroCanvas(cv) {
    if (!cv) return;
    try { if (cv.width !== 0) cv.width = 0; if (cv.height !== 0) cv.height = 0; } catch (_) {}
  }

  let celestialChunkRequested = false;
  const hasCelestialRenderer = () => Boolean(N._graphCelestial?.draw || N.celestial?.draw || N._celestialLoaded);
  const releaseCelestial = () => { (N.celestial?.release || N._graphCelestial?.release)?.(); };
  function maybeLoadCelestialChunk(elKey) {
    if (celestialChunkRequested || hasCelestialRenderer() || typeof N.chunks?.load !== 'function') return;
    const key = String(elKey || '').toLowerCase().replace(/:next$/, '');
    if (!key) return;
    const plasma = N.fmt?.ELEMENT_PLASMA?.[key];
    if (!plasma?.celestial && key !== 'astra' && key !== 'sol' && key !== 'terra' && key !== 'luna') return;
    celestialChunkRequested = true;
    Promise.resolve(N.chunks.load('celestial')).then((ok) => {
      if (ok && hasCelestialRenderer()) { redrawAllGyroCanvases(); gyroSchedule(); }
      else celestialChunkRequested = false;
    }).catch(() => { celestialChunkRequested = false; });
  }

  const gyroSpriteCache = new Map();
  const GYRO_SPRITE_MAX = 48;
  function clearGyroSpriteCache() {
    for (const old of gyroSpriteCache.values()) zeroCanvas(old);
    gyroSpriteCache.clear();
  }
  function gyroSpriteGet(key, builder) {
    const hit = gyroSpriteCache.get(key);
    if (hit !== undefined) {
      gyroSpriteCache.delete(key);
      gyroSpriteCache.set(key, hit);
      return hit;
    }
    if (typeof document === 'undefined' || typeof document.createElement !== 'function') return null;
    try {
      const sprite = builder();
      if (!sprite) return null;
      if (gyroSpriteCache.size >= GYRO_SPRITE_MAX) {
        const oldest = gyroSpriteCache.keys().next().value;
        zeroCanvas(gyroSpriteCache.get(oldest));
        gyroSpriteCache.delete(oldest);
      }
      gyroSpriteCache.set(key, sprite);
      return sprite;
    } catch (_) {
      return null;
    }
  }

  function getGyroPlateSprite(spec, s, _isLight, bKey, c1, c2, b, hi) {
    const sq = Math.max(12, Math.round(s / 4) * 4);
    const px = Math.max(24, Math.min(96, Math.round(sq * 1.5)));
    const key = `p|${spec.key}|${px}|0|${bKey}`;
    return gyroSpriteGet(key, () => {
      const off = document.createElement('canvas');
      off.width = px;
      off.height = px;
      const octx = off.getContext('2d');
      if (!octx) return null;
      const sc = px / s;
      octx.setTransform(sc, 0, 0, sc, 0, 0);
      const [cx, cy, pad, rad] = [s / 2, s / 2, s * 0.035, s * 0.20];
      gyroRoundRect(octx, pad, pad, s - pad * 2, s - pad * 2, rad);
      octx.fillStyle = '#090c14';
      octx.fill();
      const isLite = spec.key === 'flash-lite';
      const glowMul = isLite ? 0.65 : 1;
      const bgGrad = octx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
      bgGrad.addColorStop(0, rgbA(c1, 0.17 * glowMul * b));
      bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * glowMul * b));
      bgGrad.addColorStop(1, rgbA(c1, 0));
      octx.fillStyle = bgGrad;
      octx.fill();
      octx.lineWidth = Math.max(isLite ? 1.0 : 1.15, s * (isLite ? 0.018 : 0.025)) * (1 + hi * 0.14);
      octx.strokeStyle = rgbA(c1, (isLite ? 0.44 : 0.68) * b);
      octx.stroke();
      return off;
    });
  }

  function getGyroDotSprite(col, core, coreHex) {
    const key = `e|${col[0]},${col[1]},${col[2]}|${coreHex}`;
    return gyroSpriteGet(key, () => {
      const dim = 24;
      const half = dim / 2;
      const off = document.createElement('canvas');
      off.width = dim;
      off.height = dim;
      const octx = off.getContext('2d');
      if (!octx) return null;
      const g = octx.createRadialGradient(half, half, 0, half, half, half);
      g.addColorStop(0, rgbA(core, 0.96));
      g.addColorStop(0.38, rgbA(col, 0.72));
      g.addColorStop(1, rgbA(col, 0));
      octx.fillStyle = g;
      octx.beginPath();
      octx.arc(half, half, half, 0, Math.PI * 2);
      octx.fill();
      octx.fillStyle = coreHex;
      octx.beginPath();
      octx.arc(half, half, half * 0.42, 0, Math.PI * 2);
      octx.fill();
      return off;
    });
  }

  function buildElectronGrad(ctx, col, core, rad) {
    const r = rad || GYRO_GRAD_REF;
    const g = ctx.createRadialGradient(0, 0, 0, 0, 0, r);
    g.addColorStop(0, rgbA(core, 0.96));
    g.addColorStop(0.38, rgbA(col, 0.72));
    g.addColorStop(1, rgbA(col, 0));
    return g;
  }
  function buildPlateBgGrad(ctx, c1, c2, b) {
    const g = ctx.createRadialGradient(0, 0, GYRO_GRAD_REF * 0.074, 0, 0, GYRO_GRAD_REF);
    g.addColorStop(0, rgbA(c1, 0.17 * b));
    g.addColorStop(0.68, rgbA(c2, 0.05 * b));
    g.addColorStop(1, rgbA(c1, 0));
    return g;
  }
  function buildBloomGrad(ctx, c1, core, hi) {
    const g = ctx.createRadialGradient(0, 0, 0, 0, 0, GYRO_GRAD_REF);
    g.addColorStop(0, rgbA(core, hi * 0.44));
    g.addColorStop(0.45, rgbA(c1, hi * 0.32));
    g.addColorStop(1, rgbA(c1, 0));
    return g;
  }

  function drawGyroElectron(ctx, x, y, r, col, core, coreHex, alpha, glowMul) {
    const a = Math.max(0.05, Math.min(1, alpha));
    const sprite = getGyroDotSprite(col, core, coreHex);
    if (sprite && typeof ctx.drawImage === 'function') {
      const rad = r * glowMul;
      const prevA = ctx.globalAlpha;
      ctx.globalAlpha = a;
      ctx.drawImage(sprite, x - rad, y - rad, rad * 2, rad * 2);
      ctx.globalAlpha = prevA;
      return;
    }
    ctx.save();
    ctx.globalAlpha = a;
    const rad = r * glowMul;
    if (!fillScaledGyroRadial(ctx, `eg|${col[0]},${col[1]},${col[2]}|${coreHex}`, x, y, rad, buildElectronGrad, col, core)) {
      const g = getGyroCtxGrad(ctx, `eg|${col[0]},${col[1]},${col[2]}|${coreHex}|${Math.round(rad)}`, (c) => {
        const gr = c.createRadialGradient(x, y, 0, x, y, rad);
        gr.addColorStop(0, rgbA(core, 0.96));
        gr.addColorStop(0.38, rgbA(col, 0.72));
        gr.addColorStop(1, rgbA(col, 0));
        return gr;
      });
      ctx.fillStyle = g;
      ctx.beginPath();
      ctx.arc(x, y, rad, 0, Math.PI * 2);
      ctx.fill();
    }
    ctx.fillStyle = coreHex;
    ctx.beginPath();
    ctx.arc(x, y, r, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function getPlasmaBrightnessFactor() {
    const raw = N.ui?.getPlasmaBrightness?.();
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return 1;
    return Math.max(0.2, Math.min(2.0, n / 100));
  }

  function liftPlasmaRgb(rgb, b) {
    if (b <= 1) return rgb;
    const lift = (b - 1) * 0.36;
    return [
      Math.min(255, Math.round(rgb[0] + (255 - rgb[0]) * lift)),
      Math.min(255, Math.round(rgb[1] + (255 - rgb[1]) * lift)),
      Math.min(255, Math.round(rgb[2] + (255 - rgb[2]) * lift)),
    ];
  }

  function strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, isFront, strokeStyle, lineWidth) {
    ctx.beginPath();
    let prevX = 0, prevY = 0, prevZ = 0;
    for (let k = 0; k <= ringSteps; k++) {
      const ang = k * stepAng;
      const x0 = r * Math.cos(ang), y0 = r * Math.sin(ang);
      const y1 = y0 * cosX, z1 = y0 * sinX;
      const px = cx + x0 * cosZ - y1 * sinZ, py = cy + x0 * sinZ + y1 * cosZ;
      if (k > 0 && (isFront ? (prevZ + z1) >= 0 : (prevZ + z1) < 0)) { ctx.moveTo(prevX, prevY); ctx.lineTo(px, py); }
      prevX = px; prevY = py; prevZ = z1;
    }
    ctx.strokeStyle = strokeStyle;
    ctx.lineWidth = lineWidth;
    ctx.stroke();
  }

  function drawGyroTrails(ctx, ptCount, b, isFront) {
    const aMul = isFront ? 0.52 : 0.28;
    const dOff = isFront ? 0.5 : 0.4;
    const dSpan = isFront ? 0.5 : 0.6;
    const wMin = isFront ? 0.65 : 0.55;
    const wOff = isFront ? 0.78 : 0.65;
    const wSpan = isFront ? 0.42 : 0.35;
    for (let i = 0; i < ptCount; i++) {
      const pt = gyroPtPool[i];
      if (!isFront && pt.z >= 0) break;
      if ((isFront && pt.z < 0) || !pt.hasTrail) continue;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      ctx.beginPath();
      ctx.moveTo(pt.x, pt.y);
      ctx.lineTo(pt.tx, pt.ty);
      ctx.strokeStyle = rgbA(pt.col, aMul * pt.lum * (dOff + depth * dSpan) * b);
      ctx.lineWidth = Math.max(wMin, pt.baseDot * (wOff + depth * wSpan));
      ctx.stroke();
    }
  }
  function drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, isFront) {
    for (let i = 0; i < ptCount; i++) {
      const pt = gyroPtPool[i];
      if (!isFront && pt.z >= 0) break;
      if (isFront && pt.z < 0) continue;
      const depth = (pt.z / Math.max(1, pt.maxR) + 1) * 0.5;
      const rad = pt.baseDot * (isFront ? (0.70 + depth * 0.56) : (0.64 + depth * 0.52));
      const alpha = pt.lum * (isFront ? (0.52 + depth * 0.48) : (0.24 + depth * 0.52)) * pAlphaMul;
      const glow = (isFront ? (2.35 + depth * 0.85) : 2.0) * haloBoost;
      drawGyroElectron(ctx, pt.x, pt.y, rad, pt.col, core, coreHex, alpha, glow);
    }
  }
  const gyroPtPool = [];
  function drawGyroElement(ctx, s, spec, t, _isLight, brightArg, sharedT) {
    const b = Math.max(0.2, Math.min(2.0, Number(brightArg) > 0 ? Number(brightArg) : getPlasmaBrightnessFactor()));
    const st = sharedT !== undefined ? sharedT : t;
    if (spec.cathedral) {
      if (N._graphCathedral?.draw?.(ctx, s, spec.key, st, false, b)) {
        if (spec.isNext) N._graphCathedral.drawCornerFold(ctx, s, liftPlasmaRgb(spec.c1, b));
        return;
      }
    }
    if (spec.emblem || spec.key === '3p') {
      if (N._graphProviders?.draw?.(ctx, s, spec.key, st, false, b)) {
        if (spec.isNext) N._graphCathedral?.drawCornerFold?.(ctx, s, liftPlasmaRgb(spec.c1, b));
        return;
      }
    }
    if (spec.key === 'pro-next') {
      if (N._graphCathedral?.drawQuasar?.(ctx, s, st, false, b)) {
        if (spec.isNext) N._graphCathedral.drawCornerFold(ctx, s, [251, 191, 36]);
        return;
      }
    }
    if (spec.celestial) {
      const drew = Boolean(N._graphCelestial?.draw?.(ctx, s, spec.key, st, t, false, b))
        || Boolean(!N._graphCelestial?.draw && N.celestial?.draw?.(ctx, spec.key, s, st, false, b));
      if (drew) {
        if (spec.isNext) N._graphCathedral?.drawCornerFold?.(ctx, s, liftPlasmaRgb(spec.c1, b));
        return;
      }
      maybeLoadCelestialChunk(spec.key);
    }
    const hi = Math.max(0, b - 1);
    const bKey = Math.round(b * 20);
    const c1 = liftPlasmaRgb(spec.c1, b);
    const c2 = liftPlasmaRgb(spec.c2, b);
    const { core, coreHex } = spec;
    const haloBoost = b <= 1 ? (0.72 + 0.28 * b) : (1 + hi * 0.32);
    const cx = s * 0.5;
    const cy = s * 0.5;

    const isLite = spec.key === 'flash-lite';
    const plate = getGyroPlateSprite(spec, s, false, bKey, c1, c2, b, hi);
    if (plate && typeof ctx.drawImage === 'function') {
      ctx.drawImage(plate, 0, 0, s, s);
    } else {
      const pad = s * 0.035;
      const rad = s * 0.20;
      const glowMul = isLite ? 0.65 : 1;
      ctx.save();
      gyroRoundRect(ctx, pad, pad, s - pad * 2, s - pad * 2, rad);
      ctx.fillStyle = '#090c14';
      ctx.fill();
      if (typeof ctx.transform === 'function') {
        const sc = (s * 0.54) / GYRO_GRAD_REF;
        ctx.save();
        ctx.transform(sc, 0, 0, sc, cx, cy);
        ctx.fillStyle = getGyroCtxGrad(ctx, `pbg|${spec.key}|${bKey}`, buildPlateBgGrad, c1, c2, glowMul * b);
        ctx.fill();
        ctx.restore();
      } else {
        ctx.fillStyle = getGyroCtxGrad(ctx, `pbg|${spec.key}|${bKey}|${Math.round(s)}`, () => {
          const bgGrad = ctx.createRadialGradient(cx, cy, s * 0.04, cx, cy, s * 0.54);
          bgGrad.addColorStop(0, rgbA(c1, 0.17 * glowMul * b));
          bgGrad.addColorStop(0.68, rgbA(c2, 0.05 * glowMul * b));
          bgGrad.addColorStop(1, rgbA(c1, 0));
          return bgGrad;
        });
        ctx.fill();
      }
      ctx.lineWidth = Math.max(isLite ? 1.0 : 1.15, s * (isLite ? 0.018 : 0.025)) * (1 + hi * 0.14);
      ctx.strokeStyle = rgbA(c1, (isLite ? 0.44 : 0.68) * b);
      ctx.stroke();
      ctx.restore();
    }

    const isSmall = s <= 36;
    const isDense = spec.z >= 36;
    const ringSteps = isSmall ? 18 : 44;
    const stepAng = (Math.PI * 2) / ringSteps;
    const pAlphaMul = Math.min(1.45, b);
    const ringAlphaMul = isLite ? 0.75 : 1;

    // 1. Batched back-half orbital rings + collect particles in reusable pool
    let ptCount = 0;
    ctx.save();
    ctx.lineCap = 'round';
    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      const r = s * pl.rFrac;
      const tz = pl.tiltZ + t * pl.prec;
      const col = pl.outer ? c1 : c2;
      const cosX = Math.cos(pl.tiltX);
      const sinX = Math.sin(pl.tiltX);
      const cosZ = Math.cos(tz);
      const sinZ = Math.sin(tz);

      if (!isSmall || pl.lum >= 0.45) {
        const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
        strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, false, rgbA(col, (pl.outer ? 0.16 : 0.07) * pl.lum * b * ringAlphaMul), lw * 0.85);
      }

      const outerDotFrac = pl.count <= 2 ? 0.036 : 0.026;
      const innerDotFrac = spec.z >= 50 ? 0.0125 : (spec.z >= 30 ? 0.0145 : (spec.z > 15 ? 0.017 : 0.022));
      const baseDot = Math.max(isSmall ? 0.85 : 1.15, s * (pl.outer ? outerDotFrac : innerDotFrac));
      const trailSpan = Math.min(0.56, (Math.PI * 0.82) / Math.max(pl.count, 1.5));
      const enableTrail = !isSmall || pl.lum >= 0.65;
      const dir = pl.speed >= 0 ? 1 : -1;

      for (let e = 0; e < pl.count; e++) {
        const theta = (2 * Math.PI * e) / pl.count + t * pl.speed + pi * 1.17;
        const x0 = r * Math.cos(theta);
        const y0 = r * Math.sin(theta);
        const y1 = y0 * cosX;
        const z1 = y0 * sinX;
        const px = cx + x0 * cosZ - y1 * sinZ;
        const py = cy + x0 * sinZ + y1 * cosZ;

        let slot = gyroPtPool[ptCount];
        if (!slot) {
          slot = { x: 0, y: 0, z: 0, maxR: 0, baseDot: 0, col: c1, lum: 1, tx: 0, ty: 0, hasTrail: false };
          gyroPtPool[ptCount] = slot;
        }
        slot.x = px;
        slot.y = py;
        slot.z = z1;
        slot.maxR = r;
        slot.baseDot = baseDot;
        slot.col = col;
        slot.lum = pl.lum;
        if (enableTrail) {
          const ta = theta - dir * trailSpan * 0.72;
          const tx0 = r * Math.cos(ta);
          const ty0 = r * Math.sin(ta);
          const ty1 = ty0 * cosX;
          slot.tx = cx + tx0 * cosZ - ty1 * sinZ;
          slot.ty = cy + tx0 * sinZ + ty1 * cosZ;
          slot.hasTrail = true;
        } else {
          slot.hasTrail = false;
        }
        ptCount += 1;
      }
    }
    for (let i = 1; i < ptCount; i++) {
      const cur = gyroPtPool[i];
      let j = i - 1;
      while (j >= 0 && gyroPtPool[j].z > cur.z) { gyroPtPool[j + 1] = gyroPtPool[j]; j -= 1; }
      gyroPtPool[j + 1] = cur;
    }

    // 2. Back trails + back orbital dots
    drawGyroTrails(ctx, ptCount, b, false);
    ctx.restore();
    drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, false);

    // 3. Central nucleus / core
    ctx.save();
    if (b < 1) ctx.globalAlpha = 0.28 + 0.72 * b;
    if (hi > 0.01) {
      ctx.save();
      ctx.globalCompositeOperation = 'lighter';
      const bloomR = s * (0.34 + hi * 0.12);
      const hiKey = Math.round(hi * 20);
      if (!fillScaledGyroRadial(ctx, `blm|${spec.key}|${hiKey}`, cx, cy, bloomR, buildBloomGrad, c1, core, hi)) {
        ctx.fillStyle = getGyroCtxGrad(ctx, `blm|${spec.key}|${hiKey}|${Math.round(bloomR)}`, () => {
          const bloom = ctx.createRadialGradient(cx, cy, 0, cx, cy, bloomR);
          bloom.addColorStop(0, rgbA(core, hi * 0.44));
          bloom.addColorStop(0.45, rgbA(c1, hi * 0.32));
          bloom.addColorStop(1, rgbA(c1, 0));
          return bloom;
        });
        ctx.beginPath();
        ctx.arc(cx, cy, bloomR, 0, Math.PI * 2);
        ctx.fill();
      }
      ctx.restore();
    }
    drawGyroCore(ctx, spec, cx, cy, s, c1, c2, core, coreHex, t);
    ctx.restore();

    // 4. Batched front-half orbital rings + front trails
    ctx.save();
    ctx.lineCap = 'round';
    for (let pi = 0; pi < spec.planes.length; pi++) {
      const pl = spec.planes[pi];
      if (isSmall && pl.lum < 0.45) continue;
      const r = s * pl.rFrac;
      const tz = pl.tiltZ + t * pl.prec;
      const col = pl.outer ? c1 : c2;
      const cosX = Math.cos(pl.tiltX);
      const sinX = Math.sin(pl.tiltX);
      const cosZ = Math.cos(tz);
      const sinZ = Math.sin(tz);
      const lw = Math.max(0.55, s * (pl.outer ? 0.012 : (isDense ? 0.006 : 0.008)));
      strokeGyroRingHalf(ctx, cx, cy, r, cosX, sinX, cosZ, sinZ, ringSteps, stepAng, true, rgbA(col, (pl.outer ? 0.34 : 0.15) * pl.lum * b * ringAlphaMul), lw * 1.1);
    }
    drawGyroTrails(ctx, ptCount, b, true);
    ctx.restore();

    // 5. Front orbital dots
    drawGyroDots(ctx, ptCount, core, coreHex, pAlphaMul, haloBoost, true);
    if (spec.isNext) N._graphCathedral?.drawCornerFold?.(ctx, s, c1);
  }

  const HAS_CANVAS = (() => {
    try {
      const c = typeof document !== 'undefined' && typeof document.createElement === 'function' ? document.createElement('canvas') : null;
      const ok = Boolean(c && typeof c.getContext === 'function' && c.getContext('2d'));
      zeroCanvas(c);
      return ok;
    } catch (_) { return false; }
  })();
  const isLightMode = () => false;
  const prefersReducedMotion = () => Boolean(
    typeof root.matchMedia === 'function' && root.matchMedia('(prefers-reduced-motion: reduce)').matches
  );
  let lowPowerOverride = false;
  const detectHardwareLowPower = () => {
    if (typeof navigator === 'undefined' || !navigator) return false;
    const mem = Number(navigator.deviceMemory);
    const cores = Number(navigator.hardwareConcurrency);
    const saveData = Boolean(navigator.connection && navigator.connection.saveData);
    return Boolean((Number.isFinite(mem) && mem > 0 && mem <= 4) || (Number.isFinite(cores) && cores > 0 && cores <= 4) || saveData);
  };
  const isLowPowerMode = () => Boolean(
    lowPowerOverride
    || (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-low-power') === '1')
    || detectHardwareLowPower()
  );
  function setLowPowerMode(on = true) {
    lowPowerOverride = Boolean(on);
    const html = typeof document !== 'undefined' ? document.documentElement : null;
    if (html) {
      if (lowPowerOverride || detectHardwareLowPower()) html.setAttribute?.('data-low-power', '1');
      else html.removeAttribute?.('data-low-power');
    }
    if (lowPowerOverride) {
      stopGyroLoop();
      clearGyroReleaseTimer();
      for (const [cv, item] of [...gyroItems.entries()]) {
        if (cv.isConnected && !cv.closest?.('foreignObject')) {
          const elKey = item.spec?.key || cv.getAttribute?.('data-gyro-el') || 'ti';
          const sz = item.size || Number(cv.getAttribute?.('data-gyro-size')) || 24;
          gyroUnregisterCanvas(cv, false);
          renderStaticHtmlGyroFallback(cv, elKey, sz);
        }
      }
      for (const host of gyroOverlayHosts.values()) resetOverlayHost(host);
    }
    return isLowPowerMode();
  }
  if (detectHardwareLowPower() && typeof document !== 'undefined') {
    document.documentElement?.setAttribute?.('data-low-power', '1');
  }

  const MODAL_DIALOG_IDS = ['plan-detail', 'sw-outcome', 'confirm-dialog', 'replay'];
  const MODAL_DIALOG_OPEN_SEL = '#plan-detail, #sw-outcome, #confirm-dialog, #replay, dialog[open]';
  const detailObserved = new Map();
  let lastDetailOpen = false;
  function isPlanDetailOpen() {
    if (typeof document === 'undefined' || typeof document.getElementById !== 'function') return false;
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i++) {
      const dlg = document.getElementById(MODAL_DIALOG_IDS[i]);
      if (dlg && dlg.isConnected !== false && dlg.open) return true;
    }
    if (typeof document.querySelector === 'function') {
      try {
        const anyOpen = document.querySelector('dialog[open]');
        if (anyOpen && anyOpen.isConnected !== false && anyOpen.open) return true;
      } catch (_) {}
    }
    return false;
  }

  const BLUR_PAUSE_MS = 2000;
  let hostOccluded = Boolean(
    root.sidecar?.isHostOccluded?.()
    || (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-host-occluded') === '1')
  );
  let windowBlurred = false;
  let blurPaused = false;
  let blurTimer = 0;
  const visSubscribers = new Set();
  const detailSubscribers = new Set();
  const isDocHidden = () => Boolean(typeof document !== 'undefined' && document.hidden);
  const isUiOffscreen = () => Boolean(isDocHidden() || hostOccluded);
  const isUiPaused = () => Boolean(isUiOffscreen() || blurPaused);
  let lastUiPaused = isUiPaused();
  let lastUiOffscreen = isUiOffscreen();
  if ((lastUiPaused || isPlanDetailOpen()) && typeof document !== 'undefined') document.documentElement?.setAttribute?.('data-ui-paused', '1');
  const clearBlurTimer = () => {
    if (blurTimer && typeof root.clearTimeout === 'function') root.clearTimeout(blurTimer);
    blurTimer = 0;
  };
  function syncUiPaused() {
    const hidden = isDocHidden();
    const offscreen = Boolean(hidden || hostOccluded);
    const paused = Boolean(offscreen || blurPaused);
    const uiPaused = Boolean(paused || isPlanDetailOpen());
    const html = typeof document !== 'undefined' ? document.documentElement : null;
    if (html) {
      if (uiPaused) html.setAttribute?.('data-ui-paused', '1');
      else html.removeAttribute?.('data-ui-paused');
    }
    if (paused === lastUiPaused && offscreen === lastUiOffscreen) return;
    lastUiPaused = paused;
    lastUiOffscreen = offscreen;
    const detail = { paused, hidden, occluded: hostOccluded, blurred: blurPaused };
    for (const fn of [...visSubscribers]) { try { fn(detail); } catch (_) {} }
    if (typeof root.dispatchEvent === 'function') {
      try {
        root.dispatchEvent(typeof CustomEvent === 'function'
          ? new CustomEvent('nectere:ui-visibility', { detail })
          : { type: 'nectere:ui-visibility', detail });
      } catch (_) {}
    }
  }
  if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) { windowBlurred = false; blurPaused = false; clearBlurTimer(); }
      syncUiPaused();
    });
  }
  if (typeof root.addEventListener === 'function') {
    root.addEventListener('nectere:host-visibility', (ev) => {
      const d = ev?.detail || {};
      hostOccluded = Boolean(d.hidden || d.occluded || d.visible === false);
      if (!hostOccluded) { windowBlurred = false; blurPaused = false; clearBlurTimer(); }
      syncUiPaused();
    });
    root.addEventListener('blur', () => {
      windowBlurred = true;
      if (blurPaused || hostOccluded || isDocHidden() || typeof root.setTimeout !== 'function') return;
      clearBlurTimer();
      blurTimer = root.setTimeout(() => {
        blurTimer = 0;
        if (windowBlurred) { blurPaused = true; syncUiPaused(); }
      }, BLUR_PAUSE_MS);
    });
    root.addEventListener('focus', () => {
      windowBlurred = false;
      clearBlurTimer();
      if (blurPaused) { blurPaused = false; syncUiPaused(); }
    });
  }
  const visibilityApi = {
    isPaused: isUiPaused,
    isHostOccluded: () => hostOccluded,
    isBlurred: () => blurPaused,
    isHidden: isDocHidden,
    subscribe: (fn) => (typeof fn === 'function' ? (visSubscribers.add(fn), () => visSubscribers.delete(fn)) : () => {}),
  };
  N.visibility = visibilityApi;

  function notifyDetailChange(ev) {
    const open = isPlanDetailOpen();
    if (open === lastDetailOpen && !(ev && ev.type === 'close' && !open)) return;
    lastDetailOpen = open;
    syncUiPaused();
    if (open) {
      for (const [cv, item] of gyroItems.entries()) {
        if (isGyroHidden(cv, true) && (cv.width || cv.height)) {
          zeroCanvas(cv);
          item.ctx = null;
          item.released = true;
        }
      }
      for (const host of gyroOverlayHosts.values()) {
        if (host?.canvas && isGyroHidden(host.canvas, true) && (host.w || host.h || host.canvas.width || host.canvas.height)) {
          resetOverlayHost(host);
        }
      }
    } else {
      if (!isUiOffscreen()) redrawAllGyroCanvases();
      gyroSchedule();
    }
    for (const fn of [...detailSubscribers]) { try { fn(open); } catch (_) {} }
  }
  function ensureDetailObserver() {
    if (typeof document === 'undefined' || typeof document.getElementById !== 'function') return;
    for (const [id, rec] of detailObserved.entries()) {
      if (!rec.el?.isConnected) {
        rec.mo?.disconnect?.();
        rec.el?.removeEventListener?.('close', notifyDetailChange);
        detailObserved.delete(id);
      }
    }
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i++) {
      const id = MODAL_DIALOG_IDS[i];
      const dlg = document.getElementById(id);
      if (!dlg || dlg.isConnected === false || detailObserved.get(id)?.el === dlg) continue;
      let mo = null;
      if (typeof root.MutationObserver === 'function') {
        try { mo = new root.MutationObserver(notifyDetailChange); mo.observe(dlg, { attributes: true, attributeFilter: ['open'] }); } catch (_) {}
      }
      dlg.addEventListener?.('close', notifyDetailChange);
      detailObserved.set(id, { el: dlg, mo });
    }
    lastDetailOpen = isPlanDetailOpen();
    syncUiPaused();
  }
  const subscribeDetail = (fn) => {
    if (typeof fn !== 'function') return () => {};
    ensureDetailObserver();
    detailSubscribers.add(fn);
    return () => detailSubscribers.delete(fn);
  };
  N.isPlanDetailOpen = isPlanDetailOpen;
  N.graph = N.graph || {};
  N.graph.isPlanDetailOpen = isPlanDetailOpen;

  const GYRO_SESSION_SALT = Math.floor(Math.random() * 0x7fffffff);
  const GYRO_FRAME_MS = 50; // 20 FPS calm orbital cadence (~3x-6x less CPU/GC than 60-120Hz)
  const GYRO_MAX_ACTIVE = 24;
  const gyroItems = new Map();
  let gyroRaf = 0;
  let gyroTimer = 0;
  let gyroSimTime = 1.4;
  let gyroLastTs = 0;
  let gyroLastDrawTs = 0;
  let gyroDrawCount = 0;
  let gyroVisibleCount = 0;
  let gyroInTick = false;
  let gyroIO = null;
  if (typeof root.IntersectionObserver === 'function') {
    try {
      gyroIO = new root.IntersectionObserver((entries) => {
        let woke = false;
        for (let i = 0; i < entries.length; i++) {
          const ent = entries[i];
          const item = gyroItems.get(ent.target);
          if (item) {
            const was = item.inViewport;
            item.inViewport = Boolean(ent.isIntersecting);
            item.priority = effectiveGyroPriority(ent.target, item.inViewport, item.explicitPriority);
            if (item.inViewport && !was) woke = true;
          }
        }
        if (woke) gyroSchedule();
      }, { rootMargin: '64px' });
    } catch (_) {
      gyroIO = null;
    }
  }

  function gyroHash32(str, salt) {
    let h = (2166136261 ^ salt) >>> 0;
    for (let i = 0; i < str.length; i++) {
      h ^= str.charCodeAt(i);
      h = Math.imul(h, 16777619) >>> 0;
    }
    h ^= h >>> 16;
    h = Math.imul(h, 0x85ebca6b) >>> 0;
    h ^= h >>> 13;
    h = Math.imul(h, 0xc2b2ae35) >>> 0;
    return (h ^ (h >>> 16)) >>> 0;
  }

  function resolveGyroVariance(cv, seedHint) {
    if (cv && cv._gyroVar) return cv._gyroVar;
    const rawSeed = String(
      seedHint
      || cv?.getAttribute?.('data-gyro-seed')
      || cv?.closest?.('[data-key]')?.getAttribute?.('data-key')
      || cv?.closest?.('[data-member]')?.getAttribute?.('data-member')
      || ''
    ).trim();
    let v;
    if (rawSeed) {
      const h1 = gyroHash32(rawSeed, GYRO_SESSION_SALT);
      const h2 = gyroHash32(`${rawSeed}#spd`, GYRO_SESSION_SALT ^ 0x5bd1e995);
      v = {
        tOffset: (h1 / 0x100000000) * 90,
        speedMul: 0.84 + (h2 / 0x100000000) * 0.34,
      };
    } else {
      v = {
        tOffset: Math.random() * 90,
        speedMul: 0.84 + Math.random() * 0.34,
      };
    }
    if (cv) cv._gyroVar = v;
    return v;
  }

  const GYRO_HIDDEN_SEL = '.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]';
  function isGyroHidden(el, detailOpenArg) {
    if (!el || typeof el.closest !== 'function') return false;
    if (el.closest(GYRO_HIDDEN_SEL)) return true;
    const ownDialog = el.closest('dialog');
    if (ownDialog && !ownDialog.open) return true;
    const detailOpen = detailOpenArg !== undefined ? detailOpenArg : isPlanDetailOpen();
    if (detailOpen && !el.closest(MODAL_DIALOG_OPEN_SEL)) return true;
    return false;
  }

  function inferGyroBasePriority(cv) {
    let p = 0;
    const node = typeof cv?.closest === 'function' ? cv.closest('[data-node-key], [data-key], [data-member]') : null;
    if (node) {
      if (node.classList?.contains?.('is-selected')) p += 1000;
      if (node.getAttribute?.('data-hover') === 'true') p += 400;
      const b = node.getAttribute?.('data-bucket') || '';
      if (b === 'running') p += 200;
      else if (b === 'failed' || b === 'blocked') p += 100;
      else if (b === 'waiting') p += 50;
      else if (b === 'ok') p += 10;
    }
    return p;
  }

  function effectiveGyroPriority(cv, inViewport, explicitPrio, detailOpenArg) {
    if (isGyroHidden(cv, detailOpenArg)) return -1000;
    const base = (typeof explicitPrio === 'number' && Number.isFinite(explicitPrio))
      ? explicitPrio : inferGyroBasePriority(cv);
    return base + (inViewport ? 500 : 0);
  }

  function renderStaticHtmlGyroFallback(cv, elKey, size) {
    if (!cv) return null;
    const s = Math.max(16, Number(size) || Number(cv.getAttribute?.('data-gyro-size')) || 24);
    const rawKey = String(elKey || cv.getAttribute?.('data-gyro-el') || 'ti').toLowerCase();
    const seed = cv.getAttribute?.('data-gyro-seed') || '';
    try { cv.width = 0; cv.height = 0; } catch (_) {}
    const parent = cv.parentNode;
    if (parent?.classList?.contains?.('el-badge')) {
      parent.classList.remove('is-gyro');
      parent.classList.add('is-gyro-static');
    }
    if (typeof document !== 'undefined' && typeof document.createElementNS === 'function' && parent && typeof parent.insertBefore === 'function') {
      const spec = resolveGyroSpec(rawKey);
      const key = spec.key;
      const c1 = rgbA(spec.c1, 0.78);
      const c2 = rgbA(spec.c2, 0.72);
      const attrs = {
        class: 'gyro-static-svg', viewBox: '0 0 24 24', width: s, height: s,
        'data-gyro-el': rawKey, 'data-gyro-size': String(s), 'data-gyro-static': 'true', 'aria-hidden': 'true',
      };
      if (seed) attrs['data-gyro-seed'] = seed;
      const svg = svgEl('svg', attrs);
      if (svg.style) {
        svg.style.display = 'block';
        svg.style.width = '100%';
        svg.style.height = '100%';
        svg.style.borderRadius = '5px';
        svg.style.pointerEvents = 'none';
      }
      if (spec.cathedral) {
        const bg = '#08060d';
        const rim = rgbA(spec.c1, 0.34);
        const core = spec.coreHex || '#fef3c7';
        const shapes = [['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: bg, stroke: rim, 'stroke-width': 0.9 }]];
        if (key === 'octagram' || key === 'star-rose') {
          shapes.push(
            ['polygon', { points: '12,3.4 14.3,9.7 20.6,12 14.3,14.3 12,20.6 9.7,14.3 3.4,12 9.7,9.7', fill: c1, stroke: '#120b18', 'stroke-width': 0.7 }],
            ['polygon', { points: '6.0,6.0 12,8.4 18.0,6.0 15.6,12 18.0,18.0 12,15.6 6.0,18.0 8.4,12', fill: c2, opacity: 0.86, stroke: '#120b18', 'stroke-width': 0.65 }],
            ['circle', { cx: 12, cy: 12, r: 2.3, fill: core }],
          );
        } else if (key === 'opus' || key === 'rose') {
          shapes.push(
            ['circle', { cx: 12, cy: 12, r: 8.2, fill: c1, stroke: c2, 'stroke-width': 0.8 }],
            ['circle', { cx: 12, cy: 12, r: 5.2, fill: c2, stroke: '#140b0e', 'stroke-width': 0.75 }],
            ['path', { d: 'M12,3.8 V20.2 M3.8,12 H20.2 M6.2,6.2 L17.8,17.8 M17.8,6.2 L6.2,17.8', stroke: '#140b0e', 'stroke-width': 0.65 }],
            ['circle', { cx: 12, cy: 12, r: 2.2, fill: core }],
          );
        } else if (key === 'lancet') {
          shapes.push(
            ['path', { d: 'M6.2,19.8 V11.4 Q6.2,5.6 12,3.2 Q17.8,5.6 17.8,11.4 V19.8 Z', fill: c1, stroke: '#140a16', 'stroke-width': 0.75 }],
            ['path', { d: 'M12,3.2 V19.8 M6.2,13.6 H17.8', stroke: '#140a16', 'stroke-width': 0.7 }],
            ['polygon', { points: '12,11.0 14.2,13.6 12,16.2 9.8,13.6', fill: '#fbbf24' }],
            ['circle', { cx: 12, cy: 8.1, r: 1.9, fill: core }],
          );
        } else if (key === 'sonnet' || key === 'trefoil') {
          shapes.push(
            ['circle', { cx: 12, cy: 8.0, r: 4.3, fill: c1, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 8.5, cy: 14.2, r: 4.3, fill: c2, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 15.5, cy: 14.2, r: 4.3, fill: c1, stroke: '#140b0e', 'stroke-width': 0.7 }],
            ['circle', { cx: 12, cy: 12.1, r: 2.2, fill: core }],
          );
        } else {
          shapes.push(
            ['circle', { cx: 12, cy: 12, r: 7.0, fill: c1, stroke: c2, 'stroke-width': 0.8 }],
            ['path', { d: 'M5.2,11.6 Q12,9.2 18.8,12.0', fill: 'none', stroke: '#0c1816', 'stroke-width': 0.7 }],
            ['path', { d: 'M5.6,14.8 Q12,12.8 18.4,15.2', fill: 'none', stroke: '#0c1816', 'stroke-width': 0.7 }],
            ['circle', { cx: 14.2, cy: 9.2, r: 1.6, fill: '#fbbf24' }],
          );
        }
        addSpecs(svg, shapes);
      } else if (key === 'pro-next') {
        addSpecs(svg, [
          ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: '#06070e', stroke: 'rgba(245,178,52,0.34)', 'stroke-width': 0.9 }],
          ['line', { x1: 7.0, y1: 3.3, x2: 17.0, y2: 20.7, stroke: 'rgba(125,211,252,0.78)', 'stroke-width': 1.4, 'stroke-linecap': 'round' }],
          ['ellipse', { cx: 12, cy: 12, rx: 8.6, ry: 2.6, fill: 'none', stroke: '#fbbf24', 'stroke-width': 1.45, transform: 'rotate(-30 12 12)' }],
          ['circle', { cx: 12, cy: 12, r: 3.5, fill: '#04050a', stroke: '#fef08a', 'stroke-width': 0.95 }],
        ]);
      } else if (spec.celestial) {
        const bg = '#060911';
        const rim = rgbA(spec.c1, 0.30);
        const core = spec.coreHex || '#e0f2fe';
        const shapes = [['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: bg, stroke: rim, 'stroke-width': 0.9 }]];
        if (key === 'astra') {
          shapes.push(
            ['circle', { cx: 11.6, cy: 13.0, r: 2.0, fill: core }],
            ['circle', { cx: 6.2, cy: 12.2, r: 1.25, fill: c1 }],
            ['circle', { cx: 14.8, cy: 16.0, r: 1.2, fill: c1 }],
            ['circle', { cx: 15.6, cy: 10.2, r: 1.25, fill: core }],
            ['circle', { cx: 17.8, cy: 12.6, r: 1.15, fill: c2 }],
            ['circle', { cx: 17.4, cy: 8.2, r: 1.0, fill: c2 }],
          );
        } else if (key === 'sol') {
          shapes.push(
            ['ellipse', { cx: 12, cy: 12, rx: 9.2, ry: 3.1, fill: 'none', stroke: c2, 'stroke-width': 0.8, transform: 'rotate(-20 12 12)' }],
            ['circle', { cx: 12, cy: 12, r: 5.8, fill: c1 }],
            ['circle', { cx: 12, cy: 12, r: 3.8, fill: core }],
            ['circle', { cx: 18.8, cy: 10.0, r: 1.1, fill: '#38bdf8' }],
          );
        } else if (key === 'terra') {
          shapes.push(
            ['ellipse', { cx: 12, cy: 12, rx: 9.2, ry: 3.0, fill: 'none', stroke: c2, 'stroke-width': 0.85, transform: 'rotate(-25 12 12)' }],
            ['circle', { cx: 12, cy: 12, r: 6.0, fill: c1 }],
            ['circle', { cx: 10.6, cy: 11.0, r: 2.2, fill: '#2dd4bf', opacity: 0.78 }],
            ['circle', { cx: 18.4, cy: 9.2, r: 1.5, fill: '#cbd5e1' }],
          );
        } else {
          shapes.push(
            ['circle', { cx: 18.6, cy: 5.4, r: 1.8, fill: '#38bdf8' }],
            ['circle', { cx: 11.2, cy: 12.8, r: 6.4, fill: '#334155' }],
            ['path', { d: 'M11.2,6.4 A6.4,6.4 0 1,1 11.2,19.2 A4.0,6.4 0 1,0 11.2,6.4 Z', fill: core }],
          );
        }
        addSpecs(svg, shapes);
      } else if (spec.emblem || key === '3p') {
        const shapes = N._graphProviders?.staticHtmlSpecs?.(key, spec);
        addSpecs(svg, (Array.isArray(shapes) && shapes.length) ? shapes : [
          ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: '#090c14', stroke: c1, 'stroke-width': 1.1 }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c2, 'stroke-width': 0.9, transform: 'rotate(-32 12 12)' }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c1, 'stroke-width': 0.9, transform: 'rotate(32 12 12)' }],
          ['circle', { cx: 12, cy: 12, r: 2.5, fill: spec.coreHex || '#fff3c4' }],
        ]);
      } else {
        addSpecs(svg, [
          ['rect', { x: 0.8, y: 0.8, width: 22.4, height: 22.4, rx: 4.8, fill: '#090c14', stroke: c1, 'stroke-width': 1.1 }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c2, 'stroke-width': 0.9, transform: 'rotate(-32 12 12)' }],
          ['ellipse', { cx: 12, cy: 12, rx: 8, ry: 3.4, fill: 'none', stroke: c1, 'stroke-width': 0.9, transform: 'rotate(32 12 12)' }],
          ['circle', { cx: 12, cy: 12, r: 2.5, fill: spec.coreHex || '#fff3c4' }],
        ]);
      }
      if (spec.isNext) {
        const foldCol = key === 'pro-next' ? 'rgba(251,191,36,0.94)' : rgbA(spec.c1, 0.94);
        const foldShapes = [
          ['path', { d: 'M15.04,0.8 H18.4 A4.8,4.8 0 0,1 23.2,5.6 V8.96 Z', fill: foldCol, 'data-next-fold': 'true' }],
          ['line', { x1: 15.04, y1: 0.8, x2: 23.2, y2: 8.96, stroke: '#fffbeb', 'stroke-width': 0.6 }],
        ];
        if (s >= 24) {
          foldShapes.push(['path', { d: 'M19.7,3.25 H21.8 M20.75,2.2 V4.3', stroke: '#090c14', 'stroke-width': 0.85, 'stroke-linecap': 'round' }]);
        }
        addSpecs(svg, foldShapes);
      }
      parent.insertBefore(svg, cv);
      if (typeof cv.remove === 'function') cv.remove();
      else parent.removeChild?.(cv);
      return svg;
    }
    cv.setAttribute?.('data-gyro-static', 'true');
    return null;
  }

  function stopGyroLoop() {
    if (gyroRaf && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(gyroRaf);
    if (gyroTimer && typeof root.clearTimeout === 'function') root.clearTimeout(gyroTimer);
    gyroRaf = 0;
    gyroTimer = 0;
  }

  const GYRO_HIDDEN_RELEASE_MS = 4000;
  const GYRO_OCCLUDED_RELEASE_MS = 2000;
  const gyroOverlayHosts = new Map();
  const overlayPickScratch = [];
  let gyroReleaseTimer = 0;
  const hasGyroWork = () => gyroItems.size > 0 || gyroOverlayHosts.size > 0;
  function clearGyroReleaseTimer() {
    if (gyroReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(gyroReleaseTimer);
    gyroReleaseTimer = 0;
  }
  function stopGyroRafIfEmpty() {
    if (!hasGyroWork()) stopGyroLoop();
  }

  function gyroUnregisterCanvas(cv, invokeEvict = false) {
    const item = cv ? gyroItems.get(cv) : null;
    if (!item) return;
    try { gyroIO?.unobserve?.(cv); } catch (_) {}
    try { cv.width = 0; cv.height = 0; } catch (_) {}
    if (item.host && item.host._gyroCanvas === cv) item.host._gyroCanvas = null;
    gyroItems.delete(cv);
    if (invokeEvict && typeof item.onEvict === 'function') {
      try { item.onEvict(cv, item); } catch (_) {}
    }
  }

  function gyroUnregisterSubtree(el) {
    if (!el || !gyroItems.size) return;
    if (el.tagName === 'CANVAS') {
      gyroUnregisterCanvas(el, false);
    } else {
      if (el._gyroCanvas) gyroUnregisterCanvas(el._gyroCanvas, false);
      if (el._refs?.modelPillEl?._gyroCanvas) gyroUnregisterCanvas(el._refs.modelPillEl._gyroCanvas, false);
      const isLeafNode = Boolean(el._refs && !el.classList?.contains?.('g-dock'));
      if (gyroItems.size && !isLeafNode && typeof el.querySelectorAll === 'function') {
        const list = el.querySelectorAll('.gyro-atom-canvas');
        for (let i = 0; i < list.length; i++) gyroUnregisterCanvas(list[i], false);
      }
    }
    stopGyroRafIfEmpty();
  }

  function gyroFindLowest(detailOpenArg) {
    const detailOpen = detailOpenArg !== undefined ? detailOpenArg : isPlanDetailOpen();
    let lowCv = null;
    let lowItem = null;
    for (const [cv, item] of gyroItems.entries()) {
      item.priority = effectiveGyroPriority(cv, item.inViewport, item.explicitPriority, detailOpen);
      if (!lowItem || item.priority < lowItem.priority
        || (item.priority === lowItem.priority && item.createdAt < lowItem.createdAt)) {
        lowCv = cv;
        lowItem = item;
      }
    }
    return lowCv ? { cv: lowCv, item: lowItem } : null;
  }

  function gyroPrune() {
    const now = Date.now();
    for (const [cv, item] of gyroItems.entries()) {
      if (cv.isConnected) {
        item.seenConnected = true;
      } else if (item.seenConnected || (now - item.createdAt > 1500)) {
        gyroUnregisterCanvas(cv, false);
      }
    }
    if (!hasGyroWork()) {
      clearGyroSpriteCache();
      releaseCelestial();
    }
    stopGyroRafIfEmpty();
  }

  function gyroCanAcquire(priority) {
    if (gyroItems.size < GYRO_MAX_ACTIVE) return true;
    gyroPrune();
    if (gyroItems.size < GYRO_MAX_ACTIVE) return true;
    const low = gyroFindLowest();
    return Boolean(low && priority > low.item.priority);
  }

  function ensureGyroCanvasSized(item) {
    const cv = item.cv;
    const s = item.size;
    const dpr = Math.min(Math.max(root.devicePixelRatio || 1, 1.25), s <= 36 ? 1.5 : 2);
    const px = Math.round(s * dpr);
    const resized = cv.width !== px || cv.height !== px;
    if (cv.width !== px) cv.width = px;
    if (cv.height !== px) cv.height = px;
    if (!item.ctx || item.released || resized) {
      const ctx = cv.getContext?.('2d') || null;
      if (!ctx) return null;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      item.ctx = ctx;
      item.released = false;
    }
    return item.ctx;
  }

  const GYRO_MAX_OVERLAY_PIXELS = 700000;
  function resetOverlayHost(host) {
    zeroCanvas(host.canvas);
    host.ctx = null;
    host.w = host.h = host.dpr = 0;
    host.hadContent = false;
  }

  function tickOverlayHost(host, light, bright, detailOpen) {
    const cv = host?.canvas;
    if (!cv || typeof host.entriesFn !== 'function') return 0;
    if (!cv.isConnected || isGyroHidden(cv, detailOpen)) {
      if (host.w || host.h || cv.width || cv.height) resetOverlayHost(host);
      return 0;
    }
    const entries = host.entriesFn();
    const total = Array.isArray(entries) ? entries.length : 0;
    if (!total) {
      if (host.w || host.h || cv.width || cv.height || host.hadContent) resetOverlayHost(host);
      return 0;
    }
    const parent = cv.parentElement || cv.parentNode;
    let cssW = Math.floor(cv.clientWidth || parent?.clientWidth || 0);
    let cssH = Math.floor(cv.clientHeight || parent?.clientHeight || 0);
    if (cssW < 1 || cssH < 1) {
      if (!host.cachedRect && typeof cv.getBoundingClientRect === 'function') {
        host.cachedRect = cv.getBoundingClientRect();
      }
      cssW = Math.floor(host.cachedRect?.width || 0);
      cssH = Math.floor(host.cachedRect?.height || 0);
    }
    if (cssW < 1 || cssH < 1) { resetOverlayHost(host); return 0; }
    let dpr = 1;
    if (cssW * cssH > GYRO_MAX_OVERLAY_PIXELS) {
      dpr = Math.sqrt(GYRO_MAX_OVERLAY_PIXELS / (cssW * cssH));
    }
    let pw = Math.max(1, Math.floor(cssW * dpr));
    let ph = Math.max(1, Math.floor(cssH * dpr));
    if (pw * ph > GYRO_MAX_OVERLAY_PIXELS) {
      const shrink = Math.sqrt(GYRO_MAX_OVERLAY_PIXELS / (pw * ph));
      pw = Math.max(1, Math.floor(pw * shrink));
      ph = Math.max(1, Math.floor(ph * shrink));
    }
    if (cv.width !== pw) cv.width = pw;
    if (cv.height !== ph) cv.height = ph;
    if (cv.style) {
      const wPx = `${cssW}px`;
      const hPx = `${cssH}px`;
      if (cv.style.width !== wPx) cv.style.width = wPx;
      if (cv.style.height !== hPx) cv.style.height = hPx;
    }
    if (!host.ctx) host.ctx = cv.getContext?.('2d') || null;
    const ctx = host.ctx;
    if (!ctx) return 0;
    const sx = pw / cssW;
    const sy = ph / cssH;
    host.w = cssW; host.h = cssH; host.dpr = sx;
    ctx.setTransform(sx, 0, 0, sy, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);
    let drawList = entries, count = total;
    if (total > GYRO_MAX_ACTIVE) {
      count = 0;
      for (let i = 0; i < total; i++) {
        const e = entries[i];
        if (!e) continue;
        const p = Number(e.priority) || 0;
        let j = count < GYRO_MAX_ACTIVE ? count - 1 : GYRO_MAX_ACTIVE - 2;
        if (count < GYRO_MAX_ACTIVE) count += 1;
        else if (p <= (Number(overlayPickScratch[GYRO_MAX_ACTIVE - 1].priority) || 0)) continue;
        while (j >= 0 && (Number(overlayPickScratch[j].priority) || 0) < p) { overlayPickScratch[j + 1] = overlayPickScratch[j]; j -= 1; }
        overlayPickScratch[j + 1] = e;
      }
      drawList = overlayPickScratch;
    }
    let drawn = 0;
    for (let i = 0; i < count; i++) {
      const e = drawList[i];
      if (!e) continue;
      const spec = resolveGyroSpec(e.elKey);
      const sk = String(e.seed || e.key || '');
      let v = sk ? host.variance.get(sk) : null;
      if (!v) {
        v = resolveGyroVariance(null, sk);
        if (sk) {
          if (host.variance.size >= 128) host.variance.delete(host.variance.keys().next().value);
          host.variance.set(sk, v);
        }
      }
      const drawSz = Math.max(12, Number(e.size) || 24);
      ctx.save();
      ctx.translate(Number(e.x) || 0, Number(e.y) || 0);
      drawGyroElement(ctx, drawSz, spec, gyroSimTime * v.speedMul + v.tOffset, light, bright, gyroSimTime);
      if (e.tipOpen && typeof ctx.roundRect === 'function') {
        ctx.save();
        ctx.beginPath();
        ctx.roundRect(0.5, 0.5, drawSz - 1, drawSz - 1, Math.max(4, Math.round(drawSz * 0.2)));
        ctx.strokeStyle = 'rgba(148,187,255,0.86)';
        ctx.lineWidth = 1.5;
        ctx.stroke();
        ctx.restore();
      }
      if (e.provider) drawProviderChitCanvas(ctx, drawSz, drawSz, e.provider, light);
      ctx.restore();
      drawn += 1;
    }
    if (drawList === overlayPickScratch) for (let i = 0; i < overlayPickScratch.length; i++) overlayPickScratch[i] = null;
    host.hadContent = drawn > 0;
    return drawn;
  }

  function tickOverlay(hostKey) {
    if (!HAS_CANVAS || isUiOffscreen()) return 0;
    const light = false, bright = getPlasmaBrightnessFactor(), detailOpen = isPlanDetailOpen();
    let drawn = 0;
    if (hostKey !== undefined) {
      const host = gyroOverlayHosts.get(String(hostKey));
      drawn = host ? tickOverlayHost(host, light, bright, detailOpen) : 0;
    } else {
      for (const host of gyroOverlayHosts.values()) drawn += tickOverlayHost(host, light, bright, detailOpen);
    }
    if (!gyroInTick && drawn > 0 && !isUiPaused()) gyroSchedule();
    return drawn;
  }

  function setOverlayHost(hostKey, canvas, entriesFn) {
    const key = String(hostKey || '');
    if (!key) return false;
    if (!canvas || typeof entriesFn !== 'function') { clearOverlayHost(key); return false; }
    const prev = gyroOverlayHosts.get(key);
    if (prev && prev.canvas === canvas) {
      prev.entriesFn = entriesFn;
      prev.cachedRect = null;
    } else {
      if (prev) {
        prev.ro?.disconnect?.();
        zeroCanvas(prev.canvas);
      }
      const hostObj = { canvas, entriesFn, ctx: null, w: 0, h: 0, dpr: 0, hadContent: false, cachedRect: null, ro: null, variance: new Map() };
      if (typeof root.ResizeObserver === 'function') {
        try {
          const ro = new root.ResizeObserver(() => { hostObj.cachedRect = null; });
          ro.observe(canvas.parentElement || canvas);
          hostObj.ro = ro;
        } catch (_) {}
      }
      gyroOverlayHosts.set(key, hostObj);
    }
    if (!isUiOffscreen()) { tickOverlay(key); if (!isUiPaused()) gyroSchedule(); }
    return true;
  }

  function clearOverlayHost(hostKey) {
    const key = String(hostKey || '');
    const prev = gyroOverlayHosts.get(key);
    if (!prev) return;
    prev.ro?.disconnect?.();
    prev.ro = null;
    prev.cachedRect = null;
    zeroCanvas(prev.canvas);
    prev.variance.clear();
    gyroOverlayHosts.delete(key);
    if (!hasGyroWork()) { clearGyroSpriteCache(); releaseCelestial(); }
    stopGyroRafIfEmpty();
  }

  function releaseGyroBuffers() {
    clearGyroReleaseTimer();
    stopGyroLoop();
    clearGyroSpriteCache();
    rgbaCache.clear();
    gyroGradCache = new WeakMap();
    releaseCelestial();
    for (const [cv, item] of [...gyroItems.entries()]) {
      if (!cv.isConnected) gyroUnregisterCanvas(cv, false);
      else { zeroCanvas(cv); item.ctx = null; item.released = true; }
    }
    for (const host of gyroOverlayHosts.values()) {
      host.cachedRect = null;
      resetOverlayHost(host);
    }
    gyroVisibleCount = 0;
  }

  let gyroFromTimer = false;
  function gyroFrameMs() {
    return isLowPowerMode() ? Math.max(GYRO_FRAME_MS, 100) : GYRO_FRAME_MS;
  }
  function gyroSchedule() {
    if (!HAS_CANVAS || gyroRaf || gyroTimer || !hasGyroWork() || prefersReducedMotion() || isUiPaused() || typeof root.requestAnimationFrame !== 'function') return;
    clearGyroReleaseTimer();
    ensureDetailObserver();
    gyroLastTs = typeof performance !== 'undefined' ? performance.now() : Date.now();
    gyroRaf = root.requestAnimationFrame(gyroTick);
  }

  function scheduleGyroNext(delayMs) {
    if (!hasGyroWork() || isUiPaused() || prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') return;
    const wait = Math.max(0, Math.round(delayMs));
    if (wait > 16 && typeof root.setTimeout === 'function') {
      if (gyroTimer) return;
      gyroTimer = root.setTimeout(() => {
        gyroTimer = 0;
        if (!gyroRaf && hasGyroWork() && !isUiPaused() && !prefersReducedMotion()) {
          gyroFromTimer = true;
          gyroRaf = root.requestAnimationFrame(gyroTick);
        }
      }, wait);
    } else if (!gyroRaf) {
      gyroRaf = root.requestAnimationFrame(gyroTick);
    }
  }

  function gyroTick(now) {
    gyroRaf = 0;
    const fromTimer = gyroFromTimer;
    gyroFromTimer = false;
    if (gyroInTick || !HAS_CANVAS || isUiPaused()) return;
    const ts = typeof now === 'number' ? now : (typeof performance !== 'undefined' ? performance.now() : Date.now());
    const frameMs = gyroFrameMs();
    if (!fromTimer && gyroLastDrawTs && (ts - gyroLastDrawTs) < frameMs - 4) {
      scheduleGyroNext(frameMs - (ts - gyroLastDrawTs));
      return;
    }
    gyroInTick = true;
    let visCount = 0;
    let hasPending = false;
    try {
      if (gyroLastTs) gyroSimTime += Math.min(0.08, Math.max(0, (ts - gyroLastTs) / 1000));
      gyroLastTs = ts;
      gyroLastDrawTs = ts;
      const light = false;
      const bright = getPlasmaBrightnessFactor();
      const wall = Date.now();
      const detailOpen = isPlanDetailOpen();
      for (const [cv, item] of gyroItems.entries()) {
        if (cv.isConnected) item.seenConnected = true;
        else if (item.seenConnected || (wall - item.createdAt > 1500)) {
          gyroUnregisterCanvas(cv, false);
          continue;
        } else {
          hasPending = true;
          continue;
        }
        if (!item.inViewport || isGyroHidden(cv, detailOpen)) {
          if (cv.width || cv.height) {
            zeroCanvas(cv);
            item.ctx = null;
            item.released = true;
          }
          continue;
        }
        if (visCount >= GYRO_MAX_ACTIVE) continue;
        const ctx = ensureGyroCanvasSized(item);
        if (!ctx) continue;
        visCount += 1;
        ctx.clearRect(0, 0, item.size, item.size);
        drawGyroElement(ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright, gyroSimTime);
      }
      for (const host of gyroOverlayHosts.values()) {
        visCount += tickOverlayHost(host, light, bright, detailOpen);
      }
      gyroVisibleCount = visCount;
      if (visCount > 0) gyroDrawCount += 1;
    } finally {
      gyroInTick = false;
    }
    if (visCount > 0 || hasPending) scheduleGyroNext(frameMs);
  }

  function registerGyroCanvas(cv, elKey, size, seedHint, opts = {}) {
    if (!HAS_CANVAS || !cv || typeof cv.getContext !== 'function') return false;
    if (!opts.allowInLowPower && isLowPowerMode()) return false;
    const prev = gyroItems.get(cv);
    const inViewport = opts.inViewport !== undefined ? Boolean(opts.inViewport) : (prev ? prev.inViewport : true);
    const explicitPriority = (typeof opts.priority === 'number' && Number.isFinite(opts.priority))
      ? opts.priority : (prev ? prev.explicitPriority : null);
    if (!prev && isGyroHidden(cv)) return false;
    const priority = effectiveGyroPriority(cv, inViewport, explicitPriority);
    if (!prev && gyroItems.size >= GYRO_MAX_ACTIVE) {
      gyroPrune();
      while (gyroItems.size >= GYRO_MAX_ACTIVE) {
        const low = gyroFindLowest();
        if (!low || priority <= low.item.priority) return false;
        gyroUnregisterCanvas(low.cv, true);
      }
    }
    const s = Math.max(16, Number(size) || Number(cv.getAttribute?.('data-gyro-size')) || 24);
    const spec = resolveGyroSpec(elKey);
    if (spec.celestial) maybeLoadCelestialChunk(spec.key);
    const variance = prev ? { tOffset: prev.tOffset, speedMul: prev.speedMul } : resolveGyroVariance(cv, seedHint);
    const item = {
      cv, ctx: null, released: false, size: s, spec,
      tOffset: variance.tOffset,
      speedMul: variance.speedMul,
      inViewport,
      explicitPriority,
      priority,
      host: opts.host || prev?.host || null,
      onEvict: opts.onEvict || prev?.onEvict || null,
      seenConnected: Boolean(cv.isConnected),
      createdAt: prev ? prev.createdAt : Date.now(),
    };
    const ctx = ensureGyroCanvasSized(item);
    if (!ctx) return false;
    gyroItems.set(cv, item);
    if (!prev && gyroIO) {
      try { gyroIO.observe(cv); } catch (_) {}
    }
    ctx.clearRect(0, 0, s, s);
    drawGyroElement(ctx, s, spec, gyroSimTime * item.speedMul + item.tOffset, false, undefined, gyroSimTime);
    gyroSchedule();
    return true;
  }

  function promoteStaticHtmlGyro(svg) {
    const parent = svg?.parentNode;
    if (!parent || typeof parent.insertBefore !== 'function' || typeof document?.createElement !== 'function') return false;
    const elKey = svg.getAttribute('data-gyro-el');
    const size = Number(svg.getAttribute('data-gyro-size')) || 24;
    const seed = svg.getAttribute('data-gyro-seed') || '';
    const cv = document.createElement('canvas');
    cv.className = 'gyro-atom-canvas';
    cv.setAttribute('data-gyro-el', elKey);
    cv.setAttribute('data-gyro-size', String(size));
    if (seed) cv.setAttribute('data-gyro-seed', seed);
    parent.insertBefore(cv, svg);
    if (typeof svg.remove === 'function') svg.remove();
    else parent.removeChild?.(svg);
    if (registerGyroCanvas(cv, elKey, size, seed, { onEvict: (evCv) => renderStaticHtmlGyroFallback(evCv, elKey, size) })) {
      if (parent.classList?.contains?.('el-badge')) {
        parent.classList.remove('is-gyro-static');
        parent.classList.add('is-gyro');
      }
      return true;
    }
    renderStaticHtmlGyroFallback(cv, elKey, size);
    return false;
  }

  function scanGyroCanvases(scope) {
    if (!HAS_CANVAS) return;
    gyroPrune();
    const detailOpen = isPlanDetailOpen();
    for (const [cv, item] of gyroItems.entries()) {
      item.priority = effectiveGyroPriority(cv, item.inViewport, item.explicitPriority, detailOpen);
    }
    const rootEl = scope || document;
    if (rootEl && typeof rootEl.querySelectorAll === 'function') {
      const rootConnected = (typeof document !== 'undefined' && rootEl === document) || Boolean(rootEl.isConnected);
      const list = Array.from(rootEl.querySelectorAll('canvas.gyro-atom-canvas[data-gyro-el]'));
      for (let i = 0; i < list.length; i++) {
        const cv = list[i];
        if (!cv.parentNode || (rootConnected && !cv.isConnected)) continue;
        const elKey = cv.getAttribute('data-gyro-el');
        const size = Number(cv.getAttribute('data-gyro-size')) || 24;
        const ex = gyroItems.get(cv);
        if (isGyroHidden(cv, detailOpen)) {
          if (ex) ex.priority = -1000;
          continue;
        }
        if (!ex || ex.spec.rawKey !== String(elKey || '').toLowerCase() || ex.size !== size) {
          if (cv.closest?.('foreignObject')) continue;
          const ok = registerGyroCanvas(cv, elKey, size, '', {
            onEvict: (evCv) => renderStaticHtmlGyroFallback(evCv, elKey, size),
          });
          if (!ok) renderStaticHtmlGyroFallback(cv, elKey, size);
        } else {
          ex.priority = effectiveGyroPriority(cv, ex.inViewport, ex.explicitPriority, detailOpen);
        }
      }
      const statics = Array.from(rootEl.querySelectorAll('svg.gyro-static-svg[data-gyro-el]'));
      for (let i = 0; i < statics.length; i++) {
        const svg = statics[i];
        if (!svg.parentNode || (rootConnected && !svg.isConnected)) continue;
        if (isGyroHidden(svg, detailOpen)) continue;
        const prio = effectiveGyroPriority(svg, true, null, detailOpen);
        if (!gyroCanAcquire(prio)) continue;
        promoteStaticHtmlGyro(svg);
      }
    }
    gyroPrune();
    gyroSchedule();
  }

  if (HAS_CANVAS) {
    visibilityApi.subscribe(({ paused, hidden, occluded }) => {
      clearGyroReleaseTimer();
      if (paused) {
        stopGyroLoop();
        if ((hidden || occluded) && typeof root.setTimeout === 'function') {
          gyroReleaseTimer = root.setTimeout(() => {
            gyroReleaseTimer = 0;
            if (isUiOffscreen()) releaseGyroBuffers();
          }, hidden ? GYRO_HIDDEN_RELEASE_MS : GYRO_OCCLUDED_RELEASE_MS);
        }
      } else {
        if (prefersReducedMotion()) redrawAllGyroCanvases();
        gyroSchedule();
      }
    });
  }
  function redrawAllGyroCanvases() {
    if (!HAS_CANVAS || !hasGyroWork()) return;
    const light = false, bright = getPlasmaBrightnessFactor(), detailOpen = isPlanDetailOpen();
    for (const [cv, item] of gyroItems.entries()) {
      if (!cv.isConnected || isGyroHidden(cv, detailOpen)) continue;
      const ctx = ensureGyroCanvasSized(item);
      if (!ctx) continue;
      ctx.clearRect(0, 0, item.size, item.size);
      drawGyroElement(ctx, item.size, item.spec, gyroSimTime * item.speedMul + item.tOffset, light, bright, gyroSimTime);
    }
    for (const host of gyroOverlayHosts.values()) tickOverlayHost(host, light, bright, detailOpen);
  }

  N.gyro = {
    registerCanvas: registerGyroCanvas,
    scan: scanGyroCanvases,
    prune: gyroPrune,
    redrawAll: redrawAllGyroCanvases,
    drawElement: drawGyroElement,
    releaseBuffers: releaseGyroBuffers,
    setOverlayHost,
    clearOverlayHost,
    tickOverlay,
    getStats: () => ({
      active: gyroItems.size, visible: gyroVisibleCount, draws: gyroDrawCount,
      sprites: gyroSpriteCache.size, maxActive: GYRO_MAX_ACTIVE, paused: isUiPaused(),
      overlayHosts: gyroOverlayHosts.size, poolSize: gyroPtPool.length,
    }),
  };
  const CLAUDE_CHIT_RAYS = [
    [12, 2.2, 12, 21.8], [2.6, 9.2, 21.4, 14.8], [5.2, 4.4, 18.8, 19.6],
    [18.8, 4.4, 5.2, 19.6], [2.6, 14.8, 21.4, 9.2],
  ];
  const OPENAI_CHIT_ARMS = [
    [11.6, 3.2, 15.6, 5.5, 17.1, 6.4, 17.6, 8.3, 16.7, 9.8, 12, 12.5],
    [16.4, 6.2, 18.7, 10.2, 19.6, 11.7, 19.1, 13.6, 17.6, 14.5, 12.9, 11.8],
    [17.2, 13.8, 14.9, 17.8, 14, 19.3, 12.1, 19.8, 10.6, 18.9, 10.6, 13.5],
    [12.4, 20.8, 8.4, 18.5, 6.9, 17.6, 6.4, 15.7, 7.3, 14.2, 12, 11.5],
    [7.6, 17.8, 5.3, 13.8, 4.4, 12.3, 4.9, 10.4, 6.4, 9.5, 11.1, 12.2],
    [6.8, 10.2, 9.1, 6.2, 10, 4.7, 11.9, 4.2, 13.4, 5.1, 13.4, 10.5],
  ];
  const GEMINI_CHIT_QUADS = [
    ['#EA4335', 'M12.25 12.25 L1.6 12 C8.4 11 11 8.4 12 1.6 Z', 12.25, 12.25, 1.6, 12, 8.4, 11, 11, 8.4, 12, 1.6],
    ['#4285F4', 'M11.75 12.25 L12 1.6 C13 8.4 15.6 11 22.4 12 Z', 11.75, 12.25, 12, 1.6, 13, 8.4, 15.6, 11, 22.4, 12],
    ['#34A853', 'M11.75 11.75 L22.4 12 C15.6 13 13 15.6 12 22.4 Z', 11.75, 11.75, 22.4, 12, 15.6, 13, 13, 15.6, 12, 22.4],
    ['#FBBC05', 'M12.25 11.75 L12 22.4 C11 15.6 8.4 13 1.6 12 Z', 12.25, 11.75, 12, 22.4, 11, 15.6, 8.4, 13, 1.6, 12],
  ];
  function providerChitGeometry(w, h) {
    const bw = Math.max(12, Number(w) || 24);
    const bh = Math.max(12, Number(h) || 24);
    const base = Math.min(bw, bh);
    const d = Math.max(10, Math.min(16, Math.round(base * 0.46)));
    const r = d / 2;
    const overhang = Math.max(2, Math.round(base * 0.12));
    return { d, r, cx: r - overhang, cy: bh - r + overhang, iconSize: Math.max(6, Math.round(d * 0.68)) };
  }
  function drawProviderChitCanvas(ctx, w, h, provider, _isLight) {
    if (!ctx || !provider) return;
    const isExtra = Boolean(N._graphProviders?.hasChit?.(provider));
    if (provider !== 'gemini' && provider !== 'claude' && provider !== 'openai' && !isExtra) return;
    const g = providerChitGeometry(w, h);
    const sc = g.iconSize / 24;
    const ox = g.cx - g.iconSize / 2;
    const oy = g.cy - g.iconSize / 2;
    ctx.save();
    ctx.beginPath();
    ctx.arc(g.cx, g.cy, g.r, 0, Math.PI * 2);
    ctx.fillStyle = '#11151d';
    ctx.fill();
    ctx.strokeStyle = 'rgba(255,255,255,0.24)';
    ctx.lineWidth = 1.1;
    ctx.stroke();
    if (provider === 'gemini') {
      for (let i = 0; i < GEMINI_CHIT_QUADS.length; i++) {
        const q = GEMINI_CHIT_QUADS[i];
        ctx.beginPath();
        ctx.moveTo(ox + q[2] * sc, oy + q[3] * sc);
        ctx.lineTo(ox + q[4] * sc, oy + q[5] * sc);
        if (typeof ctx.bezierCurveTo === 'function') {
          ctx.bezierCurveTo(ox + q[6] * sc, oy + q[7] * sc, ox + q[8] * sc, oy + q[9] * sc, ox + q[10] * sc, oy + q[11] * sc);
        } else {
          ctx.lineTo(ox + q[10] * sc, oy + q[11] * sc);
        }
        ctx.closePath();
        ctx.fillStyle = q[0];
        ctx.fill();
      }
    } else if (provider === 'claude') {
      ctx.strokeStyle = '#e07a5f';
      ctx.lineWidth = Math.max(0.9, 2.2 * sc);
      ctx.lineCap = 'round';
      for (let i = 0; i < CLAUDE_CHIT_RAYS.length; i++) {
        const ray = CLAUDE_CHIT_RAYS[i];
        ctx.beginPath();
        ctx.moveTo(ox + ray[0] * sc, oy + ray[1] * sc);
        ctx.lineTo(ox + ray[2] * sc, oy + ray[3] * sc);
        ctx.stroke();
      }
      ctx.beginPath();
      ctx.arc(ox + 12 * sc, oy + 12 * sc, Math.max(0.8, 2.2 * sc), 0, Math.PI * 2);
      ctx.fillStyle = '#e07a5f';
      ctx.fill();
    } else if (provider === 'openai') {
      ctx.strokeStyle = '#e8eaed';
      ctx.lineWidth = Math.max(0.8, 1.85 * sc);
      ctx.lineCap = 'round';
      ctx.lineJoin = 'round';
      for (let i = 0; i < OPENAI_CHIT_ARMS.length; i++) {
        const a = OPENAI_CHIT_ARMS[i];
        ctx.beginPath();
        ctx.moveTo(ox + a[0] * sc, oy + a[1] * sc);
        ctx.lineTo(ox + a[2] * sc, oy + a[3] * sc);
        if (typeof ctx.bezierCurveTo === 'function') {
          ctx.bezierCurveTo(ox + a[4] * sc, oy + a[5] * sc, ox + a[6] * sc, oy + a[7] * sc, ox + a[8] * sc, oy + a[9] * sc);
        } else {
          ctx.lineTo(ox + a[8] * sc, oy + a[9] * sc);
        }
        ctx.lineTo(ox + a[10] * sc, oy + a[11] * sc);
        ctx.stroke();
      }
    } else if (isExtra) {
      N._graphProviders.drawChitCanvas(ctx, ox, oy, sc, provider);
    }
    ctx.restore();
  }
  function appendProviderChitSvg(host, w, h, provider, isDock) {
    const isExtra = Boolean(N._graphProviders?.hasChit?.(provider));
    if (!host || (provider !== 'gemini' && provider !== 'claude' && provider !== 'openai' && !isExtra)) return;
    const g = providerChitGeometry(w, h);
    const sc = g.iconSize / 24;
    const ox = g.cx - g.iconSize / 2;
    const oy = g.cy - g.iconSize / 2;
    const wrap = addSvg(host, 'g', {
      class: isDock ? 'dock-provider-chit' : 'node-provider-chit',
      'data-provider': provider, 'aria-hidden': 'true',
    });
    addSvg(wrap, 'circle', { class: 'provider-chit-bg', cx: g.cx.toFixed(2), cy: g.cy.toFixed(2), r: g.r.toFixed(2) });
    const mark = addSvg(wrap, 'g', { transform: `translate(${ox.toFixed(2)},${oy.toFixed(2)}) scale(${sc.toFixed(4)})` });
    if (provider === 'gemini') {
      for (let i = 0; i < GEMINI_CHIT_QUADS.length; i++) {
        addSvg(mark, 'path', { d: GEMINI_CHIT_QUADS[i][1], fill: GEMINI_CHIT_QUADS[i][0] });
      }
    } else if (provider === 'claude') {
      const rays = addSvg(mark, 'g', { stroke: '#e07a5f', 'stroke-width': '2.1', 'stroke-linecap': 'round' });
      for (let i = 0; i < CLAUDE_CHIT_RAYS.length; i++) {
        const r = CLAUDE_CHIT_RAYS[i];
        addSvg(rays, 'line', { x1: r[0], y1: r[1], x2: r[2], y2: r[3] });
      }
      addSvg(mark, 'circle', { cx: 12, cy: 12, r: 2.2, fill: '#e07a5f' });
    } else if (provider === 'openai') {
      const arms = addSvg(mark, 'g', {
        class: 'provider-chit-openai', fill: 'none', 'stroke-width': '1.8', 'stroke-linecap': 'round', 'stroke-linejoin': 'round',
      });
      for (let i = 0; i < OPENAI_CHIT_ARMS.length; i++) {
        const a = OPENAI_CHIT_ARMS[i];
        addSvg(arms, 'path', { d: `M${a[0]} ${a[1]} L${a[2]} ${a[3]} C${a[4]} ${a[5]} ${a[6]} ${a[7]} ${a[8]} ${a[9]} L${a[10]} ${a[11]}` });
      }
    } else if (isExtra) {
      addSpecs(mark, N._graphProviders.chitSvgSpecs(provider));
    }
  }
  function populateModelBadge(host, badge, opts = {}) {
    if (!host) return { w: 0, h: 0 };
    gyroUnregisterSubtree(host);
    host._gyroCanvas = null;
    clearEl(host);
    host.classList?.remove('is-gyro');
    if (!badge || (!badge.fullLabel && !badge.text)) {
      host.removeAttribute('data-model-tone');
      host.removeAttribute('data-provider');
      showEl(host, false);
      return { w: 0, h: 0 };
    }
    const isDock = opts.variant === 'dock';
    const isSheet = opts.variant === 'sheet';
    const hideChit = Boolean(opts.hideChit || isSheet);
    const suppressHit = Boolean(opts.suppressHitRect || isDock || isSheet);
    const pfx = isDock ? 'dock-task-model-' : 'node-model-';
    const maxH = opts.maxHeight > 0 ? opts.maxHeight : 0;
    const useVec = Boolean(isDock || (maxH && maxH < 24));
    const provider = String(badge.provider || '').trim().toLowerCase();
    host.setAttribute('data-model-tone', badge.tone || '3p');
    if (provider) host.setAttribute('data-provider', provider);
    else host.removeAttribute('data-provider');
    showEl(host, true);
    if (!opts.suppressNativeTip) addTip(host, badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || ''));
    const elems = [];
    const add = (t, attrs, txt) => elems.push(svgEl(t, attrs, txt));
    const orbit = (r, sw, opacity) => add('circle', { class: `${pfx}orbit`, ...BADGE_ORBIT_BASE, r, 'stroke-width': sw, opacity });
    const dot = (cx, cy, r) => add('circle', { class: `${pfx}glyph`, cx, cy, r });
    const ell = (rx, ry, rot) => add('ellipse', {
      class: `${pfx}orbit`, ...BADGE_ORBIT_BASE, rx, ry, opacity: 0.72, transform: `rotate(${rot} 12 12)`,
    });
    const drawSym = (txt, x, y) => {
      if (!useVec) return add('text', { class: `${pfx}symbol`, x, y, 'text-anchor': 'middle' }, txt);
      vectorSymbolPaths(txt, x, y).forEach((it) => add('path', {
        class: `${pfx}orbit`, d: it.d, transform: `translate(${it.x.toFixed(2)},${it.y.toFixed(2)})`,
        fill: 'none', 'stroke-width': 1.65, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', style: VEC_STYLE,
      }));
    };
    let [rawW, rawH] = [24, 24];
    const isPhys = badge.pack === 'physics';
    const kind = (opts.pillMode || badge.kind === 'pill') ? 'pill' : badge.kind;
    const gyroBasePrio = typeof opts.gyroPriority === 'number' ? opts.gyroPriority : (isDock ? 5 : 10);
    const gyroInVis = opts.inViewport !== undefined ? Boolean(opts.inViewport) : !isDock;
    const hostHidden = isGyroHidden(host);
    const lowPower = isLowPowerMode();
    const wantOverlay = Boolean(opts.useSharedOverlay) && opts.allowGyro !== false && !hostHidden && !lowPower && isPhys && HAS_CANVAS;
    if (kind !== 'pill' && wantOverlay) {
      const wantSize = opts.size > 0 ? opts.size : 24;
      const foSize = (maxH && maxH < wantSize) ? maxH : wantSize;
      const gyroKey = (N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge)
        : ((badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : (badge.key || ''))) || 'ti';
      const seed = opts.seed || badge.seed || host.closest?.('[data-key]')?.getAttribute?.('data-key') || '';
      if (kind === 'celestial' || resolveGyroSpec(gyroKey).celestial) maybeLoadCelestialChunk(gyroKey);
      host.classList?.add('is-gyro');
      if (!suppressHit) {
        addSvg(host, 'rect', { class: 'node-model-hit', x: -4, y: 0, width: foSize + 4, height: foSize + 4, rx: 6, fill: 'transparent' });
      }
      return { w: foSize, h: foSize, rawW: foSize, rawH: foSize, scale: 1, overlayBadge: { elKey: gyroKey, size: foSize, seed, provider } };
    }
    const wantGyro = opts.allowGyro !== false && !hostHidden && !lowPower && isPhys && HAS_CANVAS
      && typeof document.createElement === 'function' && gyroCanAcquire(gyroBasePrio + (gyroInVis ? 500 : 0));
    let gyroRegistered = false;
    if (kind === 'pill') {
      const txt = badge.text || N.fmt?.compactModelTag?.(badge.fullLabel, N.state?.models) || 'model';
      rawW = Math.max(isDock ? 30 : 32, Math.min(isDock ? 58 : 62, Math.round(txt.length * 7.2 + (isDock ? 10 : 12))));
      rawH = isDock ? 17 : 18;
      add('rect', { class: `${pfx}bg`, width: rawW, height: rawH, rx: isDock ? 4 : 5 });
      add('text', { class: `${pfx}text`, x: rawW / 2, y: isDock ? 12.5 : 13, 'text-anchor': 'middle' }, txt);
    } else if (wantGyro) {
      const wantSize = opts.size > 0 ? opts.size : 24;
      const foSize = (maxH && maxH < wantSize) ? maxH : wantSize;
      const gyroKey = (N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge)
        : ((badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : (badge.key || ''))) || 'ti';
      const fo = svgEl('foreignObject', { class: 'gyro-fo', x: 0, y: 0, width: foSize, height: foSize });
      const cv = document.createElement('canvas');
      cv.className = 'gyro-atom-canvas';
      cv.setAttribute('data-gyro-el', gyroKey);
      cv.setAttribute('data-gyro-size', String(foSize));
      const seed = opts.seed || badge.seed || host.closest?.('[data-key]')?.getAttribute?.('data-key') || '';
      if (seed) cv.setAttribute('data-gyro-seed', seed);
      cv.style.width = `${foSize}px`;
      cv.style.height = `${foSize}px`;
      fo.appendChild(cv);
      gyroRegistered = registerGyroCanvas(cv, gyroKey, foSize, seed, {
        priority: gyroBasePrio,
        inViewport: gyroInVis,
        host,
        onEvict: opts.onGyroEvict || (() => {
          if (host.isConnected && host._gyroCanvas === null) {
            populateModelBadge(host, badge, { ...opts, allowGyro: false, onGyroEvict: null });
          }
        }),
      });
      if (gyroRegistered) {
        [rawW, rawH] = [foSize, foSize];
        host.classList?.add('is-gyro');
        host._gyroCanvas = cv;
        elems.push(fo);
      }
    }
    if (kind !== 'pill' && !gyroRegistered) {
    if (kind === 'pro-next') {
      if (isPhys) {
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
        add('line', { class: `${pfx}orbit`, x1: 7.0, y1: 3.3, x2: 17.0, y2: 20.7, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: 0.82 });
        ell(8.6, 2.6, -30);
        orbit(3.5, 1.0, 0.92);
        add('circle', { class: `${pfx}core`, cx: 12, cy: 12, r: 2.4, fill: '#04050a' });
      } else {
        add('polygon', { class: `${pfx}bg`, points: OCT_PTS });
        add('polygon', { class: `${pfx}sheen`, points: OCT_SHEEN, 'stroke-width': 0.75, opacity: 0.42 });
        add('path', { class: `${pfx}glyph`, d: novaPath(12, 12, 6.0, 0.27) });
      }
    } else if (kind === 'flash-next') {
      [rawW, rawH] = [isPhys ? 28 : 29, 22];
      const polyPts = isPhys ? '5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9' : '5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9';
      add('polygon', { class: `${pfx}bg`, points: polyPts });
      if (isPhys) {
        const isLite = badge.tone === 'lite';
        add('circle', { class: `${pfx}orbit`, cx: 14, cy: 11, r: isLite ? 6.4 : 7.2, 'stroke-width': isLite ? 0.75 : 0.85, 'stroke-dasharray': isLite ? 'none' : '2.4 2', opacity: isLite ? 0.56 : 0.68 });
        if (isLite) {
          add('path', { class: `${pfx}glyph`, d: boltPath(10.8, 5.8, 6.6, 10.4) });
          dot(18.6, 6.8, 1.15);
        } else {
          add('path', { class: `${pfx}glyph`, d: boltPath(9.6, 4.0, 9.0, 14.0) });
        }
      } else {
        [[5.0, 8.0, 9.4, 0.62], [3.8, 12.5, 8.4, 0.45]].forEach(([x1, y, x2, op]) => add('line', {
          class: `${pfx}orbit`, x1, y1: y, x2, y2: y, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: op,
        }));
        add('path', { class: `${pfx}glyph`, d: boltPath(10.6, 3.6, 10.2, 14.8) });
      }
    } else if (kind === 'cathedral') {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (!isPhys) add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 19.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      if (badge.key === 'octagram') {
        add('polygon', { class: `${pfx}glyph`, points: '12,3.4 14.3,9.7 20.6,12 14.3,14.3 12,20.6 9.7,14.3 3.4,12 9.7,9.7' });
        add('polygon', { class: `${pfx}orbit`, points: '6.0,6.0 12,8.4 18.0,6.0 15.6,12 18.0,18.0 12,15.6 6.0,18.0 8.4,12', fill: 'none', 'stroke-width': 1.0, opacity: 0.85 });
        dot(12, 12, 2.2);
      } else if (badge.key === 'opus') {
        orbit(8.0, 1.0, 0.88);
        orbit(4.9, 0.9, 0.78);
        add('path', { class: `${pfx}orbit`, d: 'M12,4.0 V20.0 M4.0,12 H20.0 M6.3,6.3 L17.7,17.7 M17.7,6.3 L6.3,17.7', 'stroke-width': 0.85, opacity: 0.78 });
        dot(12, 12, 2.3);
      } else if (badge.key === 'lancet') {
        add('path', { class: `${pfx}orbit`, d: 'M6.2,19.8 V11.4 Q6.2,5.6 12,3.2 Q17.8,5.6 17.8,11.4 V19.8 Z', fill: 'none', 'stroke-width': 1.1, opacity: 0.9 });
        add('path', { class: `${pfx}orbit`, d: 'M12,3.2 V19.8 M6.2,13.6 H17.8', 'stroke-width': 0.85, opacity: 0.75 });
        add('polygon', { class: `${pfx}glyph`, points: '12,11.0 14.2,13.6 12,16.2 9.8,13.6' });
        dot(12, 8.1, 1.85);
      } else if (badge.key === 'sonnet') {
        add('circle', { class: `${pfx}orbit`, cx: 12, cy: 8.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        add('circle', { class: `${pfx}orbit`, cx: 8.6, cy: 14.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        add('circle', { class: `${pfx}orbit`, cx: 15.4, cy: 14.1, r: 4.1, fill: 'none', 'stroke-width': 1.05, opacity: 0.88 });
        dot(12, 12.0, 2.2);
      } else {
        orbit(6.8, 1.05, 0.88);
        add('path', { class: `${pfx}orbit`, d: 'M5.4,11.6 Q12,9.2 18.6,12.0 M5.8,14.8 Q12,12.8 18.2,15.2', fill: 'none', 'stroke-width': 0.85, opacity: 0.78 });
        dot(14.2, 9.2, 1.65);
      }
    } else if (kind === 'celestial') {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (!isPhys) add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 19.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      if (badge.key === 'astra') {
        [[11.4, 13.0, 2.0], [6.2, 12.2, 1.3], [14.8, 16.0, 1.25], [15.4, 10.2, 1.3], [17.8, 12.6, 1.15], [17.4, 8.2, 0.95]]
          .forEach(([x, y, r]) => dot(x, y, r));
      } else if (badge.key === 'sol') {
        ell(9.2, 3.0, -20);
        dot(12, 12, 4.8);
        dot(19.0, 9.8, 1.25);
      } else if (badge.key === 'terra') {
        ell(9.2, 3.0, -25);
        dot(12, 12, 5.2);
        add('circle', { class: `${pfx}orbit`, cx: 12, cy: 12, r: 5.2, fill: 'none', 'stroke-width': 0.9, opacity: 0.85 });
        dot(18.6, 9.0, 1.5);
      } else {
        dot(18.4, 5.6, 1.6);
        add('path', { class: `${pfx}glyph`, d: 'M11.2,6.4 A6.2,6.2 0 1,1 11.2,18.8 A3.8,6.2 0 1,0 11.2,6.4 Z' });
        add('circle', { class: `${pfx}orbit`, cx: 11.2, cy: 12.6, r: 6.2, fill: 'none', 'stroke-width': 0.85, opacity: 0.55 });
      }
    } else if (kind === 'emblem') {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (!isPhys) add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 19.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      const specs = N._graphProviders?.tileSvgSpecs?.(badge.key, pfx, isPhys);
      if (Array.isArray(specs) && specs.length) {
        specs.forEach(([tag, attrs, txt]) => add(tag, attrs, txt));
      } else {
        drawSym(badge.symbol || '3P', 12, 16.5);
      }
    } else if (kind === '3p') {
      if (isPhys) {
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
        const specs = N._graphProviders?.tileSvgSpecs?.('3p', pfx, true);
        if (Array.isArray(specs) && specs.length) {
          specs.forEach(([tag, attrs, txt]) => add(tag, attrs, txt));
        } else {
          [-30, 60].forEach((a) => ell(8.8, 3.6, a));
          add('path', {
            class: `${pfx}orbit`, d: 'M12,7.6 V16.4 M8.2,9.8 L15.8,14.2 M15.8,9.8 L8.2,14.2',
            'stroke-width': 1.5, 'stroke-linecap': 'round', style: VEC_STYLE,
          });
        }
      } else {
        rawW = 26;
        add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
        add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
        add('path', {
          class: `${pfx}orbit`, d: 'M5.4,3.3 V7.5 M3.58,4.35 L7.22,6.45 M7.22,4.35 L3.58,6.45',
          'stroke-width': 0.95, 'stroke-linecap': 'round', opacity: 0.85,
        });
        drawSym(badge.symbol || '3P', 13.6, 17.8);
      }
    } else if (isPhys) {
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
      if (badge.key === 'h') {
        orbit(7.2, 1.0, 0.75);
        dot(12, 12, 2.6);
        dot(17.1, 6.9, 1.9);
      } else if (badge.key === 'ne' || badge.key === 'c') {
        const r2 = badge.key === 'ne' ? 8.2 : 8.1;
        orbit(4.8, 0.9, 0.65);
        orbit(r2, 0.9, 0.78);
        dot(12, 12, badge.key === 'ne' ? 2.1 : 2.2);
        [[12, 12 - r2], [12 + r2, 12], [12, 12 + r2], [12 - r2, 12]].forEach(([dx, dy]) => dot(dx, dy, 1.35));
      } else {
        [4.1, 6.5, 9.0].forEach((r, i) => orbit(r, 0.85, 0.6 + i * 0.1));
        dot(12, 12, 1.8);
      }
    } else {
      rawW = 26;
      add('rect', { class: `${pfx}bg`, x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
      add('rect', { class: `${pfx}sheen`, x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      const numPath = bitmapNumPath(badge.atomicNum, 3.3, 3.1, 0.8);
      if (numPath) add('path', { class: `${pfx}num`, d: numPath });
      drawSym(badge.symbol || 'E', 13.6, 17.8);
    }
    if (badge.isNext) {
      if (kind === 'flash-next') {
        const xr = isPhys ? 26.9 : 27.9;
        add('polygon', { class: `${pfx}next-fold`, points: `${(xr - 7.0).toFixed(1)},1.1 ${xr},1.1 ${(xr - 1.5).toFixed(1)},7.8`, fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: (xr - 7.0).toFixed(1), y1: 1.1, x2: (xr - 1.5).toFixed(1), y2: 7.8, stroke: '#fffbeb', 'stroke-width': 0.65 });
      } else if (kind === 'pro-next' && !isPhys) {
        add('polygon', { class: `${pfx}next-fold`, points: '14.2,1.1 17,1.1 22.9,7 22.9,9.8', fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: 14.2, y1: 1.1, x2: 22.9, y2: 9.8, stroke: '#fffbeb', 'stroke-width': 0.65 });
      } else {
        const xr = rawW - 0.6;
        add('path', { class: `${pfx}next-fold`, d: `M${(xr - 7.8).toFixed(1)},0.6 H${(xr - 5).toFixed(1)} A5,5 0 0,1 ${xr.toFixed(1)},5.6 V8.4 Z`, fill: 'var(--model-accent, #fbbf24)', 'data-next-fold': 'true' });
        add('line', { x1: (xr - 7.8).toFixed(1), y1: 0.6, x2: xr.toFixed(1), y2: 8.4, stroke: '#fffbeb', 'stroke-width': 0.6 });
        if (!useVec) add('path', { d: `M${(xr - 3.3).toFixed(1)},3.0 H${(xr - 1.3).toFixed(1)} M${(xr - 2.3).toFixed(1)},2.0 V4.0`, stroke: '#090c14', 'stroke-width': 0.85, 'stroke-linecap': 'round' });
      }
    }
    }
    let outW = rawW;
    let outH = rawH;
    let scale = 1;
    if (maxH && rawH > maxH) {
      scale = maxH / rawH;
      outW = Number((rawW * scale).toFixed(2));
      outH = maxH;
      const art = addSvg(host, 'g', { transform: `scale(${scale.toFixed(4)})` });
      elems.forEach((el) => art.appendChild(el));
    } else if (!isSheet && !host.classList?.contains('is-gyro') && kind !== 'pill' && opts.size > 28 && rawH > 0) {
      scale = opts.size / 28;
      outW = Number((rawW * scale).toFixed(2));
      outH = Number((rawH * scale).toFixed(2));
      const art = addSvg(host, 'g', { transform: `scale(${scale.toFixed(4)})` });
      elems.forEach((el) => art.appendChild(el));
    } else {
      elems.forEach((el) => host.appendChild(el));
    }
    if (kind !== 'pill' && provider && !hideChit) appendProviderChitSvg(host, outW, outH, provider, isDock);
    if (!suppressHit) {
      addSvg(host, 'rect', {
        class: 'node-model-hit', x: kind === 'pill' ? 0 : -4, y: 0,
        width: Number((outW + (kind === 'pill' ? 0 : 4)).toFixed(2)),
        height: Number((outH + (kind === 'pill' ? 0 : 4)).toFixed(2)),
        rx: 6, fill: 'transparent',
      });
    }
    return { w: outW, h: outH, rawW, rawH, scale };
  }


  /* ==================== LIVING ASCII FLOW-FIELD GRAPH GRID ==================== */
  const LA_THEME_ALIASES = {
    kr: 'krypton', krypton: 'krypton',
    h: 'hydrogen', hydrogen: 'hydrogen',
    he: 'helium', helium: 'helium',
    ne: 'neon', neon: 'neon',
    ti: 'titanium', titanium: 'titanium',
    ar: 'argon', argon: 'argon',
    off: 'off', static: 'off', none: 'off',
  };
  const LA_STORAGE_KEY = 'nectere.graphBgTheme';
  const LA_CHANNEL_NAME = 'nectere-graph-bg-theme';
  const LA_TEX_STORAGE_KEY = 'nectere.graphBgTexture';
  const LA_TEX_CHANNEL_NAME = 'nectere-graph-bg-texture';
  const LA_POOLS_STORAGE_KEY = 'nectere.graphStatePools';
  const LA_POOLS_CHANNEL_NAME = 'nectere-graph-state-pools';
  const LA_TEXTURE_ORDER = ['strokes', 'ascii', 'braille', 'hex', 'katakana', 'circuit', 'halftone', 'blocks', 'runes', 'topo'];
  const LA_TEXTURE_ALIASES = {
    strokes: 'strokes', stroke: 'strokes', wind: 'strokes', brush: 'strokes', default: 'strokes', flow: 'strokes',
    ascii: 'ascii', term: 'ascii', terminal: 'ascii',
    braille: 'braille', mist: 'braille', stipple: 'braille',
    hex: 'hex', binary: 'hex', hexbinary: 'hex',
    katakana: 'katakana', kana: 'katakana', cyber: 'katakana', cyberkatakana: 'katakana', matrix: 'katakana',
    circuit: 'circuit', pcb: 'circuit', traces: 'circuit', circuittraces: 'circuit', pcbtraces: 'circuit',
    halftone: 'halftone', dots: 'halftone', dotmatrix: 'halftone', dotsmatrix: 'halftone',
    blocks: 'blocks', quantum: 'blocks', quantumblocks: 'blocks', shade: 'blocks',
    runes: 'runes', constellation: 'runes', constellationrunes: 'runes',
    topo: 'topo', topographic: 'topo', contour: 'topo', contours: 'topo', topographiccontours: 'topo',
  };
  const cachedLivingAtlases = new Map();
  let initialGraphBgTexture = 'ascii';
  try {
    const savedTexInit = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
    if (savedTexInit) initialGraphBgTexture = normalizeGraphBgTexture(savedTexInit);
  } catch (_) {}

  function normalizeGraphBgTheme(raw) {
    const clean = String(raw || '').trim().toLowerCase();
    return LA_THEME_ALIASES[clean] || 'titanium';
  }

  function normalizeGraphBgTexture(raw) {
    const clean = String(raw || '').trim().toLowerCase().replace(/[\s_-]+/g, '');
    return LA_TEXTURE_ALIASES[clean] || 'ascii';
  }

  function normalizeGraphStatePools(raw) {
    if (typeof raw === 'boolean') return raw;
    if (raw === 0) return false;
    const clean = String(raw ?? '').trim().toLowerCase().slice(0, 16);
    const fn = root.__nectereFormatPolicy?.normalize_graph_state_pools;
    if (typeof fn === 'function') return Boolean(fn(clean));
    return clean !== 'false' && clean !== '0' && clean !== 'off' && clean !== 'no';
  }


  function computeWitnessSummary(pips, effectiveBucket, rawStatus) {
    const list = Array.isArray(pips) ? pips : [];
    const tot = list.length;
    let ok = 0;
    let dissent = 0;
    for (let i = 0; i < tot; i += 1) {
      const st = list[i]?.state;
      if (st === 'approve') ok += 1;
      else if (st === 'dissent') dissent += 1;
    }
    const inReview = Boolean(
      tot > 0 && dissent === 0 && effectiveBucket !== 'ok' && effectiveBucket !== 'pending'
      && (ok > 0 || effectiveBucket === 'waiting' || rawStatus === 'reported' || rawStatus === 'reviewed')
    );
    return { tot, ok, dissent, inReview };
  }

  function resolveNodeVisualState(node) {
    const rawStatus = String(node?.status || '').trim().toLowerCase();
    const isGhost = node?.shape !== 'cluster' && (isGhostBucket(node?.bucket) || isGhostBucket(rawStatus));
    const isHold = node?.shape !== 'cluster' && (node?.bucket === 'waiting_hold' || rawStatus === 'waiting_hold');
    const effectiveBucket = isHold ? 'waiting_hold' : (node?.bucket || '');
    const witSummary = computeWitnessSummary(node?.witnessPips, effectiveBucket, rawStatus);
    const isReviewState = !isGhost && (effectiveBucket === 'review' || witSummary.inReview || (effectiveBucket === 'waiting' && (rawStatus === 'reported' || rawStatus === 'reviewed')));
    const isInputState = !isGhost && (effectiveBucket === 'needs_input' || effectiveBucket === 'input' || Boolean(node?.needsInput) || (effectiveBucket === 'blocked' && (node?.activityText === 'Needs input' || node?.activityText === 'Needs approval' || rawStatus === 'waiting_input')));
    const isRecoveringState = !isGhost && (effectiveBucket === 'recovering' || effectiveBucket === 'recover' || Boolean(node?.isRecovering));
    const visualState = isRecoveringState ? 'recovering' : isInputState ? 'needs_input' : isReviewState ? 'review' : '';
    const colorKey = visualState || effectiveBucket;
    return { rawStatus, isGhost, isHold, effectiveBucket, witSummary, visualState, colorKey };
  }

  const G = (N._graphInternals = {
    isGhostBucket, computeWitnessSummary, resolveNodeVisualState, setAttrs, svgEl, RECOVERY_STATUS_RANK, clearEl, addSvg, addTip, addSpecs,
    showEl, glyphIdForNode, isHotBucket, tx, mkPill, rgbA, getGyroCtxGrad, fillScaledGyroRadial,
    populateGlyphHost, HAS_CANVAS, isLightMode, prefersReducedMotion, isLowPowerMode, setLowPowerMode, getPlasmaBrightnessFactor,
    GYRO_MAX_ACTIVE, gyroPrune, gyroSchedule, gyroUnregisterSubtree, isGyroHidden, isPlanDetailOpen, ensureDetailObserver,
    isUiPaused, visibilityApi, subscribeDetail, populateModelBadge, drawProviderChitCanvas,
    LA_THEME_ALIASES,
    LA_STORAGE_KEY, LA_CHANNEL_NAME, LA_TEX_STORAGE_KEY, LA_TEX_CHANNEL_NAME, LA_POOLS_STORAGE_KEY, LA_POOLS_CHANNEL_NAME, LA_TEXTURE_ORDER,
    LA_TEXTURE_ALIASES, cachedLivingAtlases, normalizeGraphBgTheme, normalizeGraphBgTexture, normalizeGraphStatePools,
    currentGraphBgTexture: initialGraphBgTexture,
  });
})(window);
