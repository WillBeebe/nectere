(function (root) {
  'use strict';

  // Fari HTML dashboard-v1. Only the generated public plan supplies instructions.
  // This host never parses HTML or interprets application data as code.
  const N = (root.__nectere = root.__nectere || {});
  const prepared = new WeakSet();
  const own = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
  const plain = x => x && typeof x === 'object' &&
    (Object.getPrototypeOf(x) === Object.prototype || Object.getPrototypeOf(x) === null);
  const identifier = x => typeof x === 'string' && /^[a-zA-Z_][a-zA-Z_0-9]*$/.test(x) &&
    !['constructor', 'prototype', '__proto__'].includes(x);
  const token = x => typeof x === 'string' && x.length <= 256 && /^[a-zA-Z_][a-zA-Z_0-9-]*$/.test(x);
  const integer = Number.isSafeInteger;
  const bool = ['bool'];
  const attributes = {
    progress: ['class', 'aria-label', 'value', 'max'],
    div: ['role', 'class', 'aria-label'],
    button: ['type', 'class', 'aria-label', 'title', 'aria-pressed', 'disabled'],
    span: ['role', 'class', 'aria-label', 'title'],
  };
  function check(ok, reason = 'plan') {
    if (!ok) throw new Error('Fari surface: ' + reason);
  }
  function fields(o, expected) {
    return plain(o) && Object.keys(o).length === expected.length && expected.every(k => own(o, k));
  }
  function bytes(s, escaped = false) {
    let size = 0;
    for (const ch of s) {
      const n = ch.codePointAt(0);
      check(n !== 0 && n !== 13 && (n < 0xd800 || n > 0xdfff), 'unicode');
      size += escaped && '&<>"\''.includes(ch) ? 6 : n < 128 ? 1 : n < 2048 ? 2 : n < 65536 ? 3 : 4;
    }
    return size;
  }

  // Resolve the closed, acyclic schema once. Choice payload fields are accessible
  // only in the arm that binds them. Validate and copy every submitted snapshot.
  function schema(types) {
    const named = new Map([['Bool', bool]]);
    const visiting = new Set();
    function record(obj) {
      check(plain(obj) && Object.keys(obj).every(identifier));
      return Object.fromEntries(Object.entries(obj).map(([k, v]) => [k, resolve(v)]));
    }
    function resolve(t) {
      if (typeof t === 'string') {
        if (named.has(t)) return named.get(t);
        check(own(types, t) && !visiting.has(t));
        visiting.add(t);
        named.set(t, resolve(types[t]));
        visiting.delete(t);
        return named.get(t);
      }
      check(Array.isArray(t));
      const [kind, a, b] = t;
      switch (kind) {
        case 'record':
          check(t.length === 2);
          return [kind, record(a)];
        case 'choice':
          check(t.length === 2 && plain(a) && Object.keys(a).length);
          return [kind, Object.fromEntries(Object.entries(a).map(([tag, props]) => {
            check(identifier(tag) && plain(props) && !own(props, 'tag'));
            return [tag, record(props)];
          }))];
        case 'window':
          check(t.length === 3 && integer(b) && b >= 0 && b <= 64);
          return [kind, resolve(a), b];
        case 'enum':
          check(t.length > 1 && t.slice(1).every(identifier) && new Set(t.slice(1)).size === t.length - 1);
          return [kind, t.slice(1)];
        case 'utf8': case 'ascii': case 'range':
          check(t.length === 3 && integer(a) && integer(b) && a <= b);
          if (kind !== 'range') check(a >= 0 && b <= 256);
          return t;
        default: throw new Error('Fari surface: type');
      }
    }
    check(plain(types) && !own(types, 'Bool') && Object.keys(types).every(identifier));
    Object.keys(types).forEach(resolve);
    return named;
  }

  function validate(type, value, budget) {
    const [kind, a, b] = type;
    check(--budget.left >= 0, 'model size');
    switch (kind) {
      case 'bool': check(typeof value === 'boolean', 'boolean'); break;
      case 'range': check(integer(value) && value >= a && value <= b, 'range'); break;
      case 'enum': check(a.includes(value), 'enum'); break;
      case 'ascii': case 'utf8': {
        check(typeof value === 'string' && value.length <= b, 'string');
        const size = bytes(value);
        check(size >= a && size <= b && (kind === 'utf8' || size === value.length), 'string');
        break;
      }
      case 'window':
        check(Array.isArray(value) && value.length <= b, 'window');
        return Array.from(value, item => validate(a, item, budget));
      case 'record': case 'choice': {
        const choice = kind === 'choice';
        if (choice) check(plain(value) && own(value, 'tag') && typeof value.tag === 'string' && own(a, value.tag), 'choice');
        const props = choice ? a[value.tag] : a;
        const keys = Object.keys(props);
        check(fields(value, choice ? ['tag', ...keys] : keys), 'fields');
        const out = choice ? {tag: value.tag} : {};
        for (const k of keys) out[k] = validate(props[k], value[k], budget);
        return out;
      }
      default: throw new Error('Fari surface: type');
    }
    return value;
  }

  function path(scope, name) {
    check(typeof name === 'string');
    const parts = name.split('.');
    check(parts.every(identifier));
    let type = scope.get(parts[0]), prefix = parts[0];
    check(type);
    for (const k of parts.slice(1)) {
      type = scope.get(prefix) || type;
      check(type[0] === 'record' && own(type[1], k));
      type = type[1][k];
      prefix += '.' + k;
    }
    return {type, read: env => parts.reduce((v, key) => v[key], env)};
  }

  // The v2 update language has no reference to a mount, store or host API.
  // The caller owns the state. Validate the complete transition table before
  // returning a projection or attaching any listeners.
  function machineTags(choice) {
    check(choice?.[0] === 'choice', 'machine choice');
    for (const [tag, props] of Object.entries(choice[1])) {
      check(Object.keys(props).length + 1 <= 256, 'machine values');
      let size = 11 + tag.length;
      for (const [field, [kind, a, b]] of Object.entries(props)) {
        size += field.length + 4;
        switch (kind) {
          case 'bool': size += 5; break;
          case 'range': check(a >= 0, 'machine range'); size += String(b).length; break;
          case 'ascii': case 'utf8': size += 2 + 6 * b; break;
          case 'enum': size += 11 + Math.max(...a.map(v => v.length)); break;
          default: throw new Error('Fari surface: machine scalar');
        }
      }
      check(size <= 32768, 'machine size');
    }
    return Object.keys(choice[1]);
  }

  function compileMachine(spec, types, eventType) {
    check(fields(spec, ['state', 'update', 'initial', 'cases']) && identifier(spec.state) && identifier(spec.update));
    const stateType = types.get(spec.state);
    const states = machineTags(stateType), events = machineTags(eventType);
    check(stateType !== eventType && states.length * events.length <= 256, 'machine pairs');
    check(fields(spec.initial, ['tag']) && fields(spec.cases, states), 'machine states');
    const initial = validate(stateType, spec.initial, {left: 256});

    function operand(scope, expr) {
      check(Array.isArray(expr) && expr.length === 2 && expr[0] === 'get' &&
        typeof expr[1] === 'string' && expr[1].split('.').length === 2, 'machine operand');
      return path(scope, expr[1]);
    }
    function sameType(left, right) {
      // Named enum schemas have identity, even with identical spellings.
      check(left === right || (left[0] !== 'enum' && left[0] === right[0] &&
        left[1] === right[1] && left[2] === right[2]), 'machine field type');
    }
    function branch(scope, expr, depth) {
      check(Array.isArray(expr), 'machine branch');
      const [op, a, b, yes, no] = expr;
      if (op === 'state' && expr.length === 1) return env => env.state;
      if (op === 'ifEq') {
        check(expr.length === 5 && depth < 8, 'machine conditional');
        const left = operand(scope, a), right = operand(scope, b);
        sameType(left.type, right.type);
        const onEqual = branch(scope, yes, depth + 1);
        const otherwise = branch(scope, no, depth + 1);
        return env => left.read(env) === right.read(env) ? onEqual(env) : otherwise(env);
      }
      check(op === 'make' && expr.length === 3 && identifier(a) && own(stateType[1], a), 'machine constructor');
      const props = stateType[1][a];
      check(fields(b, Object.keys(props)), 'machine fields');
      const getters = Object.entries(b).map(([name, value]) => {
        const field = operand(scope, value);
        sameType(field.type, props[name]);
        return [name, field.read];
      });
      return env => {
        const next = {tag: a};
        for (const [name, get] of getters) next[name] = get(env);
        return next;
      };
    }

    const cases = new Map();
    for (const state of states) {
      const row = spec.cases[state];
      check(fields(row, events), 'machine events');
      const transitions = new Map();
      for (const event of events) {
        const scope = new Map([['state', ['record', stateType[1][state]]], ['event', ['record', eventType[1][event]]]]);
        transitions.set(event, branch(scope, row[event], 0));
      }
      cases.set(state, transitions);
    }
    return Object.freeze({
      initial: () => ({...initial}),
      acceptsEvent: tag => typeof tag === 'string' && own(eventType[1], tag),
      validateState: state => validate(stateType, state, {left: 256}),
      update(previous, action) {
        const state = validate(stateType, previous, {left: 256});
        const event = validate(eventType, action, {left: 256});
        return cases.get(state.tag).get(event.tag)({state, event});
      },
    });
  }

  function program(raw, entry) {
    const encoded = JSON.stringify(raw);
    check(encoded && encoded.length <= 32768 && bytes(encoded) <= 32768, 'plan size');
    const plan = JSON.parse(encoded);
    const v2 = plan?.abi === 'fari.html/2';
    const keys = ['abi','profile','entry','input','intent','types','tables','body'];
    if (v2) keys.push('machine');
    check(fields(plan, keys));
    check((v2 || plan.abi === 'fari.html/1') && plan.profile === 'dashboard-v1' && identifier(plan.entry));
    check(entry === undefined || entry === plan.entry, 'entry');
    const types = schema(plan.types);
    const input = types.get(plan.input), intent = types.get(plan.intent);
    check(input?.[0] === 'record' && intent?.[0] === 'choice' && plain(plan.tables));
    const machine = v2 ? compileMachine(plan.machine, types, intent) : null;
    for (const [name, table] of Object.entries(plan.tables)) {
      check(identifier(name) && plain(table) && Object.keys(table).every(identifier) && Object.values(table).every(token));
    }

    function scalar(scope, expr, allowed) {
      if (Array.isArray(expr)) {
        check(expr.length === 2 && expr[0] === 'get');
        const {type, read} = path(scope, expr[1]);
        check(allowed.includes(type[0]) || (type[0] === 'ascii' && allowed.includes('utf8')));
        return read;
      }
      if (typeof expr === 'string') {
        const size = bytes(expr);
        check(size <= 256 && (allowed.includes('utf8') || (allowed.includes('ascii') && expr.length === size)));
      } else {
        check((integer(expr) && allowed.includes('range')) || (typeof expr === 'boolean' && allowed.includes('bool')));
      }
      return () => expr;
    }
    function classToken(scope, expr) {
      if (token(expr)) return () => expr;
      check(Array.isArray(expr) && expr.length === 3);
      const [op, a, b] = expr;
      if (op === 'flag') {
        const flag = path(scope, a);
        check(flag.type === bool && token(b));
        return env => flag.read(env) ? b : '';
      }
      const key = path(scope, b);
      check(op === 'lookup' && key.type[0] === 'enum' && identifier(a) &&
        own(plan.tables, a) && fields(plan.tables[a], key.type[1]));
      return env => plan.tables[a][key.read(env)];
    }
    function attr(scope, name, expr) {
      if (name === 'class') {
        const list = Array.isArray(expr) && expr[0] === 'classes' ? expr.slice(1) : [expr];
        check(list.length > 0);
        const tokens = list.map(x => classToken(scope, x));
        return env => tokens.map(get => get(env)).filter(Boolean).join(' ');
      }
      if (name === 'aria-pressed' || name === 'disabled') return scalar(scope, expr, ['bool']);
      if (name === 'value' || name === 'max') return scalar(scope, expr, ['range']);
      return scalar(scope, expr, ['ascii','utf8']);
    }
    function activation(scope, expr) {
      check(Array.isArray(expr) && expr.length === 2);
      const [tag, values] = expr;
      check(identifier(tag) && own(intent[1], tag) && fields(values, Object.keys(intent[1][tag])));
      const getters = Object.entries(values).map(([k, v]) => {
        const type = intent[1][tag][k];
        if (type[0] === 'enum') {
          check(v2 && Array.isArray(v) && v.length === 2 && v[0] === 'get', 'enum argument');
          const ref = path(scope, v[1]);
          check(ref.type === type, 'enum argument');
          return [k, ref.read];
        }
        // A hidden or disabled button must also produce a valid event for
        // every input in the declared domain, including its boundary values.
        if (v2 && Array.isArray(v)) {
          check(v.length === 2 && v[0] === 'get', 'event argument');
          const ref = path(scope, v[1]);
          const [kind, low, high] = ref.type;
          check(kind === type[0] || (kind === 'ascii' && type[0] === 'utf8'), 'event argument');
          if (kind !== 'bool') check(low >= type[1] && high <= type[2], 'event bounds');
          return [k, ref.read];
        }
        if (v2) validate(type, v, {left: 1});
        return [k, scalar(scope, v, [type[0]])];
      });
      return env => {
        const result = {tag};
        for (const [k, get] of getters) result[k] = get(env);
        return validate(intent, result, {left: 256});
      };
    }

    // Compile every arm, even ones not taken by this model. Node IDs are
    // lexical, except the root of an iteration which uses the declared key.
    let ordinal = 0, loops = 0;
    function block(list, scope, depth, parent) {
      check(Array.isArray(list) && depth <= 8);
      const emitters = list.map(node => {
        check(Array.isArray(node));
        const [op, x, y, z, w] = node;
        const id = op === 'el' ? '@' + ordinal++ : '#text';
        if (op === 'text') {
          check(node.length === 2 && (parent === 'span' || parent === 'button'));
          const text = scalar(scope, x, ['ascii','utf8']);
          return (env, f, out) => {
            const value = text(env);
            f.size += bytes(value, true);
            out.push({id, tag:'#text', value});
          };
        }
        check(parent === 'div' || !parent);
        if (op === 'when' || op === 'nonempty') {
          const condition = path(scope, x);
          check(node.length === 3 && condition.type[0] === (op === 'when' ? 'bool' : 'window'));
          const branch = block(y, scope, depth + 1, parent);
          return (env, f, out, key) => {
            const v = condition.read(env);
            if (op === 'when' ? v : v.length) branch(env, f, out, key);
          };
        }
        if (op === 'match') {
          const target = path(scope, x);
          const [kind, arms] = target.type;
          check(node.length === 3 && kind === 'choice' && fields(y, Object.keys(arms)));
          const branches = new Map();
          for (const tag of Object.keys(arms).sort()) {
            const props = arms[tag];
            branches.set(tag, block(y[tag], new Map(scope).set(x, ['record', props]), depth + 1, parent));
          }
          return (env, f, out, key) => branches.get(target.read(env).tag)(env, f, out, key);
        }
        if (op === 'each') {
          const items = path(scope, x);
          check(node.length === 5 && ++loops === 1 && items.type[0] === 'window' && identifier(y) && !scope.has(y));
          const child = new Map(scope).set(y, items.type[1]);
          const key = path(child, z);
          check(z.startsWith(y + '.') && key.type[0] === 'ascii');
          const body = block(w, child, depth + 1, parent);
          const rootWindow = x.startsWith('m.') && !x.includes('.', 2) ? x.slice(2) : null;
          return (env, f, out) => {
            const rows = items.read(env);
            if (!rows.length) return;
            const seen = new Set();
            // Depend on the entire surrounding model, except the window itself.
            // This is deliberately conservative for parent and root references.
            const context = f.rows && (f.context ??= rootWindow
              ? JSON.stringify({...env.m, [rootWindow]: null})
              : JSON.stringify(env.m, (_, value) => value === rows ? null : value));
            const rebind = (node, state) => {
              let next = node;
              if (node.binding) {
                const slot = f.bindings.length;
                check(slot < 64 && !f.keys.has(node.binding.key), 'bindings');
                f.keys.add(node.binding.key);
                if (node.binding.slot === slot) {
                  f.bindings.push(node.binding);
                } else {
                  const binding = {slot, key: node.binding.key, intent: node.binding.intent};
                  const nextSlot = String(slot);
                  state.delta += nextSlot.length - node.attrs['data-fari-slot'].length;
                  f.bindings.push(binding);
                  next = {id: node.id, tag: node.tag, attrs: {...node.attrs, 'data-fari-slot': nextSlot},
                    children: node.children, binding};
                }
              }
              if (node.children?.length) {
                let kids = null;
                for (let i = 0; i < node.children.length; i++) {
                  const c = node.children[i];
                  const rc = rebind(c, state);
                  if (rc !== c) {
                    if (!kids) kids = node.children.slice();
                    kids[i] = rc;
                  }
                }
                if (kids) {
                  next = next === node
                    ? {id: node.id, tag: node.tag, attrs: node.attrs, children: kids}
                    : {...next, children: kids};
                }
              }
              return next;
            };
            for (const item of rows) {
              const local = {...env, [y]: item};
              const k = key.read(local);
              check(k.length > 0 && k.length <= 96 && k[0] !== '@' && !seen.has(k), 'key');
              seen.add(k);
              const fingerprint = f.rows && JSON.stringify(item);
              const startSlot = f.bindings.length;
              const previous = f.previous?.get(k);
              if (previous && previous.context === context && previous.fingerprint === fingerprint) {
                // Only the immediately preceding committed frame is retained.
                // Rows belong to this mount, so reuse its node and bindings
                // directly, cloning only the binding path when a slot shifts.
                let row = previous.row;
                let rowSize = previous.size;
                let cached = previous;
                if (previous.hasBinding) {
                  if (previous.slot === startSlot) {
                    const restore = node => {
                      if (node.binding) {
                        check(f.bindings.length < 64 && !f.keys.has(node.binding.key), 'bindings');
                        f.keys.add(node.binding.key);
                        f.bindings.push(node.binding);
                      }
                      if (node.children) for (const c of node.children) restore(c);
                    };
                    restore(row);
                  } else {
                    const state = {delta: 0};
                    row = rebind(row, state);
                    rowSize += state.delta;
                    if (row !== previous.row) {
                      cached = {context, fingerprint, slot: startSlot, row,
                        size: rowSize, elements: previous.elements, hasBinding: true};
                    }
                  }
                }
                f.elements += previous.elements;
                f.size += rowSize;
                check(f.elements <= 80, 'elements');
                check(f.size <= 262144, 'output size');
                out.push(row);
                f.rows.set(k, cached);
                continue;
              }
              const start = out.length;
              const size = f.size, elements = f.elements;
              body(local, f, out, k);
              check(out.length === start + 1, 'iteration');
              out[start].id = k;
              if (f.rows) f.rows.set(k, {context, fingerprint, slot: startSlot, row: out[start],
                size: f.size - size, elements: f.elements - elements, hasBinding: f.bindings.length > startSlot});
            }
          };
        }
        check(op === 'el' && plain(y) && Array.isArray(z));
        check(typeof x === 'string' && own(attributes, x) && Object.keys(y).every(k => attributes[x].includes(k)));
        check(node.length === (x === 'button' ? 5 : 4));
        if (x === 'button') check(y.type === 'button' && z.length <= 1);
        if (x === 'div') check(y.role === 'group');
        if (x === 'progress') check(!z.length && own(y, 'value') && integer(y.max) && y.max > 0);
        if (x === 'span') check(y.role === 'img' ? !z.length : Object.keys(y).every(k => k === 'class') && z.length === 1);
        if (x !== 'span' || y.role === 'img') check(own(y, 'aria-label'));
        const props = attributes[x].filter(k => own(y, k)).map(k => [k, attr(scope, k, y[k])]);
        const children = z.length && block(z, scope, depth + 1, x);
        const action = x === 'button' && activation(scope, w);
        return (env, f, out, key) => {
          check(++f.elements <= 80, 'elements');
          const attrs = {};
          for (const [k, get] of props) {
            const v = get(env);
            if (k === 'disabled' && !v) continue;
            // Match Go strings.TrimSpace, including U+0085 and excluding U+FEFF.
            if (k === 'aria-label') check(/[^\p{White_Space}]/u.test(v), 'label');
            attrs[k] = k === 'disabled' ? '' : String(v);
          }
          if (x === 'progress') check(+attrs.value >= 0 && +attrs.value <= +attrs.max, 'progress');
          const el = {id, tag:x, attrs, children:[]};
          if (action && !own(attrs, 'disabled')) {
            const slot = f.bindings.length;
            const name = key || id;
            check(slot < 64 && !f.keys.has(name), 'bindings');
            f.keys.add(name);
            el.binding = {slot, key:name, intent:action(env)};
            f.bindings.push(el.binding);
            attrs['data-fari-slot'] = String(slot);
          }
          f.size += 2 * x.length + 5;
          for (const [k, v] of Object.entries(attrs)) f.size += 4 + k.length + bytes(v, true);
          check(f.size <= 262144, 'output size');
          if (children) children(env, f, el.children, key);
          out.push(el);
        };
      });
      return (env, f, out, key) => {
        for (const emit of emitters) emit(env, f, out, key);
      };
    }
    const make = block(plan.body, new Map([['m', input]]), 1, '');
    function prepare(model) {
      if (prepared.has(model)) return model;
      const m = validate(input, model, {left: 8192});
      const signature = JSON.stringify(m);
      check(bytes(signature) <= 262144, 'model size');
      const snap = {m, signature};
      prepared.add(snap);
      return snap;
    }
    function render({m}, previous) {
      const f = {size:0, elements:0, keys:new Set(), bindings:[], nodes:[], previous,
        rows:previous ? new Map() : null, context:undefined};
      make({m}, f, f.nodes);
      check(f.size <= 262144 && bytes(JSON.stringify(f.bindings)) <= 98304, 'output size');
      return {nodes: f.nodes, bindings: f.bindings, rows:f.rows};
    }
    return {prepare, render, machine};
  }

  function compile(raw, entry) {
    const compiled = program(raw, entry);
    const {prepare, render, machine} = compiled;
    const project = model => {
      const {nodes, bindings} = render(prepare(model));
      return {nodes, bindings};
    };
    project.validate = (model, knownSignature) => {
      const snap = prepare(model);
      if (snap.signature !== knownSignature) render(snap);
      return snap;
    };
    project.machine = machine;
    project.mount = (host, options = {}) => mountProgram(host, compiled, options);
    return project;
  }

  function machine(raw, entry) {
    const compiled = program(raw, entry);
    check(compiled.machine, 'missing machine');
    return compiled.machine;
  }

  function bindSubtree(node, bindings) {
    if (node.binding) bindings.set(node.el, node.binding);
    if (node.children) for (const child of node.children) bindSubtree(child, bindings);
  }

  // Reconcile within each parent. Never derive a command from DOM attributes:
  // event slots in the markup are only a consistency check for the current frame.
  function update(parent, prev, next, bindings) {
    const byID = new Map(prev.map(n => [n.id, n]));
    for (let i = 0; i < next.length; i++) {
      const n = next[i];
      const prior = byID.get(n.id);
      const old = prior?.tag === n.tag ? prior : null;
      if (old) byID.delete(n.id);
      if (old === n) {
        bindSubtree(n, bindings);
      } else if (n.tag === '#text') {
        n.el = old?.el || document.createTextNode(n.value);
        if (old && old.value !== n.value) n.el.nodeValue = n.value;
      } else {
        n.el = old?.el || document.createElement(n.tag);
        if (old) {
          for (const name of Object.keys(old.attrs)) if (!own(n.attrs, name)) n.el.removeAttribute(name);
        }
        for (const [name, v] of Object.entries(n.attrs)) {
          if (old?.attrs[name] !== v) n.el.setAttribute(name, v);
        }
        if (n.binding) bindings.set(n.el, n.binding);
        update(n.el, old?.children || [], n.children, bindings);
      }
      const at = parent.childNodes[i] || null;
      if (at !== n.el) parent.insertBefore(n.el, at);
    }
    for (const n of byID.values()) parent.removeChild(n.el);
  }

  function mount(host, plan, options = {}) {
    return mountProgram(host, program(plan, options.entry), options);
  }

  function mountProgram(host, {prepare, render, machine}, options) {
    let displayed = [], bindings = new Map();
    let revision = 0, pending = null, scheduled = null;
    let active = true, visible = true, committing = false;
    let signature = null, press = null, rows = new Map();
    // A node can survive an action change. A gesture that began on the old
    // action must never complete on a different one, even with the same key.
    function begin(event) {
      if (event.type === 'keydown' && event.key !== ' ' && event.key !== 'Enter') return;
      const button = event.target.closest?.('button');
      const b = bindings.get(button);
      press = b && active && visible && !pending && !committing ?
        {button, intent: JSON.stringify(b.intent)} : false;
    }
    function cancelPress() { press = null; }
    function activate(event) {
      const started = press;
      press = null;
      if (!active || !visible || pending || committing) return;
      const button = event.target.closest?.('button');
      if (started !== null && started.button !== button) return;
      const b = bindings.get(button);
      if (!b || !host.contains(button) || button.disabled ||
          button.getAttribute('data-fari-slot') !== String(b.slot)) return;
      options.onIntent?.({...b.intent}, {key: b.key, slot: b.slot, revision});
    }
    function cancel() {
      if (scheduled) root.cancelAnimationFrame?.(scheduled.id);
      scheduled = null;
    }
    function detach() {
      if (!active) return;
      active = false;
      cancel();
      for (const [type, fn] of listeners) host.removeEventListener(type, fn);
      host.replaceChildren();
      displayed = [];
      bindings.clear();
      rows.clear();
      pending = null;
      press = signature = null;
    }
    function fail(error) {
      if (!active) return;
      detach();
      options.onError?.(error);
    }
    function commit(frame) {
      const focused = document.activeElement;
      const focus = bindings.get(focused);
      const next = new Map();
      update(host, displayed, frame.nodes, next);
      displayed = frame.nodes;
      bindings = next;
      if (press && press.intent !== JSON.stringify(next.get(press.button)?.intent)) press = false;
      revision++;
      if (focus) {
        const actions = Array.from(bindings.keys());
        const dest = actions.find(el => bindings.get(el).key === focus.key) ||
          actions[Math.min(focus.slot, actions.length - 1)] || options.focusFallback;
        if (dest && dest !== document.activeElement) dest.focus({preventScroll:true});
      }
    }
    function schedule() {
      if (!active || !visible || !pending || scheduled) return;
      const ticket = scheduled = {};
      ticket.id = root.requestAnimationFrame(() => {
        if (!active || !visible || ticket !== scheduled) return;
        scheduled = null;
        const snapshot = pending;
        pending = null;
        committing = true;
        try {
          const frame = render(snapshot, rows);
          commit(frame);
          rows = frame.rows;
          signature = snapshot.signature;
        } catch (error) { fail(error); }
        finally { committing = false; }
      });
    }
    function stage(model) {
      if (!active) return false;
      try {
        const snapshot = prepare(model);
        if (snapshot.signature === signature) {
          cancel();
          pending = null;
          revision++;
          return true;
        }
        pending = snapshot;
        schedule();
      } catch (error) { fail(error); }
      return active;
    }
    function setVisible(v) {
      if (!active) return;
      visible = Boolean(v);
      if (visible) schedule();
      else {
        if (press) press = false;
        cancel();
      }
    }
    const listeners = [['pointerdown', begin], ['keydown', begin], ['pointercancel', cancelPress], ['click', activate]];
    host.replaceChildren();
    for (const [type, fn] of listeners) host.addEventListener(type, fn);
    return {stage, setVisible, detach, machine};
  }

  N.fariSurface = Object.freeze({mount, compile, machine, project: (plan, model) => compile(plan)(model)});
})(window);
