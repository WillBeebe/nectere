(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const plain = x => x && typeof x === 'object' &&
    (Object.getPrototypeOf(x) === Object.prototype || Object.getPrototypeOf(x) === null);
  const fail = message => { throw new Error('Fari application: ' + message); };

  function mount(host, raw, options = {}) {
    const project = N.fariSurface.compile(raw, options.entry), machine = project.machine;
    if (!machine) fail('missing machine');
    if (typeof options.read !== 'function' || typeof options.commit !== 'function') fail('adapter');
    const effects = options.effects || {};
    if (!plain(effects)) fail('effects');
    for (const key of Reflect.ownKeys(effects)) {
      if (!machine.acceptsEvent(key) || typeof effects[key] !== 'function') fail('effect handler');
    }
    const handlers = Object.assign(Object.create(null), effects);
    let active = true, stagedScope, observedScope, controller = null, running = false, pending = null, surface;
    const report = error => { if (active && options.onError) options.onError(error); };
    function snapshot() {
      const data = options.read();
      if (!data || typeof data.scope !== 'string') fail('scope');
      changeScope(data.scope);
      machine.validateState(data.state);
      project(data.model);
      return data;
    }
    function changeScope(scope) {
      if (scope === observedScope) return;
      observedScope = scope;
      stagedScope = undefined;
      pending = null;
      if (controller) controller.abort();
      controller = new AbortController();
    }
    function refresh(retry = true) {
      if (!active) return false;
      try {
        const data = snapshot();
        if (!surface.stage(data.model)) return false;
        stagedScope = data.scope;
        if (retry) pump();
        return true;
      } catch (error) { report(error); return false; }
    }
    function current(job) {
      if (!active || job.signal.aborted || observedScope !== job.scope) return false;
      try {
        const data = options.read();
        if (!data || typeof data.scope !== 'string') fail('scope');
        changeScope(data.scope);
        return observedScope === job.scope && !job.signal.aborted;
      } catch (error) { report(error); return false; }
    }
    function pump() {
      if (!active || running || !pending) return;
      const job = pending;
      if (!current(job) || !active || pending !== job) return;
      pending = null;
      running = true;
      let result;
      try { result = job.handler(job.next, job.intent, {signal:job.signal, scope:job.scope}); }
      catch (error) { result = Promise.reject(error); }
      Promise.resolve(result).then(() => {}, error => {
        if (current(job)) report(error);
      }).then(() => { running = false; pump(); });
    }
    function intent(action) {
      if (!active) return;
      try {
        const data = snapshot();
        if (data.scope !== stagedScope) { refresh(); return; }
        const next = machine.update(data.state, action);
        options.commit(next, action);
        if (!active) return;
        refresh(false);
        if (!active || observedScope !== data.scope || controller.signal.aborted) return;
        const handler = handlers[action.tag];
        if (handler) {
          pending = {handler, next, intent:action, scope:data.scope, signal:controller.signal};
          pump();
        }
      } catch (error) { report(error); }
    }
    // Preflight before mounting, so a broken initial adapter cannot erase the host.
    const initial = snapshot();
    surface = project.mount(host, {
      focusFallback:options.focusFallback, onIntent:intent, onError:report
    });
    surface.stage(initial.model);
    stagedScope = initial.scope;
    return {
      refresh:() => refresh(),
      setVisible(value) { if (active) surface.setVisible(value); },
      detach() {
        if (!active) return;
        active = false;
        pending = null;
        if (controller) controller.abort();
        surface.detach();
      },
    };
  }
  N.fariApplication = Object.freeze({mount});
})(globalThis);
