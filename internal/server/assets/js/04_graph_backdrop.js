(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const G = N._graphInternals;
  const {
    HAS_CANVAS, LA_CHANNEL_NAME, LA_STORAGE_KEY,
    LA_TEX_CHANNEL_NAME, LA_TEX_STORAGE_KEY, LA_THEME_ALIASES, getPlasmaBrightnessFactor,
    gyroSchedule, isLowPowerMode, isPlanDetailOpen, isUiPaused,
    normalizeGraphBgTexture, normalizeGraphBgTheme, prefersReducedMotion, setLowPowerMode,
    subscribeDetail, visibilityApi, getLivingAsciiAtlas, resolveElementSpectrum, resolveThemeRgb,
    syncTextureButtons, syncBackdropSettingsButtons, bindBackdropPrefControls,
    startBackdropTiltSensor, sampleBackdropNodes, BACKDROP_NODE_PRIO, BACKDROP_MAX_SYNC_NODES,
    createGlProgram, drawBackdropCanvas2D, resetStrokeBins,
    createNoopLivingAsciiGrid, createBackdropPoolController,
  } = G;

  const { motion } = G;
  const { shaders } = motion;
  const LA_VERT_SRC = shaders.vertex;
  const sharedField = shaders.uniforms + shaders.noise;
  const LA_FRAG_SRC = shaders.precision + shaders.singlePrelude + sharedField
    + shaders.singleVertex + shaders.flow + shaders.singleShade;

  // Evaluate the field at cell resolution, then sample the texture and 5x7 glyph atlas.
  const LA_FIELD_FRAG_SRC = shaders.precision + shaders.fieldPrelude + sharedField
    + shaders.fieldVertex + shaders.flow + shaders.fieldShade;
  const LA_BLIT_FRAG_SRC = shaders.blit;

  const SOFTWARE_GL_RE = /swiftshader|llvmpipe|software|basic render|lavapipe|softpipe/i;
  const perfNow = () => (typeof performance !== 'undefined' && typeof performance.now === 'function' ? performance.now() : Date.now());

  function createLivingAsciiGrid(viewport, svg, createOpts = {}) {
    if (!HAS_CANVAS || typeof document === 'undefined' || !viewport || !viewport.parentElement) return createNoopLivingAsciiGrid();
    const surface = viewport.parentElement;
    if (typeof surface.insertBefore !== 'function' || typeof surface.getBoundingClientRect !== 'function') return createNoopLivingAsciiGrid();

    // Seed fast zero-flash paint hint from localStorage; authoritative ui_prefs.json loads via /api/prefs
    let theme = 'titanium';
    let texture = G.currentGraphBgTexture || 'ascii';
    let userSetEpoch = 0;
    let texSetEpoch = 0;
    try {
      const saved = root.localStorage?.getItem(LA_STORAGE_KEY);
      if (saved && LA_THEME_ALIASES[String(saved).trim().toLowerCase()]) {
        theme = normalizeGraphBgTheme(saved);
      }
      const savedTex = root.localStorage?.getItem(LA_TEX_STORAGE_KEY);
      if (savedTex) {
        texture = normalizeGraphBgTexture(savedTex);
        G.currentGraphBgTexture = texture;
      }
    } catch (_) {}
    const storeTex = N.store?.getState?.()?.prefs?.graphBgTexture;
    if (storeTex) {
      texture = normalizeGraphBgTexture(storeTex);
      G.currentGraphBgTexture = texture;
    }

    // Create backing canvas positioned cleanly beneath viewport SVG (no graph toolbar controls; settings-only)
    let canvas = null;
    let needsCanvasSwap = false;
    let releasingGl = false;
    const boundPrefListeners = [];
    const clearStrokeBins = () => {
      if (typeof resetStrokeBins === 'function') resetStrokeBins(strokeBins);
      else for (let i = 0; i < strokeBins.length; i++) if (strokeBins[i].length) strokeBins[i] = [];
    };

    function createCanvasEl() {
      const cv = document.createElement('canvas');
      cv.className = 'living-grid-canvas';
      cv.setAttribute('aria-hidden', 'true');
      cv.style.display = 'none';
      cv.addEventListener?.('webglcontextlost', onCtxLost);
      cv.addEventListener?.('webglcontextrestored', onCtxRestored);
      return cv;
    }

    function unmountCanvas(cv) {
      if (!cv) return;
      cv.removeEventListener?.('webglcontextlost', onCtxLost);
      cv.removeEventListener?.('webglcontextrestored', onCtxRestored);
      try { if (cv.width !== 0) cv.width = 0; if (cv.height !== 0) cv.height = 0; } catch (_) {}
      if (typeof cv.remove === 'function') cv.remove();
      else cv.parentNode?.removeChild?.(cv);
    }

    function swapCanvas() {
      const prev = canvas;
      const next = createCanvasEl();
      if (prev?.parentNode?.insertBefore) prev.parentNode.insertBefore(next, prev);
      else surface.insertBefore(next, surface.firstChild || null);
      canvas = next;
      needsCanvasSwap = false;
      unmountCanvas(prev);
      return next;
    }

    canvas = createCanvasEl();
    surface.insertBefore(canvas, surface.firstChild || null);
    const poolCtrl = createBackdropPoolController(surface, () => canvas, (on) => {
      poolCtrl.syncAttr(theme);
      if (on) nodesDirty = true;
      drawDirty = true;
      markActivity();
      if (theme !== 'off' && hasRenderer && isSurfaceVisible()) {
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
    });

    let activeAtlas = null;
    let uploadedTexture = '';
    let gl = null;
    let glState = null;
    let ctx2d = null;
    let hasRenderer = false;
    let rendererTried = false;
    let destroyed = false;
    let rafId = 0;
    let rafTimer = 0;
    let hiddenReleaseTimer = 0;
    let surfaceInViewport = true;
    const HIDDEN_RELEASE_MS = 4000;
    const OCCLUDED_RELEASE_MS = 2000;
    const MODAL_RELEASE_MS = 300;
    const frame = {};
    frame.simTime = 4.2;
    let lastTs = 0;
    let lastDrawTs = 0;
    let lastActivityTs = perfNow();
    let drawCount = 0;
    let lastTargetFps = 20;
    let drawDirty = true;
    let originDirty = true;
    let nodesDirty = true;
    let boxDirty = true;
    let cachedSvgBaseDirty = true;
    let cachedBox = { w: 0, h: 0, cw: -1, ch: -1 };
    let softwareGlDetected = false;
    let pixelCapScale = 1;
    let drawMsEma = 0;
    let drawSampleCount = 0;
    let governorTier = 0;
    let governorPaused = false;
    let idlePaused = false;
    let fromTimer = false;
    let imgCache = null;
    let cssW = 0;
    let cssH = 0;
    let surfLeft = 0;
    let surfTop = 0;
    let svgBaseX = 0;
    let svgBaseY = 52;
    let hasSvgBase = false;
    let dpr = 0.72;
    const markActivity = () => {
      lastActivityTs = perfNow();
      idlePaused = false;
      if (governorTier >= 2) drawDirty = true;
    };

    // Glyph-native backing-store pixel caps (5x7 pixel-art glyphs look razor sharp at 1 dot = 1 backing px)
    const MAX_BACKDROP_PIXELS_DESKTOP = 400000;
    const MAX_BACKDROP_PIXELS_MOBILE = 160000;
    const NATIVE_GLYPH_SCALE = 0.72;
    const isCoarsePointer = () => Boolean(
      typeof root.matchMedia === 'function' && root.matchMedia('(pointer: coarse)').matches
    );

    // Smoothly cross-fading elemental plasma spectrum uniforms
    const initSpec = resolveElementSpectrum(theme === 'off' ? 'titanium' : theme);
    const curPri = [...initSpec[0]];
    const curSec = [...initSpec[1]];
    const curCore = [...initSpec[2]];
    let tgtPri = [...initSpec[0]];
    let tgtSec = [...initSpec[1]];
    let tgtCore = [...initSpec[2]];
    frame.curBright = getPlasmaBrightnessFactor();
    frame.tgtBright = frame.curBright;

    // Live synced state
    let originX = 0;
    let originY = 52;
    let zoom = 1;
    let poolZoom = 1;
    frame.targetWindAng = 0.62;
    frame.curWindAng = 0.62;
    frame.calmTarget = 0.35;
    frame.calmCur = 0.35;
    frame.mouseX = -9999;
    frame.mouseY = -9999;
    frame.mouseVx = 0;
    frame.mouseVy = 0;
    frame.mouseEnergy = 0;
    let pulseX = 0;
    let pulseY = 0;
    frame.pulseR = 0;
    frame.pulseStrength = 0;

    // Viscous Mercury / Lava Drift 2D damped oscillator (zero-alloc scalar state)
    frame.sloshTargetX = 0;
    frame.sloshTargetY = 0;
    frame.sloshX = 0;
    frame.sloshY = 0;
    frame.sloshVx = 0;
    frame.sloshVy = 0;
    frame.sloshAdvX = 0;
    frame.sloshAdvY = 0;
    frame.sloshSplash = 0;
    frame.sloshWavePhase = 0;
    frame.sloshSpeed = 0;

    // Optional mobile hardware gravity tilt sensor (auto-calibrates around natural ~45deg posture)
    let liveSensorOn = false;
    let sensorMode = 'touch';
    let sensorCleanup = null;
    let neutralX = null;
    let neutralY = null;

    const MAX_SYNC_NODES = BACKDROP_MAX_SYNC_NODES;
    const nodeUniform = new Float32Array(12 * 4);
    const NODE_PRIO = BACKDROP_NODE_PRIO;
    const rankedScratch = [];
    const lut2d = new Array(16);
    const strokeBins = Array.from({ length: 16 }, () => []);
    let activeGraphData = { nodes: [], pos: null };

    // Theme cache
    let themeCache = {
      baseBg: [0.063, 0.067, 0.11],
      accent: [0.678, 0.604, 1.0],
      okHue: [0.365, 0.835, 0.69],
    };

    function refreshTheme() {
      themeCache = {
        baseBg: resolveThemeRgb(surface, '--surface-content', [0.063, 0.067, 0.11]),
        accent: resolveThemeRgb(surface, '--accent-primary', [0.678, 0.604, 1.0]),
        okHue: resolveThemeRgb(surface, '--stripe-ok', [0.365, 0.835, 0.69]),
      };
      drawDirty = true;
    }

    function stopTiltSensor() {
      if (typeof sensorCleanup === 'function') {
        try { sensorCleanup(); } catch (_) {}
        sensorCleanup = null;
      }
      liveSensorOn = false;
    }

    function applyGravitySample(rawX, rawY) {
      if (!Number.isFinite(rawX) || !Number.isFinite(rawY)) return;
      if (neutralX === null) {
        neutralX = rawX;
        neutralY = rawY;
      }
      // Gentle neutral-posture drift so holding phone naturally at ~45deg stays calm & centered
      neutralX += (rawX - neutralX) * 0.004;
      neutralY += (rawY - neutralY) * 0.004;
      frame.sloshTargetX = Math.max(-1, Math.min(1, (rawX - neutralX) * 1.35));
      frame.sloshTargetY = Math.max(-1, Math.min(1, (rawY - neutralY) * 1.35));
      if (Math.abs(frame.sloshTargetX) > 0.03 || Math.abs(frame.sloshTargetY) > 0.03) {
        schedule();
      }
    }

    function tryStartMobileTiltSensor() {
      if (destroyed || theme === 'off' || isUiPaused() || prefersReducedMotion() || sensorCleanup || !isCoarsePointer()) return;
      sensorCleanup = startBackdropTiltSensor(applyGravitySample, (mode, live, clearCleanup) => {
        sensorMode = mode;
        liveSensorOn = live;
        if (clearCleanup) sensorCleanup = null;
      });
    }

    function destroyGlHandles(ctx, st) {
      if (!ctx) return;
      if (canvas) canvas._laReleased = true;
      needsCanvasSwap = true;
      releasingGl = true;
      try {
        if (st?.tex) ctx.deleteTexture?.(st.tex);
        if (st?.cellTex) ctx.deleteTexture?.(st.cellTex);
        if (st?.fbo) ctx.deleteFramebuffer?.(st.fbo);
        if (st?.buf) ctx.deleteBuffer?.(st.buf);
        if (st?.prog) ctx.deleteProgram?.(st.prog);
        if (st?.fieldProg) ctx.deleteProgram?.(st.fieldProg);
        if (st?.blitProg) ctx.deleteProgram?.(st.blitProg);
        ctx.getExtension?.('WEBGL_lose_context')?.loseContext?.();
      } catch (_) {
      } finally {
        releasingGl = false;
      }
    }

    function releaseGlResources() {
      const curGl = gl;
      const curState = glState;
      gl = null;
      glState = null;
      uploadedTexture = '';
      destroyGlHandles(curGl, curState);
    }

    function initWebGL() {
      if (softwareGlDetected) return false;
      let ctx = null;
      let prog = null;
      let fieldProg = null;
      let blitProg = null;
      let buf = null;
      let tex = null;
      let cellTex = null;
      let fbo = null;
      try {
        if (!canvas) return false;
        const opts = { alpha: false, antialias: false, depth: false, stencil: false, powerPreference: 'low-power', preserveDrawingBuffer: false };
        ctx = canvas.getContext('webgl', opts) || canvas.getContext('experimental-webgl', opts);
        if (!ctx) return false;

        let isSoftwareGl = false;
        try {
          const dbg = typeof ctx.getExtension === 'function' ? ctx.getExtension('WEBGL_debug_renderer_info') : null;
          const rendererEnum = dbg && dbg.UNMASKED_RENDERER_WEBGL ? dbg.UNMASKED_RENDERER_WEBGL : 0x9246;
          const rawRenderer = (dbg && typeof ctx.getParameter === 'function')
            ? String(ctx.getParameter(rendererEnum) || '')
            : (typeof ctx.getParameter === 'function' && typeof ctx.RENDERER === 'number'
              ? String(ctx.getParameter(ctx.RENDERER) || '')
              : '');
          if (SOFTWARE_GL_RE.test(rawRenderer)) isSoftwareGl = true;
        } catch (_) {}
        if (isSoftwareGl) {
          softwareGlDetected = true;
          setLowPowerMode?.(true);
      poolCtrl.release();
          releasingGl = true;
          try { ctx.getExtension?.('WEBGL_lose_context')?.loseContext?.(); } catch (_) {}
          releasingGl = false;
          needsCanvasSwap = true;
          return false;
        }

        buf = ctx.createBuffer();
        ctx.bindBuffer(ctx.ARRAY_BUFFER, buf);
        ctx.bufferData(ctx.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), ctx.STATIC_DRAW);

        tex = ctx.createTexture();
        ctx.activeTexture(ctx.TEXTURE0);
        ctx.bindTexture(ctx.TEXTURE_2D, tex);
        ctx.pixelStorei(ctx.UNPACK_ALIGNMENT, 1);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MIN_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MAG_FILTER, ctx.NEAREST);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_S, ctx.CLAMP_TO_EDGE);
        ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_T, ctx.CLAMP_TO_EDGE);
        const atlas = ensureAtlas();
        ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, atlas.width, atlas.height, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, atlas.data);
        uploadedTexture = atlas.texture;

        // Try 2-pass cell-resolution FBO pipeline (falls back to single-pass if FBO unsupported/mocked).
        const canFbo = Boolean(
          typeof ctx.createFramebuffer === 'function'
          && typeof ctx.bindFramebuffer === 'function'
          && typeof ctx.framebufferTexture2D === 'function'
          && typeof ctx.checkFramebufferStatus === 'function'
          && typeof ctx.deleteFramebuffer === 'function'
          && ctx.FRAMEBUFFER && ctx.COLOR_ATTACHMENT0 && ctx.FRAMEBUFFER_COMPLETE
        );
        let twoPass = false;
        if (canFbo) {
          fieldProg = createGlProgram(ctx, LA_VERT_SRC, LA_FIELD_FRAG_SRC);
          blitProg = createGlProgram(ctx, LA_VERT_SRC, LA_BLIT_FRAG_SRC);
          if (fieldProg && blitProg) {
            fbo = ctx.createFramebuffer();
            cellTex = ctx.createTexture();
            ctx.activeTexture(ctx.TEXTURE1 || ctx.TEXTURE0);
            ctx.bindTexture(ctx.TEXTURE_2D, cellTex);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MIN_FILTER, ctx.NEAREST);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_MAG_FILTER, ctx.NEAREST);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_S, ctx.CLAMP_TO_EDGE);
            ctx.texParameteri(ctx.TEXTURE_2D, ctx.TEXTURE_WRAP_T, ctx.CLAMP_TO_EDGE);
            ctx.texImage2D(ctx.TEXTURE_2D, 0, ctx.RGBA, 1, 1, 0, ctx.RGBA, ctx.UNSIGNED_BYTE, null);
            ctx.bindFramebuffer(ctx.FRAMEBUFFER, fbo);
            ctx.framebufferTexture2D(ctx.FRAMEBUFFER, ctx.COLOR_ATTACHMENT0, ctx.TEXTURE_2D, cellTex, 0);
            twoPass = ctx.checkFramebufferStatus(ctx.FRAMEBUFFER) === ctx.FRAMEBUFFER_COMPLETE;
            ctx.bindFramebuffer(ctx.FRAMEBUFFER, null);
            ctx.activeTexture(ctx.TEXTURE0);
          }
          if (!twoPass) {
            if (cellTex) ctx.deleteTexture?.(cellTex);
            if (fbo) ctx.deleteFramebuffer?.(fbo);
            if (fieldProg) ctx.deleteProgram?.(fieldProg);
            if (blitProg) ctx.deleteProgram?.(blitProg);
            cellTex = null; fbo = null; fieldProg = null; blitProg = null;
          }
        }

        if (twoPass) {
          const aPosF = ctx.getAttribLocation(fieldProg, 'aPos');
          const aPosB = ctx.getAttribLocation(blitProg, 'aPos');
          ctx.enableVertexAttribArray(aPosF);
          ctx.vertexAttribPointer(aPosF, 2, ctx.FLOAT, false, 0, 0);
          if (aPosB !== aPosF && aPosB >= 0) {
            ctx.enableVertexAttribArray(aPosB);
            ctx.vertexAttribPointer(aPosB, 2, ctx.FLOAT, false, 0, 0);
          }
          const uf = (name) => ctx.getUniformLocation(fieldProg, name);
          const ub = (name) => ctx.getUniformLocation(blitProg, name);
          gl = ctx;
          glState = {
            twoPass: true, fieldProg, blitProg, fbo, cellTex, buf, tex,
            cellCols: 0, cellRows: 0, aPosF, aPosB,
            ufRes: uf('uRes'), ufOrigin: uf('uOrigin'), ufWind: uf('uWind'),
            ufDpr: uf('uDpr'), ufZoom: uf('uZoom'), ufTime: uf('uTime'),
            ufLight: uf('uLight'), ufCalm: uf('uCalm'), ufBaseBg: uf('uBaseBg'),
            ufOkHue: uf('uOkHue'), ufPriCol: uf('uPriCol'), ufSecCol: uf('uSecCol'), ufCoreCol: uf('uCoreCol'),
            ufMouse: uf('uMouse'), ufMouseEnergy: uf('uMouseEnergy'), ufPulse: uf('uPulse'),
            ufSlosh: uf('uSlosh'), ufSloshMeta: uf('uSloshMeta'), ufNodes: uf('uNodes'),
            ufCellGrid: uf('uCellGrid'), ufCellBase: uf('uCellBase'),
            ubAtlas: ub('uAtlas'), ubCellTex: ub('uCellTex'), ubRes: ub('uRes'), ubOrigin: ub('uOrigin'),
            ubDpr: ub('uDpr'), ubZoom: ub('uZoom'), ubLight: ub('uLight'), ubBrightness: ub('uBrightness'),
            ubBaseBg: ub('uBaseBg'), ubCoreCol: ub('uCoreCol'), ubCellGrid: ub('uCellGrid'), ubCellBase: ub('uCellBase'),
          };
          return true;
        }

        prog = createGlProgram(ctx, LA_VERT_SRC, LA_FRAG_SRC);
        if (!prog) throw new Error('gl program');
        const aPos = ctx.getAttribLocation(prog, 'aPos');
        ctx.enableVertexAttribArray(aPos);
        ctx.vertexAttribPointer(aPos, 2, ctx.FLOAT, false, 0, 0);

        const u = (name) => ctx.getUniformLocation(prog, name);
        gl = ctx;
        glState = {
          twoPass: false, prog, buf, tex, aPos,
          uAtlas: u('uAtlas'), uRes: u('uRes'), uOrigin: u('uOrigin'), uWind: u('uWind'),
          uDpr: u('uDpr'), uZoom: u('uZoom'), uTime: u('uTime'),
          uLight: u('uLight'), uCalm: u('uCalm'), uBrightness: u('uBrightness'), uBaseBg: u('uBaseBg'), uAccent: u('uAccent'),
          uOkHue: u('uOkHue'), uPriCol: u('uPriCol'), uSecCol: u('uSecCol'), uCoreCol: u('uCoreCol'),
          uMouse: u('uMouse'), uMouseEnergy: u('uMouseEnergy'), uPulse: u('uPulse'),
          uSlosh: u('uSlosh'), uSloshMeta: u('uSloshMeta'), uNodes: u('uNodes'),
        };
        return true;
      } catch (_) {
        destroyGlHandles(ctx, { tex, cellTex, fbo, buf, prog, fieldProg, blitProg });
        gl = null;
        glState = null;
        uploadedTexture = '';
        return false;
      }
    }

    function initCanvas2D() {
      if (gl || destroyed) return false;
      try {
        if (needsCanvasSwap) swapCanvas();
        if (!canvas) return false;
        ctx2d = canvas.getContext('2d', { alpha: false });
        return Boolean(ctx2d);
      } catch (_) {
        ctx2d = null;
        return false;
      }
    }

    function ensureAtlas() {
      return activeAtlas || (activeAtlas = getLivingAsciiAtlas(texture));
    }

    function uploadAtlas() {
      const atlas = ensureAtlas();
      if (gl && glState?.tex && uploadedTexture !== atlas.texture) {
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
        gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, atlas.width, atlas.height, 0, gl.RGBA, gl.UNSIGNED_BYTE, atlas.data);
        uploadedTexture = atlas.texture;
      }
      return atlas;
    }

    function ensureRenderer() {
      if (hasRenderer) {
        uploadAtlas();
        return true;
      }
      if (rendererTried || destroyed || theme === 'off' || isUiPaused() || !isSurfaceDomVisible(true)) return false;
      rendererTried = true;
      if (!canvas || needsCanvasSwap) swapCanvas();
      ensureAtlas();
      hasRenderer = initWebGL() || initCanvas2D();
      if (!hasRenderer && needsCanvasSwap && !destroyed) swapCanvas();
      return hasRenderer;
    }

    function softReleaseBackingStore() {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      imgCache = null;
      clearStrokeBins();
      poolCtrl.release();
      if (gl && glState?.twoPass && glState.cellTex) {
        try {
          gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
          gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
          gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, 1, 1, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
          gl.activeTexture(gl.TEXTURE0);
          glState.cellCols = 0;
          glState.cellRows = 0;
        } catch (_) {}
      }
      if (canvas && (canvas.width !== 0 || canvas.height !== 0)) {
        canvas.width = 0;
        canvas.height = 0;
      }
      if (canvas) canvas.style.display = 'none';
      cssW = 0;
      cssH = 0;
      boxDirty = true;
      cachedBox.cw = -1;
      cachedBox.ch = -1;
      drawDirty = true;
    }

    function releaseBackingStore() {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      const hadCtx = Boolean(gl || ctx2d || hasRenderer);
      if (canvas) canvas.style.display = 'none';
      poolCtrl.release();
      releaseGlResources();
      ctx2d = null;
      hasRenderer = false;
      rendererTried = false;
      if (hadCtx) needsCanvasSwap = true;
      activeAtlas = null;
      imgCache = null;
      clearStrokeBins();
      if (canvas && (canvas.width !== 0 || canvas.height !== 0)) {
        canvas.width = 0;
        canvas.height = 0;
      }
      cssW = 0;
      cssH = 0;
      boxDirty = true;
      cachedBox.cw = -1;
      cachedBox.ch = -1;
    }

    function releaseNow() {
      stopLoop();
      stopTiltSensor();
      releaseBackingStore();
      if (canvas) canvas.style.display = 'none';
    }

    function backdropPixelBudget(w, h) {
      const base = (isCoarsePointer() || Math.max(w, h) <= 920 || softwareGlDetected || isLowPowerMode?.())
        ? MAX_BACKDROP_PIXELS_MOBILE
        : MAX_BACKDROP_PIXELS_DESKTOP;
      return Math.max(40000, Math.round(base * pixelCapScale));
    }

    function computeRenderScale(w, h) {
      const area = Math.max(1, w * h);
      const budgetScale = Math.sqrt(backdropPixelBudget(w, h) / area);
      return Math.min(NATIVE_GLYPH_SCALE, budgetScale);
    }

    function measureOriginBase(force = false) {
      if (!force && !cachedSvgBaseDirty && hasSvgBase) return;
      if (boxDirty || cachedBox.cw < 0) measureSurfaceBox(true);
      if (svg && typeof svg.getBoundingClientRect === 'function' && !svg.classList.contains('hidden')) {
        const vr = svg.getBoundingClientRect();
        svgBaseX = (vr.left - surfLeft) + (viewport.scrollLeft || 0);
        svgBaseY = (vr.top - surfTop) + (viewport.scrollTop || 0);
        hasSvgBase = true;
        cachedSvgBaseDirty = false;
      } else {
        svgBaseX = 0;
        svgBaseY = 52;
        hasSvgBase = false;
      }
    }

    function syncOriginAndNodes() {
      if (!originDirty && !nodesDirty) return;
      if (originDirty) {
        if (!hasSvgBase || cachedSvgBaseDirty) measureOriginBase(false);
        originX = svgBaseX - (viewport.scrollLeft || 0);
        originY = svgBaseY - (viewport.scrollTop || 0);
        originDirty = false;
      }
      if (!nodesDirty) return;
      nodesDirty = false;
      nodeUniform.fill(0);
      const { nodes, pos } = activeGraphData;
      poolCtrl.collect(nodes, pos, originX, originY, poolZoom, cssW || 1200, cssH || 900);
      if (!nodes || !nodes.length || !pos) return;
      let count = 0;
      const limX = (cssW || 1200) + 220;
      const limY = (cssH || 900) + 220;
      const limit = Math.min(nodes.length, MAX_SYNC_NODES);
      for (let i = 0; i < limit; i++) {
        const n = nodes[i];
        const b = pos.get(n.key);
        if (!b) continue;
        const p = NODE_PRIO[n.bucket] || 0;
        if (p <= 0) continue;
        const cx = originX + (b.x + b.w * 0.5) * zoom;
        const cy = originY + (b.y + b.h * 0.5) * zoom;
        if (cx < -220 || cy < -220 || cx > limX || cy > limY) continue;
        const rad = Math.max(90, Math.min(185, Math.max(b.w, b.h) * 0.82 * zoom));
        const k = n.bucket === 'running' ? 2.0 : n.bucket === 'ok' ? 1.0 : n.bucket === 'failed' ? -2.0 : -1.0;
        let slot = rankedScratch[count];
        if (!slot) {
          slot = { p: 0, cx: 0, cy: 0, rad: 0, k: 0 };
          rankedScratch[count] = slot;
        }
        slot.p = p;
        slot.cx = cx;
        slot.cy = cy;
        slot.rad = rad;
        slot.k = k;
        count += 1;
      }
      rankedScratch.length = count;
      if (count > 1) rankedScratch.sort((a, b) => b.p - a.p);
      const emit = Math.min(12, count);
      for (let i = 0; i < emit; i++) {
        const r = rankedScratch[i];
        const off = i * 4;
        nodeUniform[off] = r.cx;
        nodeUniform[off + 1] = r.cy;
        nodeUniform[off + 2] = r.rad;
        nodeUniform[off + 3] = r.k;
      }
    }

    function measureSurfaceBox(force = false) {
      const cw = surface.clientWidth || 0;
      const ch = surface.clientHeight || 0;
      if (!force && !boxDirty && cw === cachedBox.cw && ch === cachedBox.ch && cachedBox.w >= 8 && cachedBox.h >= 8) {
        return { w: cachedBox.w, h: cachedBox.h };
      }
      const r = surface.getBoundingClientRect();
      surfLeft = r.left || 0;
      surfTop = r.top || 0;
      const w = Math.floor(r.width || cw || 0);
      const h = Math.floor(r.height || ch || 0);
      cachedBox = { w, h, cw, ch };
      if (w >= 8 && h >= 8) boxDirty = false;
      return { w, h };
    }

    const isOffscreenPaused = () => Boolean(visibilityApi?.isHidden?.() || visibilityApi?.isHostOccluded?.());

    function isSurfaceLaidOutVisible(remeasure = false) {
      if (destroyed || theme === 'off' || !surfaceInViewport || isOffscreenPaused() || surface.isConnected === false || viewport.isConnected === false || !canvas?.isConnected) return false;
      if (viewport.hidden || surface.hidden || viewport.classList?.contains?.('hidden') || surface.classList?.contains?.('hidden')) return false;
      if (isPlanDetailOpen() && (typeof surface.closest !== 'function' || !surface.closest('#plan-detail, #sw-outcome, #confirm-dialog, #replay, dialog[open]'))) return false;
      if (typeof surface.closest === 'function' && surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')) return false;
      if (typeof viewport.closest === 'function' && viewport.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')) return false;
      if (remeasure || cssW < 8 || cssH < 8) {
        const box = measureSurfaceBox(false);
        return box.w >= 8 && box.h >= 8;
      }
      return true;
    }

    function isSurfaceDomVisible(remeasure = false) {
      return Boolean(!isUiPaused() && isSurfaceLaidOutVisible(remeasure));
    }

    function applyCanvasDimensions(w, h) {
      const budget = backdropPixelBudget(w, h);
      const nextScale = computeRenderScale(w, h);
      let pw = Math.max(1, Math.round(w * nextScale));
      let ph = Math.max(1, Math.round(h * nextScale));
      if (pw * ph > budget) {
        pw = Math.max(1, Math.floor(w * nextScale));
        ph = Math.max(1, Math.floor(h * nextScale));
      }
      const changed = (w !== cssW || h !== cssH || Math.abs(nextScale - dpr) > 0.002 || canvas.width !== pw || canvas.height !== ph);
      if (changed) {
        cssW = w;
        cssH = h;
        dpr = nextScale;
        canvas.width = pw;
        canvas.height = ph;
        if (gl) gl.viewport(0, 0, pw, ph);
        cachedSvgBaseDirty = true;
      }
      return changed;
    }

    function resize() {
      if (destroyed) return;
      if (theme === 'off') {
        releaseBackingStore();
        return;
      }
      const { w, h } = measureSurfaceBox(false);
      if (w < 8 || h < 8) {
        releaseBackingStore();
        return;
      }
      if (isUiPaused() || !isSurfaceDomVisible(false)) return;
      if (!hasRenderer) {
        if (!ensureRenderer()) {
          releaseBackingStore();
          return;
        }
        applyThemeVisuals(false);
        tryStartMobileTiltSensor();
      }
      if (canvas && canvas.style.display === 'none') canvas.style.display = '';
      if (applyCanvasDimensions(w, h)) {
        markActivity();
      }
      hasSvgBase = false;
      originDirty = true;
      nodesDirty = true;
      drawDirty = true;
      if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') {
        syncOriginAndNodes();
        drawFrame();
      }
    }

    function isSurfaceVisible() {
      return Boolean(hasRenderer && isSurfaceDomVisible(false) && cssW >= 8 && cssH >= 8);
    }

    function drawWebGL() {
      if (!gl || !glState || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const bg = themeCache.baseBg;
      const ac = themeCache.accent;
      const ok = themeCache.okHue;
      if (glState.twoPass && glState.fbo && glState.cellTex) {
        frame.zoom = zoom;
        frame.dpr = dpr;
        frame.backingW = canvas.width;
        frame.backingH = canvas.height;
        frame.originX = originX;
        frame.originY = originY;
        motion.tiles(frame, frame);
        const { cellCols, cellRows, cellBaseX, cellBaseY } = frame;
        if (glState.cellCols !== cellCols || glState.cellRows !== cellRows) {
          glState.cellCols = cellCols;
          glState.cellRows = cellRows;
          gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
          gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
          gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, cellCols, cellRows, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
        }
        // Pass 1: evaluate field math + 12 nodes once per cell into FBO.
        gl.bindFramebuffer(gl.FRAMEBUFFER, glState.fbo);
        gl.viewport(0, 0, cellCols, cellRows);
        gl.useProgram(glState.fieldProg);
        gl.uniform2f(glState.ufRes, canvas.width, canvas.height);
        gl.uniform2f(glState.ufOrigin, originX, originY);
        gl.uniform2f(glState.ufWind, Math.cos(frame.curWindAng), Math.sin(frame.curWindAng));
        gl.uniform1f(glState.ufDpr, dpr);
        gl.uniform1f(glState.ufZoom, zoom);
        gl.uniform1f(glState.ufTime, frame.simTime);
        gl.uniform1f(glState.ufLight, 0.0);
        gl.uniform1f(glState.ufCalm, frame.calmCur);
        gl.uniform3f(glState.ufBaseBg, bg[0], bg[1], bg[2]);
        gl.uniform3f(glState.ufOkHue, ok[0], ok[1], ok[2]);
        gl.uniform3f(glState.ufPriCol, curPri[0], curPri[1], curPri[2]);
        gl.uniform3f(glState.ufSecCol, curSec[0], curSec[1], curSec[2]);
        gl.uniform3f(glState.ufCoreCol, curCore[0], curCore[1], curCore[2]);
        gl.uniform4f(glState.ufMouse, frame.mouseX, frame.mouseY, frame.mouseVx, frame.mouseVy);
        gl.uniform1f(glState.ufMouseEnergy, frame.mouseEnergy);
        gl.uniform4f(glState.ufPulse, pulseX, pulseY, frame.pulseR, frame.pulseStrength);
        gl.uniform4f(glState.ufSlosh, frame.sloshX, frame.sloshY, frame.sloshAdvX, frame.sloshAdvY);
        gl.uniform4f(glState.ufSloshMeta, frame.sloshSpeed, frame.sloshSplash, frame.sloshWavePhase, Math.min(1, frame.sloshSpeed * 0.45 + frame.sloshSplash));
        gl.uniform4fv(glState.ufNodes, nodeUniform);
        gl.uniform2f(glState.ufCellGrid, cellCols, cellRows);
        gl.uniform2f(glState.ufCellBase, cellBaseX, cellBaseY);
        gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);

        // Pass 2: sample cell texture + 5x7 glyph atlas to full backing canvas.
        gl.bindFramebuffer(gl.FRAMEBUFFER, null);
        gl.viewport(0, 0, canvas.width, canvas.height);
        gl.useProgram(glState.blitProg);
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.uniform1i(glState.ubAtlas, 0);
        gl.activeTexture(gl.TEXTURE1 || gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.cellTex);
        gl.uniform1i(glState.ubCellTex, 1);
        gl.uniform2f(glState.ubRes, canvas.width, canvas.height);
        gl.uniform2f(glState.ubOrigin, originX, originY);
        gl.uniform1f(glState.ubDpr, dpr);
        gl.uniform1f(glState.ubZoom, zoom);
        gl.uniform1f(glState.ubLight, 0.0);
        gl.uniform1f(glState.ubBrightness, frame.curBright);
        gl.uniform3f(glState.ubBaseBg, bg[0], bg[1], bg[2]);
        gl.uniform3f(glState.ubCoreCol, curCore[0], curCore[1], curCore[2]);
        gl.uniform2f(glState.ubCellGrid, cellCols, cellRows);
        gl.uniform2f(glState.ubCellBase, cellBaseX, cellBaseY);
        gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
        gl.activeTexture(gl.TEXTURE0);
      } else {
        gl.useProgram(glState.prog);
        gl.activeTexture(gl.TEXTURE0);
        gl.bindTexture(gl.TEXTURE_2D, glState.tex);
        gl.uniform1i(glState.uAtlas, 0);
        gl.uniform2f(glState.uRes, canvas.width, canvas.height);
        gl.uniform2f(glState.uOrigin, originX, originY);
        gl.uniform2f(glState.uWind, Math.cos(frame.curWindAng), Math.sin(frame.curWindAng));
        gl.uniform1f(glState.uDpr, dpr);
        gl.uniform1f(glState.uZoom, zoom);
        gl.uniform1f(glState.uTime, frame.simTime);
        gl.uniform1f(glState.uLight, 0.0);
        gl.uniform1f(glState.uCalm, frame.calmCur);
        gl.uniform1f(glState.uBrightness, frame.curBright);
        gl.uniform3f(glState.uBaseBg, bg[0], bg[1], bg[2]);
        gl.uniform3f(glState.uAccent, ac[0], ac[1], ac[2]);
        gl.uniform3f(glState.uOkHue, ok[0], ok[1], ok[2]);
        gl.uniform3f(glState.uPriCol, curPri[0], curPri[1], curPri[2]);
        gl.uniform3f(glState.uSecCol, curSec[0], curSec[1], curSec[2]);
        gl.uniform3f(glState.uCoreCol, curCore[0], curCore[1], curCore[2]);
        gl.uniform4f(glState.uMouse, frame.mouseX, frame.mouseY, frame.mouseVx, frame.mouseVy);
        gl.uniform1f(glState.uMouseEnergy, frame.mouseEnergy);
        gl.uniform4f(glState.uPulse, pulseX, pulseY, frame.pulseR, frame.pulseStrength);
        gl.uniform4f(glState.uSlosh, frame.sloshX, frame.sloshY, frame.sloshAdvX, frame.sloshAdvY);
        gl.uniform4f(glState.uSloshMeta, frame.sloshSpeed, frame.sloshSplash, frame.sloshWavePhase, Math.min(1, frame.sloshSpeed * 0.45 + frame.sloshSplash));
        gl.uniform4fv(glState.uNodes, nodeUniform);
        gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
      }
      poolCtrl.render(true, null, cssW, cssH, canvas.width, canvas.height, frame.simTime, frame.curBright, prefersReducedMotion(), theme === 'off' || softwareGlDetected || isLowPowerMode?.() || isOffscreenPaused());
      drawCount += 1;
      drawDirty = false;
    }

    function drawCanvas2D() {
      if (!ctx2d || cssW < 8 || cssH < 8 || theme === 'off' || canvas.width < 1 || canvas.height < 1) return;
      syncOriginAndNodes();
      const stateArg = {
        ...frame,
        baseBg: themeCache.baseBg, light: false,
        cssW, cssH, backingW: canvas.width, backingH: canvas.height,
        dpr, zoom, curPri, curSec, lut2d, strokeBins, imgCache,
        originX, originY, texture, activeAtlas: ensureAtlas(),
      };
      drawBackdropCanvas2D(ctx2d, stateArg);
      poolCtrl.render(false, ctx2d, cssW, cssH, canvas.width, canvas.height, frame.simTime, frame.curBright, prefersReducedMotion(), theme === 'off' || softwareGlDetected || isLowPowerMode?.() || isOffscreenPaused());
      imgCache = stateArg.imgCache || imgCache;
      drawCount += 1;
      drawDirty = false;
    }

    function recordDrawTimingAndGovern(drawMs) {
      frame.sampleCount = drawSampleCount;
      frame.drawMs = drawMs;
      frame.average = drawMsEma;
      frame.tier = governorTier;
      frame.cap = pixelCapScale;
      motion.governor(frame, frame);
      drawSampleCount = frame.sampleCount;
      drawMsEma = frame.average;
      if (frame.tier === governorTier) return;
      governorTier = frame.tier;
      pixelCapScale = frame.cap;
      governorPaused = governorTier === 2;
      setLowPowerMode?.(true);
      poolCtrl.release();
      if (governorPaused) stopLoop();
      resize();
    }

    function drawFrame() {
      if (destroyed || theme === 'off' || !hasRenderer || cssW < 8 || cssH < 8) return;
      const t0 = perfNow();
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
      recordDrawTimingAndGovern(Math.max(0, perfNow() - t0));
    }

    function stopLoop() {
      if (rafId && typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(rafId);
      if (rafTimer && typeof root.clearTimeout === 'function') root.clearTimeout(rafTimer);
      rafId = 0;
      rafTimer = 0;
    }

    function pauseBackdrop(releaseDelayMs, softOnly = false) {
      stopLoop();
      stopTiltSensor();
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      clearStrokeBins();
      if (releaseDelayMs === 0) {
        if (softOnly) softReleaseBackingStore();
        else releaseBackingStore();
      } else if (releaseDelayMs > 0 && typeof root.setTimeout === 'function') {
        hiddenReleaseTimer = root.setTimeout(() => {
          hiddenReleaseTimer = 0;
          if (!destroyed && (softOnly ? !isSurfaceVisible() : !isSurfaceLaidOutVisible(false))) {
            if (softOnly) softReleaseBackingStore();
            else releaseBackingStore();
          }
        }, releaseDelayMs);
      }
    }

    function resumeBackdrop(hydrate) {
      if (hiddenReleaseTimer && typeof root.clearTimeout === 'function') root.clearTimeout(hiddenReleaseTimer);
      hiddenReleaseTimer = 0;
      if (destroyed || theme === 'off' || isUiPaused() || !isSurfaceDomVisible(true)) return;
      if (!ensureRenderer()) return;
      markActivity();
      applyThemeVisuals(false);
      refreshTheme();
      resize();
      if (!isSurfaceVisible()) return;
      tryStartMobileTiltSensor();
      schedule();
      if (hydrate) hydrateFromServerPrefs(false);
    }

    function cadence(ts) {
      frame.colDelta = Math.abs(tgtPri[0] - curPri[0]) + Math.abs(tgtPri[1] - curPri[1])
        + Math.abs(tgtPri[2] - curPri[2]) + Math.abs(frame.tgtBright - frame.curBright);
      frame.softwareGl = Number(softwareGlDetected);
      frame.lowPower = Number(softwareGlDetected || Boolean(isLowPowerMode?.()));
      frame.webgl = Number(Boolean(gl));
      frame.governorTier = governorTier;
      frame.governorPaused = Number(governorPaused);
      frame.dirty = Number(drawDirty);
      frame.idleMs = ts - lastActivityTs;
      frame.elapsedMs = ts - lastTs;
      frame.first = Number(!lastTs);
      motion.cadence(frame, frame);
      if (frame.idle) idlePaused = true;
      return frame.pause;
    }

    function tick(now) {
      rafId = 0;
      const wasFromTimer = fromTimer;
      fromTimer = false;
      if (!isSurfaceVisible()) return;
      const ts = typeof now === 'number' ? now : perfNow();
      if (cadence(ts)) {
        lastTargetFps = 0;
        return;
      }
      const minInterval = frame.interval;
      lastTargetFps = Math.round(1000 / minInterval);
      if (!drawDirty && !wasFromTimer && lastDrawTs && (ts - lastDrawTs) < minInterval - 4) {
        scheduleNext(minInterval - (ts - lastDrawTs));
        return;
      }
      lastTs = ts;
      lastDrawTs = ts;
      frame.liveSensorOn = Number(liveSensorOn);
      motion.mercury(frame, frame);
      const { colLerp } = frame;
      for (let i = 0; i < 3; i++) {
        curPri[i] += (tgtPri[i] - curPri[i]) * colLerp;
        curSec[i] += (tgtSec[i] - curSec[i]) * colLerp;
        curCore[i] += (tgtCore[i] - curCore[i]) * colLerp;
      }
      const t0 = perfNow();
      if (gl) drawWebGL();
      else if (ctx2d) drawCanvas2D();
      recordDrawTimingAndGovern(Math.max(0, perfNow() - t0));
      if (!cadence(ts)) {
        scheduleNext(minInterval);
      } else {
        lastTargetFps = 0;
      }
    }

    function scheduleNext(delayMs) {
      if (prefersReducedMotion() || !isSurfaceVisible() || typeof root.requestAnimationFrame !== 'function') return;
      const wait = Math.max(0, Math.round(delayMs));
      if (wait > 16 && typeof root.setTimeout === 'function') {
        if (rafTimer) return;
        rafTimer = root.setTimeout(() => {
          rafTimer = 0;
          if (!rafId && isSurfaceVisible() && !prefersReducedMotion()) {
            fromTimer = true;
            rafId = root.requestAnimationFrame(tick);
          }
        }, wait);
      } else if (!rafId) {
        rafId = root.requestAnimationFrame(tick);
      }
    }

    function schedule() {
      if (rafId || !isSurfaceVisible()) return;
      if (rafTimer) {
        if (!drawDirty) return;
        if (typeof root.clearTimeout === 'function') root.clearTimeout(rafTimer);
        rafTimer = 0;
      }
      if (prefersReducedMotion() || governorPaused) {
        for (let i = 0; i < 3; i++) { curPri[i] = tgtPri[i]; curSec[i] = tgtSec[i]; curCore[i] = tgtCore[i]; }
        frame.curBright = frame.tgtBright;
        if (drawDirty) drawFrame();
        return;
      }
      if (typeof root.requestAnimationFrame !== 'function') return;
      lastTs = perfNow();
      rafId = root.requestAnimationFrame(tick);
    }

    const syncSettingsButtons = syncBackdropSettingsButtons;

    function applyThemeVisuals(instant = false) {
      surface.setAttribute('data-living-grid', theme);
      surface.setAttribute('data-living-texture', texture);
      poolCtrl.syncAttr(theme);
      if (canvas) canvas.style.display = theme === 'off' || !hasRenderer ? 'none' : '';
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
      N.ui?.setPlasmaSliderHue?.(theme);
      const spec = resolveElementSpectrum(theme);
      if (spec) {
        tgtPri = [...spec[0]];
        tgtSec = [...spec[1]];
        tgtCore = [...spec[2]];
        if (instant || prefersReducedMotion()) {
          for (let i = 0; i < 3; i++) {
            curPri[i] = tgtPri[i];
            curSec[i] = tgtSec[i];
            curCore[i] = tgtCore[i];
          }
        }
      }
    }

    let bc = null;
    let texBc = null;
    try {
      if (typeof root.BroadcastChannel === 'function') {
        bc = new root.BroadcastChannel(LA_CHANNEL_NAME);
        bc.onmessage = (ev) => {
          const incoming = ev?.data?.graph_bg_theme;
          if (incoming) setTheme(incoming, { persist: false, fromServer: true, broadcast: false });
        };
        texBc = new root.BroadcastChannel(LA_TEX_CHANNEL_NAME);
        texBc.onmessage = (ev) => {
          const incomingTex = ev?.data?.graph_bg_texture;
          if (incomingTex) setTexture(incomingTex, { persist: false, fromServer: true, broadcast: false });
        };
      }
    } catch (_) {}

    function setTexture(nextTex, opts = {}) {
      const next = normalizeGraphBgTexture(nextTex);
      if (!opts.fromServer) texSetEpoch += 1;
      texture = next;
      G.currentGraphBgTexture = next;
      try { root.localStorage?.setItem(LA_TEX_STORAGE_KEY, next); } catch (_) {}
      surface.setAttribute('data-living-texture', next);
      syncTextureButtons(next);
      activeAtlas = null;
      clearStrokeBins();
      markActivity();
      if (theme !== 'off' && hasRenderer) {
        uploadAtlas();
        drawDirty = true;
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
      }
      if (opts.broadcast !== false && texBc) {
        try { texBc.postMessage({ graph_bg_texture: next }); } catch (_) {}
      }
      return next;
    }

    function setTheme(nextTheme, opts = {}) {
      const next = normalizeGraphBgTheme(nextTheme);
      const wasOff = theme === 'off';
      if (!opts.fromServer) userSetEpoch += 1;
      theme = next;
      markActivity();
      try { root.localStorage?.setItem(LA_STORAGE_KEY, next); } catch (_) {}
      if (theme !== 'off') {
        ensureRenderer();
        applyThemeVisuals(Boolean(opts.instant || wasOff));
        refreshTheme();
        resize();
        drawDirty = true;
        if (isSurfaceVisible()) {
          tryStartMobileTiltSensor();
          if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
          else schedule();
        }
      } else {
        applyThemeVisuals(true);
        pauseBackdrop(0);
      }
      if (!opts.fromServer && N.store && N.actions?.prefsUpdated) {
        N.store.dispatch(N.actions.prefsUpdated({ graphBgTheme: next }, { fromServer: false }));
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_theme: next })).catch(() => {});
      }
      if (opts.broadcast !== false && bc) {
        try { bc.postMessage({ graph_bg_theme: next }); } catch (_) {}
      }
      return next;
    }

    function setBrightness(pct, opts = {}) {
      const n = Number(pct);
      const next = Number.isFinite(n) && n > 0 ? Math.max(0.2, Math.min(2.0, n / 100)) : 1;
      frame.tgtBright = next;
      if (opts.instant || prefersReducedMotion()) frame.curBright = next;
      markActivity();
      if (theme !== 'off') {
        drawDirty = true;
        if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') drawFrame();
        else schedule();
      }
      return Math.round(next * 100);
    }

    function bindSettingsControls() {
      bindBackdropPrefControls(
        boundPrefListeners,
        (raw) => setTheme(raw, { persist: true }),
        (raw) => setTexture(raw, { persist: true })
      );
      syncSettingsButtons(theme);
      syncTextureButtons(texture);
    }

    function hydrateFromServerPrefs(instant = false) {
      if (!N.api?.getPrefs) return;
      const epochAtReq = userSetEpoch;
      const texEpochAtReq = texSetEpoch;
      const poolsEpochAtReq = poolCtrl.epoch();
      Promise.resolve(N.api.getPrefs())
        .then((d) => {
          if (destroyed || !d || typeof d !== 'object') return;
          if (epochAtReq === userSetEpoch) {
            const raw = d.graph_bg_theme ?? d.graphBgTheme;
            if (raw && LA_THEME_ALIASES[String(raw).trim().toLowerCase()]) {
              setTheme(raw, { persist: false, fromServer: true, broadcast: false, instant });
            }
          }
          if (texEpochAtReq === texSetEpoch) {
            const rawTex = d.graph_bg_texture ?? d.graphBgTexture;
            if (rawTex) {
              setTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
            }
          }
          poolCtrl.hydrate(d, poolsEpochAtReq);
        })
        .catch(() => {});
    }

    // Handle WebGL context loss/restore cleanly (swap <canvas> before 2D fallback so getContext('2d') never returns null)
    function onCtxLost(e) {
      const target = e?.currentTarget || e?.target;
      if (destroyed || releasingGl || (target && (target !== canvas || target._laReleased))) return;
      e?.preventDefault?.();
      stopLoop();
      stopTiltSensor();
      gl = null;
      glState = null;
      uploadedTexture = '';
      clearStrokeBins();
      poolCtrl.release();
      swapCanvas();
      hasRenderer = initCanvas2D();
      if (hasRenderer && !isUiPaused() && theme !== 'off') {
        applyThemeVisuals(true);
        resize();
        schedule();
      }
    }
    function onCtxRestored(e) {
      const target = e?.currentTarget || e?.target;
      if (destroyed || softwareGlDetected || (target && target !== canvas) || theme === 'off' || isUiPaused()) return;
      ctx2d = null;
      uploadedTexture = '';
      ensureAtlas();
      hasRenderer = initWebGL();
      if (hasRenderer) {
        applyThemeVisuals(false);
        resize();
        schedule();
      }
    }

    // Observe surface resizes and tab visibility
    let ro = null;
    if (typeof root.ResizeObserver === 'function') {
      ro = new root.ResizeObserver(() => {
        boxDirty = true;
        cachedSvgBaseDirty = true;
        if (!isSurfaceLaidOutVisible(true)) {
          if (hasRenderer || (canvas && (canvas.width || canvas.height))) pauseBackdrop(0);
          return;
        }
        if (isUiPaused()) {
          if (hasRenderer && canvas) {
            const { w, h } = measureSurfaceBox(false);
            if (w >= 8 && h >= 8 && applyCanvasDimensions(w, h)) {
              hasSvgBase = false;
              originDirty = true;
              nodesDirty = true;
              drawDirty = true;
              syncOriginAndNodes();
              drawFrame();
            }
          }
          return;
        }
        resize();
        if (isSurfaceVisible()) schedule();
      });
      ro.observe(surface);
    }
    let surfaceIO = null;
    if (typeof root.IntersectionObserver === 'function') {
      try {
        surfaceIO = new root.IntersectionObserver((entries) => {
          const ent = entries[entries.length - 1];
          if (!ent) return;
          const next = Boolean(ent.isIntersecting);
          if (next === surfaceInViewport) return;
          surfaceInViewport = next;
          if (next) resumeBackdrop(false);
          else pauseBackdrop(OCCLUDED_RELEASE_MS);
        }, { threshold: 0 });
        surfaceIO.observe(surface);
      } catch (_) { surfaceIO = null; }
    }
    const unsubVis = visibilityApi.subscribe(({ paused, hidden, occluded }) => {
      if (paused) {
        if (hidden || occluded) pauseBackdrop(hidden ? HIDDEN_RELEASE_MS : OCCLUDED_RELEASE_MS);
        else if (!surfaceInViewport) pauseBackdrop(OCCLUDED_RELEASE_MS);
        else pauseBackdrop(-1);
      } else {
        resumeBackdrop(true);
      }
    });
    const unsubDetail = subscribeDetail((open) => {
      if (open) pauseBackdrop(MODAL_RELEASE_MS, true);
      else resumeBackdrop(false);
    });
    const onFocus = () => { if (!isUiPaused()) hydrateFromServerPrefs(false); };
    const onPageHide = () => pauseBackdrop(0);
    if (typeof root.addEventListener === 'function') {
      root.addEventListener('focus', onFocus);
      root.addEventListener('pagehide', onPageHide);
    }

    let visDomMo = null;
    if (typeof root.MutationObserver === 'function' && typeof surface.closest === 'function') {
      const targets = new Set();
      for (const el of [
        viewport,
        surface,
        surface.closest('.tab-panel'),
        surface.closest('.subtab-panel'),
        surface.closest('#sw-ov-graph-view'),
        surface.closest('#swarm-workspace'),
        surface.closest('#swarm-empty'),
      ]) {
        if (el) targets.add(el);
      }
      if (targets.size > 0) {
        visDomMo = new root.MutationObserver(() => {
          if (
            surface.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]')
            || (typeof viewport.closest === 'function' && viewport.closest('.tab-panel:not(.active), .subtab-panel:not(.active), .hidden, [hidden]'))
            || viewport.hidden || surface.hidden
            || viewport.classList?.contains?.('hidden') || surface.classList?.contains?.('hidden')
          ) {
            pauseBackdrop(0);
          } else {
            resumeBackdrop(false);
            gyroSchedule?.();
          }
        });
        targets.forEach((el) => visDomMo.observe(el, { attributes: true, attributeFilter: ['class', 'hidden'] }));
      }
    }

    if (theme !== 'off' && !isUiPaused() && isSurfaceDomVisible(true)) ensureRenderer();
    refreshTheme();
    bindSettingsControls();
    applyThemeVisuals(true);
    if (theme !== 'off' && hasRenderer && !isUiPaused()) {
      resize();
      if (isSurfaceVisible()) {
        tryStartMobileTiltSensor();
        schedule();
      }
    }
    hydrateFromServerPrefs(true);

    const api = {
      syncGraph({ orientation: orient, zoom: z, nodes, pos }) {
        const rawZ = Number(z);
        poolZoom = Number.isFinite(rawZ) && rawZ > 0 ? Math.max(0.05, Math.min(4.0, rawZ)) : 1;
        zoom = Math.max(0.65, Math.min(2.0, poolZoom));
        const { sampled, hasRunning, allDone } = sampleBackdropNodes(nodes, pos);
        activeGraphData = { nodes: sampled, pos: pos || null };
        frame.horizontal = Number(orient === 'LR');
        frame.running = Number(Boolean(hasRunning));
        frame.done = Number(Boolean(allDone));
        motion.activity(frame, frame);
        hasSvgBase = false;
        cachedSvgBaseDirty = true;
        originDirty = true;
        nodesDirty = true;
        drawDirty = true;
        markActivity();
        if (theme !== 'off') {
          if (!hasRenderer || cssW < 8 || cssH < 8) resize();
          if (prefersReducedMotion() || typeof root.requestAnimationFrame !== 'function') {
            syncOriginAndNodes();
            drawFrame();
          } else {
            schedule();
          }
        }
      },
      syncViewport(nextZoom) {
        if (typeof nextZoom === 'number' && Number.isFinite(nextZoom) && nextZoom > 0) {
          const nextPoolZ = Math.max(0.05, Math.min(4.0, nextZoom));
          const clamped = Math.max(0.65, Math.min(2.0, nextZoom));
          if (clamped !== zoom || nextPoolZ !== poolZoom) {
            zoom = clamped;
            poolZoom = nextPoolZ;
            hasSvgBase = false;
            cachedSvgBaseDirty = true;
          }
        }
        originDirty = true;
        nodesDirty = true;
        drawDirty = true;
        markActivity();
        if (theme !== 'off') {
          if (prefersReducedMotion()) {
            syncOriginAndNodes();
            drawFrame();
          } else {
            schedule();
          }
        }
      },
      injectSlosh(ix, iy, leanX, leanY) {
        if (theme === 'off' || !hasRenderer || prefersReducedMotion()) return;
        frame.dx = Number.isFinite(Number(ix)) ? Number(ix) : 0;
        frame.dy = Number.isFinite(Number(iy)) ? Number(iy) : 0;
        frame.hasLean = Number(!liveSensorOn && Number.isFinite(leanX) && Number.isFinite(leanY));
        frame.leanX = frame.hasLean ? leanX : 0;
        frame.leanY = frame.hasLean ? leanY : 0;
        motion.impulse(frame, frame);
        drawDirty = true;
        markActivity();
        schedule();
      },
      setGravityTarget(gx, gy) {
        if (theme === 'off' || !hasRenderer || prefersReducedMotion()) return;
        frame.sloshTargetX = Math.max(-1, Math.min(1, Number(gx) || 0));
        frame.sloshTargetY = Math.max(-1, Math.min(1, Number(gy) || 0));
        drawDirty = true;
        markActivity();
        schedule();
      },
      recalibrateTilt() {
        neutralX = null;
        neutralY = null;
        if (!liveSensorOn) {
          frame.sloshTargetX = 0;
          frame.sloshTargetY = 0;
        }
      },
      onPointerMove(clientX, clientY) {
        if (theme === 'off' || !hasRenderer) return;
        if (!Number.isFinite(clientX) || !Number.isFinite(clientY)) return;
        frame.nx = clientX - surfLeft;
        frame.ny = clientY - surfTop;
        motion.pointer(frame, frame);
        drawDirty = true;
        markActivity();
        schedule();
      },
      onPointerLeave() {
        frame.mouseEnergy *= 0.4;
      },
      emitPulse(clientOrBoxX, clientOrBoxY, strength = 0.85, isSurfaceCoords = false) {
        if (theme === 'off' || !hasRenderer) return;
        if (isSurfaceCoords) {
          pulseX = clientOrBoxX;
          pulseY = clientOrBoxY;
        } else {
          pulseX = clientOrBoxX - surfLeft;
          pulseY = clientOrBoxY - surfTop;
        }
        frame.strength = Number.isFinite(strength) ? strength : 0.85;
        motion.pulse(frame, frame);
        drawDirty = true;
        markActivity();
        schedule();
      },
      resize,
      releaseNow,
      setTheme,
      getTheme: () => theme,
      setTexture,
      getTexture: () => texture,
      setStatePools: poolCtrl.set,
      getStatePools: poolCtrl.get,
      setBrightness,
      getBrightness: () => Math.round(frame.tgtBright * 100),
      getPerfStats: () => ({
        draws: drawCount,
        backingW: canvas?.width || 0,
        backingH: canvas?.height || 0,
        renderScale: Number(dpr.toFixed(3)),
        targetFps: lastTargetFps,
        sloshSpeed: Number(frame.sloshSpeed.toFixed(3)),
        sloshSplash: Number(frame.sloshSplash.toFixed(3)),
        sensorMode,
        webgl: Boolean(gl),
        twoPass: Boolean(glState?.twoPass),
        softwareGl: softwareGlDetected,
        lowPower: Boolean(softwareGlDetected || isLowPowerMode?.()),
        governorTier,
        idlePaused,
        drawMsEma: Number(drawMsEma.toFixed(2)),
        sampledNodes: activeGraphData.nodes.length,
        paused: isUiPaused(),
        statePools: Boolean(poolCtrl.get() && theme !== 'off' && !softwareGlDetected && !isLowPowerMode?.()),
        ...poolCtrl.stats(),
      }),
      hydrateFromServerPrefs,
      destroy() {
        if (destroyed) return;
        destroyed = true;
        releaseNow();
        for (let i = 0; i < boundPrefListeners.length; i++) {
          const { el, handler, key } = boundPrefListeners[i];
          el?.removeEventListener?.('click', handler);
          if (el?.dataset) delete el.dataset[key];
        }
        boundPrefListeners.length = 0;
        ro?.disconnect();
        visDomMo?.disconnect();
        surfaceIO?.disconnect();
        unsubVis?.();
        unsubDetail?.();
        try { bc?.close(); } catch (_) {}
        try { texBc?.close(); } catch (_) {}
        if (typeof root.removeEventListener === 'function') {
          root.removeEventListener('focus', onFocus);
          root.removeEventListener('pagehide', onPageHide);
        }
        activeGraphData = { nodes: [], pos: null };
        rankedScratch.length = 0;
        imgCache = null;
        clearStrokeBins();
        poolCtrl.destroy();
        if (surface._laProbe) { surface._laProbe.remove?.(); delete surface._laProbe; }
        unmountCanvas(canvas);
        canvas = null;
        if (N.livingGrid === api) N.livingGrid = null;
      },
    };
    if (createOpts?.isPrimary !== false) N.livingGrid = api;
    return api;
  }
  G.createLivingAsciiGrid = createLivingAsciiGrid;
})(window);
