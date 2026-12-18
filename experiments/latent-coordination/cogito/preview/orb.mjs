// A loose bundle of luminous filaments wrapped around a moving surface.
export function drawOrb(canvas) {
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const reduced = matchMedia('(prefers-reduced-motion: reduce)');
  const tau = Math.PI * 2;
  const { sin, cos } = Math;
  const stars = Array.from({length: 380}, (_, i) => [
    i * 2.39996, 0.44 + (i * 0.61803 % 1) * 1.98, 0.002 + (i % 11) / 2300
  ]);
  let w, h, r, prev = -100, energy = 0;
  function resize() {
    const dpr = Math.min(devicePixelRatio || 1, 2);
    canvas.width = w = Math.round(canvas.clientWidth * dpr);
    canvas.height = h = Math.round(canvas.clientHeight * dpr);
    r = Math.min(w * .26, h * .32);
    paint(0);
  }
  function bloom(x, y, radius, color) {
    const glow = ctx.createRadialGradient(x, y, 0, x, y, radius);
    glow.addColorStop(0, color);
    glow.addColorStop(1, 'transparent');
    ctx.fillStyle = glow;
    ctx.fillRect(x-radius, y-radius, 2*radius, 2*radius);
  }
  function point(x, y, size) {
    ctx.beginPath();
    ctx.arc(x, y, size, 0, tau);
    ctx.fill();
  }
  function paint(t) {
    if (!r) return;
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, w, h);
    const active = ['listen','sample','reply','wait'].includes(document.body.dataset.state);
    energy += ((active ? 1 : 0) - energy) * .11;
    const u = r * (1 + .025 * sin(1.2*t) + energy * (.042 + .033 * sin(t*8)));
    ctx.setTransform(u, 0, 0, u, w/2, h/2);
    ctx.globalCompositeOperation = 'lighter';
    bloom(-.29,-.12,1.34,'#7938ff40');
    bloom(.43,.1,1.13,'#238aff2e');
    ctx.fillStyle='#d6c6ff';
    for (const [a,b,s] of stars) {
      const x = 1.2*b*cos(a+.012*t), y = .65*b*sin(a+.012*t);
      ctx.globalAlpha = Math.max(0, .51+.25*sin(a*23+t)-Math.max(0, Math.abs(y)-1)*2 - Math.max(0, b-1.5)*.6);
      point(x,y,s);
    }
    ctx.globalAlpha = 1;
    ctx.save();
    ctx.rotate(-.36);
    for (let k = 0; k < 3; k++) {
      const major = [1.43, 1.62, 1.83][k], minor = [.63, .74, .87][k];
      ctx.strokeStyle = ['#b699fe50','#bcadff3a','#a8dfff26'][k];
      ctx.lineWidth = .004;
      ctx.setLineDash(k === 1 ? [.009,.04] : []);
      ctx.beginPath();
      ctx.ellipse(0,0,major,minor,0,0,tau);
      ctx.stroke();
      const a = [3.38,-.27,2.83][k] + .16*sin(.33*t+k);
      const x = major*cos(a), y = minor*sin(a);
      bloom(x,y,.1,k === 1 ? '#73ebff8c' : '#c7a5ff85');
      ctx.fillStyle = '#f7edff';
      point(x,y,k === 1 ? .022 : .016);
    }
    ctx.restore();
    const gradient = ctx.createLinearGradient(-.86,-.36,.89,.35);
    gradient.addColorStop(0, '#bb77ff');
    gradient.addColorStop(.34, '#9254ff');
    gradient.addColorStop(.62, '#656aff');
    gradient.addColorStop(1, '#46d6ee');
    ctx.strokeStyle = gradient;
    ctx.fillStyle = '#c5faff';
    ctx.lineCap = 'round';
    for (let j=0; j<98; j++) {
      const phase = tau*j/98, b = phase + .4*t;
      ctx.beginPath();
      ctx.globalAlpha = .25 + .13*cos(4*phase);
      ctx.lineWidth = .0054;
      for (let i=0; i<=220; i++) {
        const a = tau*i/220;
        const offset = 3*a + b + .65*sin(2*a-.48*t);
        const d = .76 + .185*cos(offset) + (.085 + energy*.048)*sin(2*a - 2*phase + .55*t)
                  + .039*cos(5*a-t);
        const x = d*cos(a) + .084*sin(phase+.8*t);
        const y = d*sin(a) + .14*sin(2*a+b+.83*t) + .065*sin(b);
        ctx.lineTo(x, y);
        if ((i*37 + j*13) % 19 === 0) {
          ctx.fillRect(x,y,.008,.008);
        }
      }
      ctx.closePath();
      ctx.stroke();
    }
    ctx.globalAlpha = 1;
    bloom(-.49,-.38,.51,'#b15bff55');
    bloom(.61,.21,.56,'#36ccff45');
  }
  new ResizeObserver(resize).observe(canvas);
  function animate(ms) {
    if (!reduced.matches && ms-prev > (energy > .3 ? 32 : 58)) {
      prev = ms;
      paint(ms / 1000);
    }
    requestAnimationFrame(animate);
  }
  resize();
  requestAnimationFrame(animate);
}
