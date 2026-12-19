const $ = selector => document.querySelector(selector)
// Fari exposes text-wrap as a token until faric supports the property directly.
$('#title').style.textWrap = 'var(--text-wrap, wrap)'
const form = $('#compare'), text = $('#text'), record = $('#record')
const status = $('#status'), scope = $('#scope')
const names = ['Original', '745K', '20.2M']
const sampleRate = 16000, seconds = 12
let session = null

function setState(mode, message) {
  const recording = mode === 'recording'
  const busy = recording || mode === 'opening' || mode === 'waiting'
  text.disabled = $('#send').disabled = busy
  for (const button of $('#examples').querySelectorAll('button')) button.disabled = busy
  record.disabled = busy && !recording
  record.setAttribute('aria-pressed', String(recording))
  record.querySelector('span').textContent = recording ? 'Finish' : 'Start talking'
  status.className = mode === 'error' ? 'warn' : recording ? 'active' : ''
  status.textContent = message
}

function ms(us) {
  if (us == null) return '—'
  if (us < 1) return '<0.001 ms'
  return (us / 1000).toFixed(us < 1000 ? 3 : 2) + ' ms'
}

function display(result, voice) {
  $('#source').textContent = !result ? '' : voice ? 'Transcription · ' + ms(result.asrUs) : 'Typed input'
  $('#transcript').hidden = !result
  $('#transcript').textContent = result?.text || ''
  $('#models').replaceChildren(...names.map(name => {
    const model = result?.models.find(m => m.name === name)
    const proposal = model?.proposal
    const card = $('#card').content.firstElementChild.cloneNode(true)
    card.querySelector('h3').textContent = name
    card.querySelector('.time').textContent = ms(model?.us)
    card.querySelector('strong').textContent = proposal?.op || '—'
    const uncertain = !model?.preview || proposal?.uncertain || proposal?.op === 'unknown'
    card.className = !proposal ? 'empty' : uncertain ? 'uncertain' : ''
    card.querySelector('.operation span').textContent = !proposal ? '' : uncertain ? 'Uncertain' : 'Proposed'
    const fields = ['subject', 'object', 'extra', 'time']
    card.querySelectorAll('dd').forEach((dd, i) => { dd.textContent = proposal?.[fields[i]] || '—' })
    return card
  }))
}

async function compare(body) {
  const voice = typeof body !== 'string'
  display()
  setState('waiting', voice ? 'Transcribing and comparing…' : 'Comparing models…')
  const controller = new AbortController()
  const timeout = setTimeout(() => controller.abort(), 45000)
  try {
    const response = await fetch('/compare', {
      method: 'POST', body, signal: controller.signal, cache: 'no-store',
      headers: { 'X-Compare': '1', 'Content-Type': voice ? 'application/octet-stream' : 'text/plain' }
    })
    if (!response.ok) {
      const reason = (await response.text()).trim()
      setState('error', reason || 'Try a shorter clause or type the sentence.')
      return
    }
    const result = await response.json()
    if (!result.text?.trim()) {
      setState('error', 'No words detected. Speak closer to the microphone or type a clause.')
      return
    }
    if (!names.every(name => result.models.some(m => m.name === name && m.proposal?.op))) {
      setState('error', 'Some model outputs are missing. Please try again.')
      return
    }
    display(result, voice)
    if (voice) text.value = result.text
    setState('ready', 'Comparison complete. No memory was changed.')
  } catch (error) {
    setState('error', error.name === 'AbortError' ? 'Comparison timed out. Please try again.' : 'Could not read the comparison. Check that the local server is running.')
  } finally {
    clearTimeout(timeout)
  }
}

form.addEventListener('submit', event => {
  event.preventDefault()
  if (!text.value.trim()) return setState('error', 'Enter a clause or start talking.')
  compare(text.value.trim())
})
$('#examples').addEventListener('click', event => {
  const example = event.target.dataset.text
  if (example) {
    text.value = example
    form.requestSubmit()
  }
})

// A reference waveform while idle, then the last two seconds of measured levels.
function draw(levels) {
  const scale = window.devicePixelRatio || 1
  scope.width = scope.clientWidth * scale
  scope.height = scope.clientHeight * scale
  const ctx = scope.getContext('2d')
  const {width, height} = scope
  const count = levels?.length || Math.floor(width / (scale * 6))
  ctx.lineWidth = scale * 2
  ctx.lineCap = 'round'
  ctx.strokeStyle = '#98e7cf'
  for (let i = 0; i < count; i++) {
    const x = (i + 0.5) / count
    const t = x * 2 - 1
    const wave = Math.abs(Math.sin(t * 14 + 0.7) * Math.cos(t * 37) * Math.cos(t * 4))
    const v = levels ? levels[i] : (0.05 + wave) * Math.exp(-4 * t * t)
    const half = v * height * 0.42 + scale
    ctx.globalAlpha = levels ? 0.9 : 0.75 * (1 - t * t)
    ctx.beginPath()
    ctx.moveTo(x * width, height / 2 - half)
    ctx.lineTo(x * width, height / 2 + half)
    ctx.stroke()
  }
}

function release() {
  const s = session
  session = null
  clearTimeout(s.timer)
  if (s.node) {
    s.node.port.onmessage = null
    s.node.disconnect()
  }
  s.source?.disconnect()
  s.stream?.getTracks().forEach(track => track.stop())
  s.context?.close().catch(() => {})
  draw()
}

function finish() {
  const s = session
  if (!s) return
  release()
  if (!s.count) return setState('error', 'No audio received. Check the microphone or type a clause.')
  compare(s.pcm.buffer.slice(0, s.count * 2))
}

async function start() {
  if (!navigator.mediaDevices?.getUserMedia || !window.AudioContext || !window.AudioWorkletNode) {
    setState('error', 'Microphone unavailable. Open over HTTPS or localhost in a supported browser, or type a clause.')
    return
  }
  const s = { pcm: new DataView(new ArrayBuffer(sampleRate * seconds * 2)), count: 0, levels: new Float32Array(100) }
  session = s
  setState('opening', 'Waiting for microphone access…')
  try {
    s.context = new AudioContext({ sampleRate })
    await s.context.resume()
    if (session !== s) return
    if (s.context.sampleRate !== sampleRate) throw new Error('Unsupported sample rate')
    await s.context.audioWorklet.addModule('/mic.js')
    if (session !== s) return
    const stream = await navigator.mediaDevices.getUserMedia({audio: { channelCount: 1 }, video: false})
    if (session !== s) {
      stream.getTracks().forEach(track => track.stop())
      return
    }
    s.stream = stream
    s.timer = setTimeout(finish, seconds * 1000)
    s.node = new AudioWorkletNode(s.context, 'pcm')
    s.source = s.context.createMediaStreamSource(stream)
    s.node.port.onmessage = ({data}) => {
      if (session !== s) return
      let peak = 0
      for (const sample of data) {
        s.pcm.setInt16(s.count++ * 2, sample, true)
        if (s.count === sampleRate * seconds) return finish()
        peak = Math.max(peak, Math.abs(sample))
      }
      s.levels.copyWithin(0, 1)
      s.levels[s.levels.length - 1] = Math.sqrt(peak / 32768)
      draw(s.levels)
      if (s.count % (sampleRate / 2) === 0) {
        status.textContent = 'Listening · ' + (seconds - s.count / sampleRate).toFixed(1) + ' seconds left'
      }
    }
    s.source.connect(s.node)
    // The input-only worklet writes no samples to its output.
    s.node.connect(s.context.destination)
    setState('recording', 'Listening · 12 seconds left')
  } catch (error) {
    if (session !== s) return
    release()
    setState('error', error.name === 'NotAllowedError' ? 'Microphone permission denied. Allow access or type your clause.' : 'Could not start the microphone. Check the input device or type a clause.')
  }
}
record.addEventListener('click', () => session ? finish() : start())
document.addEventListener('visibilitychange', () => {
  if (document.hidden && session) {
    release()
    setState('ready', 'Recording cancelled when you left this tab.')
  }
})
window.addEventListener('resize', () => draw(session?.levels))
draw()
display()
