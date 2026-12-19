# Cogitamus voice lab

[Listen to both voices](replay/index.html) or open the [natural](replay/natural.mp3) and [fast](replay/fast.mp3) recordings. The offline player lets you switch voices at the current line. It uses the actual answers to synthetic speech, with edited pauses.

Choose **Follow the keys** for a live comparison. Atlas and Lumen hear the first clue. Only Atlas hears that the bag is in the car. Everyone hears the question. After the replies, try asking “How do you know?” to compare the evidence each listener can cite. Choose **Return to my session** for your original panel.

[Open on this Mac](http://127.0.0.1:8179/) and press **Run example**. Atlas hears “My keys are in the green bag.” Lumen hears “My keys are in the red box.” Nova hears neither. All three hear the same question. Their answers are computed live from the audio. The three packaged inputs are synthetic speech, with no recorded responses. The example plays all three replies in sequence unless **Hear** is set to **None**. Use **Return to my session** to recover your own panel.

## Record a turn

**Review facts** starts on for microphone input. After a readback, say “Yes” to save or “No” to skip. With Hands-free off, press **Start talking** again for the answer. When review is off, the familiar parser can save facts directly. Learned location proposals always require confirmation. The file examples use their original flow.

Try “I tucked my festival pass inside the leather pouch.” Confirm it, then ask “Any idea where my festival pass went?” The session log labels the small reader and the larger local interpreter. [See the comparison](paraphrase/README.md) or open **Speech study** in the footer.

The optional local interpreter takes a bare numeric loopback or private tailnet HTTP origin in `COGITAMUS_INTERPRETER_URL` and an installed, local Ollama model name in `COGITAMUS_INTERPRETER_MODEL`. Use a model with structured JSON output and support for disabling thinking. Leave the URL unset for the native path alone. The server sends just the current final text for unresolved cases and disagreements. No model is updated from user audio or transcripts.

Try “These are my keys.” The selected minds ask where the keys are. Reply “In the green bag.” Then ask “Where are they?” This [spoken turn adapter](../../../../../cogitamus/recall/spoken.go) recognizes a short English introduction and a location fragment on the next turn. The introduction changes the topic without saving a fact. The ordinary parser, reference resolution and Fari policy handle the location. Use distinctive names like “house keys” and “car keys” for two objects. The lab has no camera or pointing input.

You can also start with “And green keys are in the bag.” Then ask “Where are my keys?” The transcript stays intact on screen. The spoken adapter removes conversational openings such as “And” or “Okay, so” before interpreting the turn. Previously, a leading “and” triggered the check for an unsupported conjunction and every listener returned an empty result. The [three-listener regression](../roundtable/panel_test.go) checks that the final turn saves one fact per listener, that “green” qualifies the keys, and that adding red keys makes “Which keys?” a necessary clarification. Give a separate location for each item. “Red and green keys are in the bag” remains ambiguous.

Choose listeners using the checks on their cards. Press **Start talking** and wait for the microphone indicator. Say “My keys are in the green bag.” Leave Atlas selected and pause the other two. Say “Actually, the bag is in the car.” Select everyone and ask where the keys are. Try “How do you know?” Watch for tentative answers while speaking. A short prefix can be wrong. Only the recognizer’s final transcript can change the selected memories.

**Pause** controls how much detected silence ends a live microphone turn. The default is 1.6 seconds. Try 800 ms for short commands or select **Manual** for deliberate pauses and corrections. Press **Finish turn** to end early or Escape to cancel. **Hands-free** automatically reopens the microphone after the last spoken reply. A microphone turn ends after at most a minute. Only the first selected mind speaks by default. Play the others individually with their speaker buttons, or choose **All in turn**. The models evaluate in parallel and replies play in order.

**Make audio** generates a synthetic utterance on the lab host with Kokoro. Choose the input voice, edit the sentence, and press **Play & test**. Download the last generated input via **WAV**. **Open clip** accepts a browser-decodable audio file up to 16 MB and 59 seconds. Both paths play the whole input in real time before finishing the turn, so trailing silence in a file counts toward delay. Only sound enters the recognizer. **Voice** selects [formant speech](../quickvoice/README.md) for fast replies or Kokoro for more natural speech.

## Complete English turns

Microphone input uses gain limited to 16×. With the optional offline models, Silero decides which frames contain speech and Zipformer previews the text. Parakeet decodes the entire turn once at the end, including punctuation. The final response adds `recognizer` and `language` to the transcript and per-mind operations. Empty turns and partial guesses never write memories. See [recorded speech and noise comparisons](replay/checkmic/README.md) for the accuracy and speed tradeoff.

Set `COGITAMUS_SPEECH_MODELS` to a directory containing `silero_vad.onnx` and the extracted `sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8` directory. The private run used sherpa-onnx 2.0.4, NumPy, and ONNX Runtime on CPU in the existing voice environment. Verify the two [sherpa-onnx release assets](https://github.com/k2-fsa/sherpa-onnx/releases/tag/asr-models) before extracting.

```text
9e2449e1087496d8d4caba907f23e0bd3f78d91fa552479bb9c23ac09cbb1fd6  silero_vad.onnx
6fc4426b54aa549a0019b8a75b8dea59164e71790a37ac56a045ad57f915f714  sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8.tar.bz2
```

[Silero VAD](https://github.com/snakers4/silero-vad) uses the MIT license. NVIDIA’s [Parakeet TDT 0.6B v2](https://huggingface.co/nvidia/parakeet-tdt-0.6b-v2) uses CC BY 4.0. The sherpa-onnx project converted and quantized the weights. No weights are distributed here. With the directory unset, the original streaming engine handles both previews and finals.

### Optional transcription API

To offer an additional provider, configure `COGITAMUS_TRANSCRIPTION_URL` with an exact HTTPS multipart transcription endpoint and set `COGITAMUS_TRANSCRIPTION_TOKEN` in the server environment. Set `COGITAMUS_TRANSCRIPTION_MODEL` only to override the provider default. No credential goes to the browser. The **Speech** selector appears only when configured and starts on local processing. Choosing **External API** sends the completed voiced microphone turn as a WAV with English language requested. The provider may process or retain it under its own terms and may charge for the request. Examples, audio uploads, previews and room history stay local. If the request fails the lab leaves memory unchanged. There is no automatic retry.

## Inspect a turn

Open the session log to inspect successive transcripts and individual answers. **Export JSON** includes words, answers, selection, measured timings and the model fingerprint. Treat that download as personal data. The page shows the most recent 40 log entries and exports all turns in the active session.

- **First words** measures the time from input start to the browser receiving the first nonempty hypothesis.
- **First interpretation** measures the first response with an operation other than uncertain or clarify from any selected listener. It may be a wrong early guess. A turn with only abstentions has no interpretation time.
- **Final after speech** ends when the browser receives the final reactions. **Voice after speech** ends at the scheduled onset of the first reply, including its leading silence up to the first sample above 1% amplitude. Both start at the last frame marked active by the voice detector. They exclude physical output latency and can miss acoustic or microphone delays.
- **Card time** covers one worker’s snapshot, intent, grammar and graph operation. The exported `panelUs` includes the parallel work and coordination. Neither includes speech recognition, network, rendering or playback. The export also separates per-packet recognition and round trip timings.

## Comparing private HTTPS with loopback

The [trial record](replay/observations.json) covers 12 fresh browser sessions. The same Chrome client sent the synthetic green-bag clip through a simulated microphone. All 12 transcripts matched and all three listeners saved the fact in each room. We used a 160 ms pause and recorded the first reply. The browser used a fresh room for each trial, with voices in the order fast, natural, natural, fast, fast, natural on each host.

| Host | Voice | Median final | Median scheduled voice | Scheduled voice range |
|---|---|---:|---:|---:|
| Private HTTPS | Fast | 248 ms | 320 ms | 300–391 ms |
| Loopback | Fast | 256 ms | 288 ms | 252–651 ms |
| Private HTTPS | Natural | 245 ms | 1,053 ms | 1,038–1,075 ms |
| Loopback | Natural | 235 ms | 2,380 ms | 1,563–5,023 ms |

One synthetic sentence and three trials per condition cannot establish speed or accuracy for spontaneous speech. The hosts had different hardware and uncontrolled load. Private HTTPS trials ran first. The two recordings in the player come from a separate replay with 280 ms inserted before each reply and 540 ms after each turn. The two statements each include one acknowledgement. The final question includes all three answers.

## Original local replay

A headless Chrome run used the [same synthetic input](web/sample0.wav) on this Mac for every turn. To reproduce the input, use `ffmpeg -i web/sample0.wav -af apad=pad_dur=2 -ar 48000 green.wav`. Start a temporary browser with a simulated microphone and that WAV. In a fresh tab for each turn, use all three listeners and the first spoken reply. The pause order in milliseconds was 160, 320, 640, 320, 640, 160, 640, 160, 320. Repeat with a broader set of real speakers before choosing a production default.

| Pause | Median final | Median scheduled voice | Scheduled voice range |
|---|---|---|---|
| 160 ms | 217 ms | 241 ms | 226–285 ms |
| 320 ms | 370 ms | 390 ms | 387–396 ms |
| 640 ms | 695 ms | 717 ms | 715–741 ms |

[All nine turns](pause-results.json) recovered the green-bag sentence and each listener selected save. This is a timing check on one repeated phrase. Natural pauses, corrections, noisy rooms and open conversation accuracy remain unmeasured. In the compact replay file, `first`, `firstMeaning` and `end` are measured in milliseconds from input start. `final` and `voice` are milliseconds after the detected end. `graphUs` is the final panel duration in microseconds.

### What the early answer got wrong

The [longer synthetic turn](long-turn.json) gave each listener two facts in one utterance. The partial at 1,704 ms suggested “The keys are in the green.” At 2,024 ms it correctly proposed the green bag. The detector's last active speech frame was at 3,340 ms. All three minds held zero new facts during the previews. At 3,724 ms they each accepted both links, from the keys to the bag and from the bag to the car.

One loaded background run took 4,692 ms to schedule the green-bag reply and picked up the beginning of a second sentence from the looping input fixture. That version dropped queued microphone packets beyond the first detected endpoint. The current capture path waits for the recognizer to catch up, then drains captured frames before finalizing. On the development Mac, the running service also uses the interactive process class for the current login. One final browser replay measured 221 ms to the final answer and 245 ms to scheduled voice. Under an injected 3.5-second delay the lab still accepted only the first sentence. Delays remain load-sensitive. In a separate hands-free check with simultaneous lab work, final answers took 2,330 ms and 233 ms. Recognition and custom neural input generation share a worker. Avoid generating other clips during latency measurements.

## Isolation and startup

The [panel](../roundtable/README.md) uses one [frozen intent network](../../../../../cogitamus/meaning/README.md), Go and Fari memory operations, and three independent session states. Recognition defaults to the lab host. The panel has no general dialogue model or access to the [personal preview](../README.md) banks. All listener states are temporary. Reset or reload clears the visible session. The server also expires idle rooms after about an hour and limits a room to 1,000 completed turns. Raw microphone data is processed in memory. No microphone recordings or conversation logs are automatically saved.

Start `./run.sh` from this directory using the [local speech setup](../voice/README.md). The lab binds to 127.0.0.1 only. On the development Mac, stop the login-session instance with `launchctl remove local.cogitamus.voicelab` before starting a replacement. The ordinary personal preview remains on port 8178. Run offline checks with

```sh
go test -race -count=1 -mod=readonly ./... ../roundtable ../voice ../quickvoice
go vet -mod=readonly ./... ../roundtable ../voice ../quickvoice
node --test capture.test.mjs pcm.test.mjs
```

The [streaming adapter](../voice/stream_test.go) also has optional real-model checks using synthesized speech. The browser sends 16 kHz mono PCM16 in 80 ms packets and combines queued packets when the network falls behind. The service rejects missing or reordered packets. Each new hypothesis is evaluated on a snapshot and discarded. Only the final request can commit.

## Optional private HTTPS

The browser uses the device’s native clock. The microphone worklet, its fallback and the clip player share a 16 kHz converter. Capture buffers the first word while the stream opens. A stalled or disconnected microphone releases the track and reports the error. The tests check the time base, frame boundaries and amplitude at 16, 44.1 and 48 kHz. Device permissions and acoustic behavior still need a real phone check.

The default accepts only local requests. For a trusted single-user machine, put Tailscale Serve directly in front of the loopback listener on a dedicated, unused HTTPS port. Set `COGITAMUS_SERVE_LOGIN` to the permitted account login and pass `-serve-origin` with the exact HTTPS origin, including its port and no trailing slash. Private mode requires the Serve identity header on every request and checks the browser origin on writes. It trusts the local machine and depends on Serve replacing client identity headers. Keep the listener on loopback. Never use Funnel or a generic forwarding proxy for this configuration.

For a relocated binary, set `VOICE_PYTHON` to the interpreter, `COGITAMUS` to the speech checkout containing `lab/talk`, `COGITAMUS_VOICE_DIR` to the six verified model files and `COGITO_LIVE_SPEECH` to the absolute path of [live/speech.py](../../live/speech.py). Microphone audio and test clips go to that machine. The browser requests microphone access only when a microphone turn starts.
