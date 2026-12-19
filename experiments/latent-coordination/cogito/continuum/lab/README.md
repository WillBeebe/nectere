# Cogitamus voice lab

[Open on this Mac](http://127.0.0.1:8179/) and press **Run example**. Atlas hears “My keys are in the green bag.” Lumen hears “My keys are in the red box.” Nova hears neither. All three hear the same question. Their answers are computed live from the audio. The three packaged inputs are synthetic speech, with no recorded responses. The example plays all three replies in sequence unless **Hear** is set to **None**. Use **Return to my session** to recover your own panel.

## Record a turn

Choose listeners using the checks on their cards. Press **Start talking** and wait for the microphone indicator. Say “My keys are in the green bag.” Leave Atlas selected and pause the other two. Say “Actually, the bag is in the car.” Select everyone and ask where the keys are. Try “How do you know?” Watch for tentative answers while speaking. A short prefix can be wrong. Only the recognizer’s final transcript can change the selected memories.

**Pause** controls how much detected silence ends a live microphone turn. Start at 160 ms for quick responses. Increase it for deliberate pauses or corrections. Press **Finish turn** to end early or Escape to cancel. **Hands-free** automatically reopens the microphone after the last spoken reply. A microphone turn ends after at most a minute. Only the first selected mind speaks by default. Play the others individually with their speaker buttons, or choose **All in turn**. The models evaluate in parallel and replies play in order.

**Make audio** generates a synthetic utterance locally with Kokoro. Choose the input voice, edit the sentence, and press **Play & test**. Download the last generated input via **WAV**. **Open clip** accepts a browser-decodable audio file up to 16 MB and 59 seconds. Both paths play the whole input in real time before finishing the turn, so trailing silence in a file counts toward delay. Only sound enters the recognizer. Fast replies use [local formant speech](../quickvoice/README.md), which sounds more robotic than Kokoro.

## Inspect a turn

Open the session log to inspect successive transcripts and individual answers. **Export JSON** includes words, answers, selection, measured timings and the model fingerprint. Treat that download as personal data. The page shows the most recent 40 log entries and exports all turns in the active session.

- **First words** measures the time from input start to the browser receiving the first nonempty hypothesis.
- **First interpretation** measures the first response with an operation other than uncertain or clarify from any selected listener. It may be a wrong early guess. A turn with only abstentions has no interpretation time.
- **Final after speech** ends when the browser receives the final reactions. **Voice after speech** ends at the scheduled onset of the first reply, including its leading silence up to the first sample above 1% amplitude. Both start at the last frame marked active by the voice detector. They exclude physical output latency and can miss acoustic or microphone delays.
- **Card time** covers one worker’s snapshot, intent, grammar and graph operation. The exported `panelUs` includes the parallel work and coordination. Neither includes speech recognition, network, rendering or playback. The export also separates per-packet recognition and round trip timings.

## Local replay

A headless Chrome run used the [same synthetic input](web/sample0.wav) on this Mac for every turn. To reproduce the input, use `ffmpeg -i web/sample0.wav -af apad=pad_dur=2 -ar 48000 green.wav`. Start a temporary browser with a simulated microphone and that WAV. In a fresh tab for each turn, use all three listeners and the first spoken reply. The pause order in milliseconds was 160, 320, 640, 320, 640, 160, 640, 160, 320. Repeat with a broader set of real speakers before choosing a production default.

| Pause | Median final | Median scheduled voice | Scheduled voice range |
|---|---|---|---|
| 160 ms | 217 ms | 241 ms | 226–285 ms |
| 320 ms | 370 ms | 390 ms | 387–396 ms |
| 640 ms | 695 ms | 717 ms | 715–741 ms |

[All nine turns](pause-results.json) recovered the green-bag sentence and each listener selected save. This is a timing check on one repeated phrase. Natural pauses, corrections, noisy rooms and open conversation accuracy remain unmeasured. In the compact replay file, `first`, `firstMeaning` and `end` are measured in milliseconds from input start. `final` and `voice` are milliseconds after the detected end. `graphUs` is the final panel duration in microseconds.

### What the early answer got wrong

The [longer synthetic turn](long-turn.json) gave each listener two facts in one utterance. The partial at 1,704 ms suggested “The keys are in the green.” At 2,024 ms it correctly proposed the green bag. The detector's last active speech frame was at 3,340 ms. All three minds held zero new facts during the previews. At 3,724 ms they each accepted both links, from the keys to the bag and from the bag to the car.

One loaded background run took 4,692 ms to schedule the green-bag reply and picked up the beginning of a second sentence from the looping input fixture. The lab now drops queued microphone packets beyond the first detected endpoint. On the development Mac, the running service also uses the interactive process class for the current login. One final browser replay measured 221 ms to the final answer and 245 ms to scheduled voice. Under an injected 3.5-second delay the lab still accepted only the first sentence. Delays remain load-sensitive. In a separate hands-free check with simultaneous lab work, final answers took 2,330 ms and 233 ms. Recognition and custom neural input generation share a worker. Avoid generating other clips during latency measurements.

## Isolation and startup

The [panel](../roundtable/README.md) uses one [frozen intent network](../../../../../cogitamus/meaning/README.md), Go and Fari memory operations, and three independent session states. It has no general dialogue model, cloud inference, or access to the [personal preview](../README.md) banks. All listener states are temporary. Reset or reload clears the visible session. The server also expires idle rooms after about an hour and limits a room to 1,000 completed turns. Raw microphone data is processed in memory. No microphone recordings or conversation logs are automatically saved.

Start `./run.sh` from this directory using the [local speech setup](../voice/README.md). The lab binds to 127.0.0.1 only. On the development Mac, stop the login-session instance with `launchctl remove local.cogitamus.voicelab` before starting a replacement. The ordinary personal preview remains on port 8178. Run offline checks with

```sh
go test -race -count=1 -mod=readonly . ../roundtable ../voice ../quickvoice
go vet -mod=readonly . ../roundtable ../voice ../quickvoice
```

The [streaming adapter](../voice/stream_test.go) also has optional real-model checks using synthesized speech. The browser sends 16 kHz mono PCM16 in 80 ms packets. The service rejects missing or reordered packets. Each new hypothesis is evaluated on a snapshot and discarded. Only the final request can commit.
