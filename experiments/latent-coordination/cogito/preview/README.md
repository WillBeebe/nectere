# Cogito voice lab

[Open the private preview](https://cogito-voice-lab.qwzs5whp9n.chatgpt.site) · [Frozen listener](core/README.md) · [Digit pilot](../ear/README.md) · [Listening experiment](../audio/README.md) · [Learned rule](../lessons/README.md)

Say or type **three and seven**. Cogito answers “Route two.” Start a new turn with **actually, make that one**. It keeps the first number, revises the second and responds “Route one.” It has a bounded English vocabulary and three possible spoken replies. In this example world the first number crossing 2 adds one and the second reaching 7 adds one. The network infers the route from examples. The website does not execute any action on that prediction.

## What runs where

- **Start talking** asks the [browser speech service](https://developer.mozilla.org/en-US/docs/Web/API/SpeechRecognition) for an English transcript. Availability depends on the browser. Speech may reach the browser's service provider. Interim transcripts update the tentative result. Once the recognizer finalizes a complete pair, the app allows 800 ms for revisions after the last result. Partial pairs receive 1.6 seconds and can be completed on another turn. Stop cancels the turn. The 20-second session limit ends listening.
- **Try on-device recognition** uses the [7,879-parameter classifier](../ear/ear.mjs). The microphone starts only on Record digit. Each trial collects two seconds of mono audio and resamples it to 16 kHz. The browser measures the feature extraction and classifier time after resampling. Each digit requires explicit confirmation, including guesses that pass the confidence gate. Test with a synthetic voice runs a real inference on a saved “three” without opening the microphone.
- **Try a sample** plays a synthetic speaker alongside a timed transcript from the earlier PocketSphinx experiment. The transcript is replayed. The decision is recomputed as the speaker changes her mind. The earlier [120 ms lead](../audio/README.md) was measured retrospectively on ten scripted clips. It means the correct pair was stable a median 120 ms before the last voiced frame. A later correction could still invalidate a guess. It is not an estimate of live browser latency.
- **Decisions** use the same 2,459-parameter frozen checkpoint in the browser and on the server. The page sends a normalized pair and four examples encoded in two 16-bit Fari values to its own endpoint. Microphone audio and raw transcripts are excluded. If the request fails or the answers disagree, the page identifies the local fallback. The app retains conversation state only in the tab. The reply plays one of three synthetic WAVs, with no external speech generation call.
- **Packing** uses a shared experimental vocabulary. Four triples take 12 literal Fari values or two packed values, a sixfold reduction in payload. JSON wrapping, identity and framing change the byte count. See the [signed measurements](../audio/context/README.md). The HTTP demo uses lesson values from that experiment and does not sign, verify or persist new mesh frames.

## Local use and verification

From this directory on a recent Node.js runtime, run the following. No npm install or real API key is needed.

```sh
node core/test.mjs
node --test *.test.mjs
node server.mjs
```

Open [the loopback site](http://127.0.0.1:8787/cogito/). The server binds to 127.0.0.1. Set PORT to use another port. The owner-only hosted preview has a built-in API tester. A normal SDK client can use the local server without copying browser credentials.

```python
from openai import OpenAI
client = OpenAI(base_url="http://127.0.0.1:8787/v1", api_key="local-placeholder")
model = client.models.list().data[0].id
messages = [{"role":"user", "content":"three and seven"}]
response = client.chat.completions.create(
    model=model, messages=messages, extra_body={"fari_packed":[4657,3478]}
)
print(response.choices[0].message.content)  # Route two.
messages.append({"role":"user", "content":"actually, make that one"})
for chunk in client.chat.completions.create(model=model, messages=messages, stream=True):
    print(chunk.choices[0].delta.content or "", end="")  # Route one.
```

This endpoint implements model discovery and a text subset of [Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create/). Each request provides its own history. The server processes user turns, ignoring system, developer and assistant text. Streaming emits one complete decision in SSE framing. This implementation does not use an OpenAI-hosted model or expose a realtime audio API.

## Handoff for the Cogitamus site

Run `node export.mjs /absolute/path/to/a/new/directory` from this folder. It creates a clean bundle with only the public client and the stateless Fetch handler. The script refuses to overwrite an existing directory. No domain, site repository or publishing configuration is changed.

1. Mount the exported `public/cogito/` at `/cogito/`. Serve the index at that URL, with a canonical trailing slash or explicit `/cogito/index.html`, so relative assets resolve. Ensure the host serves .mjs as JavaScript and .wav as audio/wav. Link the Cogito subpage from the main Cogitamus navigation.
2. Put the exported `lib/cogito/` on the server. Route GET /v1/models and POST /v1/chat/completions to the exported `handle(request)` in `lib/cogito/api.mjs`. With a root Next.js App Router layout the files can be as small as these two separate exports.

```js
// app/v1/models/route.js
export { handle as GET } from "../../../lib/cogito/api.mjs"
```

```js
// app/v1/chat/completions/route.js
export { handle as POST } from "../../../../lib/cogito/api.mjs"
```

3. Keep the preview private until ready. Before any public rollout, review endpoint access, request limits, logging, rights for the bundled synthetic voices, the displayed privacy notice and any existing /v1 routes. Use HTTPS for microphone access. Test real speakers and a denied microphone on target devices. Confirm that closing the on-device dialog ends capture.
4. Check the two example turns, sample correction, reset, mute, keyboard entry, both synthetic and live digit recognition, and the API panel. The synthetic sample should provisionally choose zero, retract it on “no”, then answer one. A synthetic clip passing this test establishes no real-speaker accuracy.
