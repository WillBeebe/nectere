# Cogitamus · Conversation lab

[Open on this Mac](http://127.0.0.1:8174/) · [Hear a 34-second dialogue](demo/conversation.wav) · [Follow the Fari tokens](demo/trace.json)

Tell Cogitamus where you put something. Move its container. Ask the same question again. The microphone, speech recognition, signed messages, memory and spoken replies all run on this Mac.

## Try a conversation

Choose **Try a conversation** to run six spoken turns with two synthetic voices. The recognizer receives a recording on every turn. The third and fifth prompts are identical WAV files. Try continuing the conversation yourself.

| Say this | What to listen for |
|---|---|
| “My keys are in the blue bag.” Then “The blue bag is in the kitchen.” | Two facts appear in memory. |
| “Where are my keys?” | The answer links your keys to the bag and the kitchen. |
| “Actually, the bag is in the office.” Then “Where are my keys?” | The keys move with the bag. |
| “How do you know?” | The previous answer is explained with the two current facts. |
| “The red bag is in my car.” Then “Where is the bag?” | It asks which bag. “The red one” answers the pending question. |
| “I put my phone on the desk.” Then “What is on my desk?” | It distinguishes on, under, beside and in. |
| “My name is Sam.” Then “My favorite color is green.” | Try “What do you remember about me?” or correct a fact. |

**Press to talk** captures one sentence. Pause for about 800 ms to send, or press again. **Start hands-free** listens again after each response. It stops on request, five seconds without speech, an error or a hidden tab. Each recording has a ten-second cap. This is turn-taking, so wait for the mic indicator before speaking. Typing is useful for separating recognition mistakes from memory mistakes.

The demo starts a fresh conversation. **Reset** removes the page history and shuts down that conversation's local process, including both Fari endpoints. “Forget my keys” removes the current location. “Forget everything” clears the working facts while earlier turns remain visible. The page keeps playable audio in memory until reset or close. The loopback service keeps no request log or user speech files. Sessions expire after 30 idle minutes and are limited to 200 turns.

## What is native to Fari

1. [Speech input](speech.py) accepts mono 16 kHz PCM16. A local Sherpa-ONNX transducer produces English text. An [English adapter](english.py) parses a bounded set of phrases and assigns conversation-local numeric identifiers. It also converts variants such as “colour” and “color” to the same topic.
2. The [Go peer](mind.go) receives only 16-bit symbols. Both directions pass through Fari's score WAV encoder and decoder and two signed Fari v1 stream replicas. The peers check the sender, sequence, payload, reference, frame ID and matching history root. The page shows the first 16 characters of the root. The signature attests to the packet. A misheard word can still be signed.
3. The peer holds up to 64 location edges and 64 attributes. It follows edges, handles focus, rejects cycles, revises facts and retains the supporting chain for an explanation. A question with competing candidates triggers a **which** frame. The answer must use **clarify** with a reference to the pending question. A new unrelated request expires that choice. A spoken query about an unknown object can prompt a choice when a known subject differs by a single speech sound. The user makes the choice.
4. [The memory reader](pointer.go) is a new 17-coefficient perceptron over signed products of query and key bits. [Training](fit.py) used matches and single-bit differences. The build embeds [frozen weights](pointer.json) and startup checks every one of the 65,536 possible bit-difference patterns. A dictionary lookup solves the same addressing problem exactly. The graph traversal, English grammar and dialogue rules are programmed. The [earlier routing listener](../lessons/README.md) remains a separate experiment.
5. The verified answer symbols select a sentence structure. The English adapter supplies the corresponding names, and local Kokoro generates a new 24 kHz waveform. No external language model chooses the answer. The English transcript and sentence renderer are still present. Direct acoustic-to-meaning learning and unrestricted dialogue remain research goals.

For example, the recorded exchange gives the keys, bag, kitchen and office IDs 100, 101, 102 and 103. The location question is always `[2,100]`. The recovered answer changes from `[102,100,101,102]` to `[102,100,101,103]`. The first number is the reply type. The remaining numbers trace the location chain.

## Evidence

In the final 78 synthetic turns the recognizer got the words exactly right on 63 after ignoring punctuation and case. **76 produced the same reply and memory contents as typed input**. One “phone” became “foam” and led to a clarification. A speaker's “car” became “cur” in a contents question and the lab failed to find the stored object. The sound-alike check currently covers subjects in location questions. It does not cover every kind of reference.

Median time from a complete clip to a synthesized answer was 966 ms on this Mac. Measured separately, the medians were 53 ms for recognition, 0.64 ms for the signed conversation and 900 ms for speech output. Generated audio can vary between runs. These figures describe the laboratory examples only.

- [Synthetic replay](evaluation.json) compares five short conversations across three synthesized questioners against the same turns through the typed path. It compares the full rendered answer, locations and attributes. Recognition mistakes can affect later turns. Matching the typed outcome checks consistency with the parser, not general factual accuracy. The [first pass](first-pass.json) informed the spelling fixes, audio lead-in and clarification handling, so this is a development panel. The timing columns cover local recognition, the signed exchange and synthesis before playback. They exclude recording, waiting for silence, device I/O and model startup.
- [Human recording checks](human-check.json) use three public questions in isolation, with facts supplied separately. The identical recording about keys runs once before and once after a location change. The output voice is synthesized in each test. These are a few examples. No live Mac microphone, spontaneous human dialogue or noisy-room accuracy was tested.
- [Regression tests](test_talk.py) cover corrected locations, pronouns, nested relations, clarification, memory isolation, unsupported input, forgetting, speech and the local HTTP API.

## Run locally

Run from this folder on the Mac with the existing Go cache, sibling Fari checkout and Mothers voice environment. The launcher uses the cached models in `~/Library/Caches/mothers/voice-v1`. Set `FARI_WIRE` or `VOICE_PYTHON` to override the module directory or interpreter. No training or download is required to use the lab on this machine.

```sh
./run.sh
./run.sh test
./run.sh demo
./run.sh evaluate
python3 -B fit.py | diff - pointer.json
```

The first command runs the server. Use a separate terminal for the others. The optional human checks use ffmpeg and run when `TALK_HUMAN` points to a directory with the original MP3 files named as in [the report](human-check.json). The evaluator verifies each SHA-256. No third-party human recordings are distributed here.

## Human audio credits

The three questions come from Tatoeba. [CK's recording](https://tatoeba.org/en/sentences/show/659935) has [CC BY-NC-ND 3.0](https://creativecommons.org/licenses/by-nc-nd/3.0/) terms and [ManyThings attribution](http://www.manythings.org/tatoeba). The other recordings are by [Them](https://tatoeba.org/en/sentences/show/8017389) and [rul](https://tatoeba.org/en/sentences/show/3792839) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The sentences by Eldad, OsoHombre and shekitten respectively have [CC BY 2.0 FR](https://creativecommons.org/licenses/by/2.0/fr/) terms. Original files were decoded to mono PCM in memory for local testing. The demo WAV uses generated voices throughout.
