# Listening while someone changes their mind

[Hear the late correction](warm/late-fix.wav) · [Real-time results](warm/results.json) · [Fresh-process comparison](cold/results.json) · [Native Fari sound](native/README.md) · [Wire sizes](context/README.md)

**The listener could prepare an answer before the speaker finished. The hard part was deciding when to speak.** On ten synthetic requests the correct complete pair first appeared and stayed correct a median 120 ms before the end of speech. With 800 ms of quiet before committing, the first audible reply samples were available for playback a median **828 ms after speech ended**. These are local software timings with two synthetic English voices, a restricted grammar and a three-way choice. No microphone, speaker playback, open-ended dialogue, network service or paid API was involved.

## What happened in the recording

The speaker says the first number is one and the second is two. After a 640 ms pause she says “No, make that seven.” The same [frozen listener](../lessons/README.md) has already received four signed Fari examples from two teachers. Its weights stay fixed.

| Time into the clip | State of the tentative answer |
|---:|---|
| 2.58 s | The recognizer has (1,2). The listener prepares route 0. |
| 3.58 s | “No” invalidates that answer. No action has been sent. |
| 4.78 s | The corrected pair (1,7) produces route 1. |
| 4.88 s | Last above-threshold input frame ends. |
| About 5.71 s | The reply “Route one” is available to play. |

This [WAV](warm/late-fix.wav) reconstructs the input, measured wait and synthesized answer. It is generated speech. The state is maintained by the streaming recognizer and a small parser. The neural listener selects a route whenever a complete pair becomes available. It has no direct speech recognition or general conversation capability. Its reply is rendered by a fixed template and the operating system's voice.

## How long should the system wait?

We used five scripts, each voiced by Samantha and Karen. They included a 1.1 s pause after an incomplete request, and corrections after 200, 380 and 640 ms. Only a complete provisional pair starts the normal end-of-turn policy. Partial requests get up to 1.6 s of silence. This avoids interrupting a long pause mid-request.

| Required quiet after a complete request | Correct and complete | Premature replies |
|---|---:|---:|
| 240 ms | 6 / 10 | 4 |
| 480 ms | 8 / 10 | 2 |
| 800 ms | 10 / 10 | 0 |

The shorter waits used causal replay at accelerated speed. Only the 800 ms condition was paced in wall time. Input arrived as 20 ms blocks of 16 kHz mono PCM. The recognizer saw no future samples, gold values or end markers. The input clips were trimmed to blocks with root mean square amplitude at least 140 on the signed 16-bit scale. That same fixed gate ran online. The timing origin for response latency is the end of the final active input block. “Stable” is a retrospective measurement of the first uninterrupted correct pair. The system cannot know that no correction is coming. Timing resolution for recognition is one block.

| Median on the ten paced cases | Fresh process and complete output file | Resident streaming voice |
|---|---:|---:|
| End of speech to committed decision | 809 ms | 811 ms |
| Decision to available audio buffer | 722 ms | 12 ms |
| End of speech to estimated audible reply onset | 1,533 ms | 828 ms |

The [first version](stream.py) launches macOS say and reads a complete WAV for each reply. The [resident version](voice.swift) prewarms AVSpeechSynthesizer with “Ready” once, streams each new phrase and times the first buffer above the amplitude gate. The estimate includes any quiet samples inside that buffer. It excludes device buffering, acoustic propagation, setup, the earlier signed teaching exchange and all communications after the decision. Each column is a separate run. Medians of components need not sum to the median total. Both versions saw the same input hashes. The longest feed delay was about 10 ms.

**What I would try next.** Treat every tentative answer as revocable. Start synthesis speculatively on stable inputs, keep output muted, and drop it on a correction. Compare explicit end-of-turn cues, fixed quiet and an adaptive policy on unfamiliar speakers, background noise and pauses longer than 800 ms. Hold the interruption rate fixed and measure time to first *correct*, audible reply. Include a refusal path for out-of-grammar input. The current audio sample does not establish that 800 ms is optimal.

## A Fari token, a text token and a context window

A Fari v1 wire token is an unsigned 16-bit value. A shared vocabulary gives it meaning. Our lesson vocabulary spells (x, y, route) with three values. Text mode in Nectere uses one token per UTF-8 byte. A different vocabulary can pack two of these tiny triples into one value because 192 × 192 = 36,864 fits in 16 bits. Both parties must know the mapping. Decoding restores the full lesson.

| Same four examples | Unit count | Unframed bytes |
|---|---:|---:|
| English sentences | 40 text tokens | 75 UTF-8 bytes |
| Compact JSON | 25 text tokens | 33 UTF-8 bytes |
| Fixed-width decimal digits, agreed schema | 4 text tokens | 12 UTF-8 bytes |
| Literal Fari triples | 12 Fari tokens | 24 bytes as uint16 values |
| Packed Fari pairs, experimental | 2 Fari tokens | 4 bytes as uint16 values |

The [text counts](bpe.json) use tiktoken 0.14.0 with o200k_base and no chat wrappers. The [wire comparison](context/results.json) signs and reopens each message. Text and Fari tokens are different computational units. No row charges for prior knowledge of the vocabulary. The numbers do not predict a general LLM speedup.

**On the wire, grouping mattered more than packing.** Four original signed lesson frames occupied 764 bytes. Two signed frames with identical literal data grouped by author used 394. Packing the two frames reduced that to 380. Four English frames over the same Fari text adapter used 1,172 bytes. Grouping gives up separate citations for individual lessons. These counts include signed framing and exclude Comlink transport.

**What can fit?** The [v1 stream](../../../../fari/README.md) permits 4,096 tokens per frame and 65,536 per assembled utterance, subject to envelope and other protocol bounds. With three tokens per record that is room for 1,365 or 21,845 complete triples, respectively, before any extra application fields. These are delivery limits. Our current [neural listener](../lessons/model.py) consumes four examples plus the current pair. It cannot attend over 65,536 tokens. A separate history can span many utterances if the runtime preserves them. Retrieval and testing determine how much of that history will be usable.

**Native audio is a third representation.** The [Fari WAV codec](native/README.md) uses 8 ms per 16-bit payload token, or 125 per second. The three-token lesson occupied 24 ms and a one-token answer 8 ms. The four literal lessons would take 96 ms, or 16 ms using the experimental packed pairs, excluding framing. These are exact digital waveforms. Their timing does not measure intelligibility through a room or the duration of natural speech.

## Reproduce

From this folder on a Mac with the named voices installed, cached Go dependencies, uv, and the Swift toolchain, generate new results in fresh directories. No input is recorded or played. The two paced runs take real time. Timings and speech models may vary.

```sh
./run.sh "$(mktemp -d)" --paced
VOICE_MODE=warm ./run.sh "$(mktemp -d)" --paced
python3 check.py
GOPROXY=off go test -mod=readonly -count=1 ./context
uv run --no-project --python 3.12 --with tiktoken==0.14.0 python -B tokens.py | diff -u bpe.json -
```

[check.py](check.py) verifies the saved results including both timing runs, input hashes, checkpoint, token accounting and example durations. The [native diagnostic](native/run.sh) uses the adjacent Fari checkout. No language model or user speech is sent to a service.
