# Experimental 1,000-sequence runner

Use a new scratch folder on Elora with the same parent and files as the 100-sequence benchmark. Place `engine`, `build`, `qwen.gguf`, `language.py` and the original runner `batch` in the scratch folder. Its parent must contain the validated `batch.cpp`, `run.py` and `world.py`. Use the pinned llama.cpp source and existing matching CUDA/GGML binaries. Run the 100-sequence benchmark once before comparing timings.

Copy `build.py`, `runner.py` and `verify.py` into a new private subdirectory such as `wide-build/`. Reserve the name `wide` for the executable symlink. Run these commands from inside that private subdirectory with an idle GPU. The scripts build an isolated copy of the llama library using up to six compiler processes. They leave the original libraries, sources and services unchanged.

```sh
umask 077
helper=$PWD
python3 -Bu build.py
python3 -Bu runner.py
cd ..
python3 -Bu language.py --wide
python3 -B language.py verify --wide
python3 -B "$helper/verify.py"
```

The private build raises `LLAMA_MAX_SEQ` from 256 to 1,024. A second specialized library allocates exactly 64 positions for each of 1,000 split KV streams with non-flash attention. The context padding change applies only when `n_ctx = 64000` and `n_seq_max = 1000` and Flash Attention is disabled. Attention histories remain isolated. This specialization is for tightly bounded model probes. Longer prompts require a different memory budget.

Each active sequence advances once per prompt position. Sorting by length keeps the active IDs contiguous while shorter sequences finish. Original caller order is restored before output. Every stream must still have its original position zero and final position available at the end of the call. The test checks all 1,000 digit-copy controls both before and after the reader panel. All readers share one GPU and one set of weights. Their IDs can be resident simultaneously while the GPU processes successive decode calls.
