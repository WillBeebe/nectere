"""Compile an isolated 1000-stream Qwen3 runner. Use after build.py."""
from pathlib import Path
import subprocess


def change(s, old, new):
    assert s.count(old) == 1, old
    return s.replace(old, new)


def main():
    # Qwen3 on this pinned engine uses ordinary non-flash attention with
    # n_pad=1, and get_n_kv clips to the actual number of allocated cells.
    # Leave the stock rounding in place for every other configuration.
    context = Path("local/src/llama-context.cpp").read_text()
    old = "cparams.n_ctx_seq = GGML_PAD(cparams.n_ctx_seq, 256);"
    replacement = """if (cparams.n_seq_max == 1000 && cparams.n_ctx == 64000 &&
                !cparams.flash_attn && !cparams.auto_fa) {
            cparams.n_ctx_seq = GGML_PAD(cparams.n_ctx_seq, 64);
        } else {
            cparams.n_ctx_seq = GGML_PAD(cparams.n_ctx_seq, 256);
        }"""
    Path("context64.cpp").write_text(change(context, old, replacement))
    flags = ["-O2", "-DNDEBUG", "-fPIC", "-DGGML_BACKEND_SHARED", "-DGGML_SHARED",
             "-DGGML_USE_CPU", "-DGGML_USE_CUDA", "-DLLAMA_BUILD", "-DLLAMA_SHARED",
             "-Dllama_EXPORTS", "-Ilocal/src", "-I../engine/include", "-I../engine/ggml/include"]
    subprocess.run(["c++", *flags, "-c", "context64.cpp", "-o", "context64.o"], check=True)
    objects = sorted(p for p in Path("local/obj").rglob("*.o") if p.name != "llama-context.o")
    assert len(objects) > 100
    lib = str(Path("../build/bin").resolve(strict=True))
    subprocess.run(["c++", "-shared", "-Wl,-soname,libllama-split64.so", "-Wl,-z,defs",
                    "-o", "local/libllama-split64.so", "context64.o", *objects, "-L" + lib,
                    "-Wl,-rpath," + lib, "-lggml", "-lggml-cpu", "-lggml-cuda",
                    "-lggml-base"], check=True)
    code = Path("../../batch.cpp").read_text()
    code = change(code, "constexpr int clients = 100;", "constexpr int clients = 1000;")
    code = change(code, 'argc == 2 || argc == 3, "usage: batch MODEL.gguf [256|512]"',
                  'argc == 2, "usage: wide MODEL.gguf"')
    code = change(code, "const int slots = argc == 3 ? std::stoi(argv[2]) : 256;",
                  "constexpr int slots = 64;")
    code = change(code, 'check(slots == 256 || slots == 512, "invalid sequence capacity");',
                  'check(llama_max_parallel_sequences() == 1024, "wrong library");')
    code = change(code, "cp.n_seq_max = clients;", "cp.n_seq_max = clients; cp.kv_unified = false;")
    code = change(code, "auto mem = llama_get_memory(ctx);", """
    check(llama_n_seq_max(ctx) == clients && llama_n_ctx_seq(ctx) == slots &&
          llama_n_ctx(ctx) == clients * slots, "unexpected context geometry");
    auto mem = llama_get_memory(ctx);""")
    code = change(code, 'json{{"positions", llama_n_ctx(ctx)}',
                  'json{{"max_seq", llama_max_parallel_sequences()}, {"positions", llama_n_ctx(ctx)}')
    # Sort by length so the active sequence IDs stay contiguous even at
    # the tail of each prompt. Restore the caller's order before returning.
    code = change(code, "std::vector<json> rows(inputs.size());", """
        std::vector<size_t> order;
        for (size_t i=0; i<inputs.size(); ++i) order.push_back(i);
        std::stable_sort(order.begin(), order.end(), [&](size_t i,size_t j) {
            return inputs[i].size() > inputs[j].size();
        });
        auto unsorted = std::move(inputs);
        inputs.clear();
        for (auto i:order) inputs.push_back(std::move(unsorted[i]));
        std::vector<json> rows(inputs.size());""")
    code = change(code, "        }\n        flush();\n        for (const auto &row : rows)", """
            if (inputs.size() == clients) flush();
        }
        flush();
        size_t live = 0;
        std::vector<json> restored(inputs.size());
        for (size_t i = 0; i < inputs.size(); ++i) {
            check(llama_memory_seq_pos_min(mem, i) == 0 &&
                  llama_memory_seq_pos_max(mem, i) == int(inputs[i].size()) - 1,
                  "lost resident sequence");
            restored[order[i]] = std::move(rows[i]);
            ++live;
        }
        rows = std::move(restored);
        for (const auto &row : rows)""")
    code = change(code, 'json{{"rows", rows}, {"us", us}}',
                  'json{{"rows", rows}, {"resident", live}, {"us", us}}')
    Path("wide.cpp").write_text(code)
    subprocess.run(["c++", "-O3", "-std=c++17", "-I../engine/include", "-I../engine/ggml/include",
                    "-I../engine/vendor", "wide.cpp", "-Llocal", "-Wl,-rpath,$ORIGIN/local:" + lib,
                    "-lllama-split64", "-L" + lib, "-lggml", "-o", "wide"], check=True)
    assert not Path("../wide").exists()
    Path("../wide").symlink_to(Path.cwd().name + "/wide")
    print("Ready", Path("../wide").resolve(), flush=True)


if __name__ == "__main__":
    main()
