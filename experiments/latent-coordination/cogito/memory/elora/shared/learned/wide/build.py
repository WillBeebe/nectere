"""Build a private 1024-ID libllama against the existing GGML CUDA binaries.

Run inside a fresh directory directly under the benchmark on Elora. Only the
library code is rebuilt. The existing source tree and build remain untouched.
"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import shutil
import subprocess


def run():
    engine = Path("../engine").resolve(strict=True)
    build = Path("../build").resolve(strict=True)
    out = Path.cwd()
    root = out / "local"
    root.mkdir(mode=0o700)
    shutil.copytree(engine / "src", root / "src")
    header = root / "src/llama-cparams.h"
    before = header.read_text()
    assert before.count("#define LLAMA_MAX_SEQ 256\n") == 1
    header.write_text(before.replace("#define LLAMA_MAX_SEQ 256\n", "#define LLAMA_MAX_SEQ 1024\n"))
    database = json.loads((build / "compile_commands.json").read_text())
    sources = [Path(e["file"]).relative_to(engine / "src")
               for e in database if "/llama.dir/" in e["output"]]
    assert len(sources) == len(set(sources)) and len(sources) > 100
    assert all(re.fullmatch(r"[a-z0-9_/-]+\.cpp", str(src)) for src in sources)
    flags = ["-O2", "-DNDEBUG", "-fPIC", "-DGGML_BACKEND_SHARED", "-DGGML_SHARED",
             "-DGGML_USE_CPU", "-DGGML_USE_CUDA", "-DLLAMA_BUILD", "-DLLAMA_SHARED",
             "-Dllama_EXPORTS", "-Ilocal/src", "-I../engine/include", "-I../engine/ggml/include"]

    def compile_one(src):
        obj = root / "obj" / src.with_suffix(".o")
        obj.parent.mkdir(exist_ok=True, parents=True)
        subprocess.run(["c++", *flags, "-c", root / "src" / src, "-o", obj], check=True)
        return obj

    objs = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for obj in pool.map(compile_one, sources):
            objs.append(obj)
            if len(objs) % 20 == 0:
                print(len(objs), "/", len(sources), flush=True)
    lib = str(build / "bin")
    subprocess.run(["c++", "-shared", "-Wl,-soname,libllama-wide.so", "-Wl,-z,defs",
                    "-o", root / "libllama-wide.so", *objs, "-L" + lib,
                    "-Wl,-rpath," + lib, "-lggml", "-lggml-cpu", "-lggml-cuda",
                    "-lggml-base"], check=True)
    assert header.read_text() != (engine / "src/llama-cparams.h").read_text()
    print("Built libllama-wide.so from", len(objs), "objects", flush=True)


if __name__ == "__main__":
    run()
