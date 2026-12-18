"""Private MLX process, stateless per request. A line in, incremental token lines out."""
import json
import os
import sys
from pathlib import Path
import mlx.core as mx
from mlx_lm import load, stream_generate
from mlx_lm.sample_utils import make_sampler

def main():
    cache=Path(os.environ['COGITO_CACHE'])
    mx.set_cache_limit(64 * 1024**2)
    model,tokenizer=load(str(cache/os.getenv('COGITO_MODEL_DIR','qwen')),adapter_path=sys.argv[1] if len(sys.argv)>1 else None)
    mx.eval(model.parameters())
    def infer(messages):
        prompt=tokenizer.apply_chat_template(messages,tokenize=False,add_generation_prompt=True,
                                               enable_thinking=False)
        yield from stream_generate(model,tokenizer,prompt,max_tokens=58,sampler=make_sampler(temp=0))
    next(infer([{'role':'user','content':'hello'}]))
    print('ready',flush=True)
    for line in sys.stdin:
        try:
            for delta in infer(json.loads(line)):
                if delta.text:
                    print(json.dumps(delta.text),flush=True)
        except Exception as e:
            print(json.dumps({'error':type(e).__name__}),flush=True)
        print('null',flush=True)

if __name__=='__main__':
    try: main()
    except KeyboardInterrupt: pass
