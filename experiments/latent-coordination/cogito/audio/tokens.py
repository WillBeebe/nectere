"""Compare a specific shared schema with a specific text tokenizer."""
import json
from pathlib import Path

import tiktoken

fixture = json.loads((Path(__file__).parent / 'context' / 'results.json').read_text())
codec = tiktoken.get_encoding('o200k_base')
triples = json.loads(fixture['json'])
assert triples == [[1,0,0],[2,0,1],[0,6,0],[0,7,1]]
digits = ''.join(str(v) for row in triples for v in row)
assert all(0 <= v < 10 for row in triples for v in row)
assert [list(map(int,digits[i:i+3])) for i in range(0,12,3)] == triples
rows = {}
for key, text in [('english',fixture['english']),('compact_json',fixture['json']),('fixed_digits_shared_schema', digits)]:
    ids = codec.encode(text)
    assert codec.decode(ids) == text
    rows[key] = {'text': text, 'utf8_bytes': len(text.encode()), 'tokens': len(ids), 'ids': ids}
print(json.dumps({'version':tiktoken.__version__,'encoding':codec.name,'cases':rows},indent=2))
