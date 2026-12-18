"""Prepare a public Qwen3 revision on a dedicated study worker."""
import sys
from huggingface_hub import snapshot_download
REV={'8B':'b968826d9c46dd6066d109eabc6255188de91218','14B':'40c069824f4251a91eefaf281ebe4c544efd3e18'}
size=sys.argv[1]
snapshot_download("Qwen/Qwen3-"+size,revision=REV[size],
    allow_patterns=["*.json","*.safetensors","*.txt","*.jinja"],max_workers=6)
print("checkpoint ready")
