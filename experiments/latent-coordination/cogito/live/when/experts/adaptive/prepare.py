from huggingface_hub import snapshot_download
import concurrent.futures
def get(pair):
    size,rev=pair
    print(size,snapshot_download("Qwen/Qwen3-"+size, revision=rev,allow_patterns=["*.json","*.safetensors","*.txt","*.jinja"],max_workers=1),flush=True)
with concurrent.futures.ThreadPoolExecutor(1) as pool:
    list(pool.map(get,[("8B","b968826d9c46dd6066d109eabc6255188de91218"),("14B","40c069824f4251a91eefaf281ebe4c544efd3e18")]))
print("models ready")
