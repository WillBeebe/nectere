// One local Qwen session, constrained next-token readout, no networking.
#include "llama.h"
#include "nlohmann/json.hpp"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <iostream>
#include <string>
#include <vector>

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;
using tokens = std::vector<llama_token>;
static long micros(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count();
}
static void check(bool ok, const char* what) {
    if (!ok) throw std::runtime_error(what);
}

int main(int argc,char** argv) try {
    check(argc==3,"usage: readout model.gguf positions");
    int cap=std::stoi(argv[2]);
    llama_backend_init();
    auto mp=llama_model_default_params();
    mp.n_gpu_layers=999;
    auto model=llama_model_load_from_file(argv[1],mp);
    check(model,"load weights");
    const auto *vocab=llama_model_get_vocab(model);
    int limit=llama_model_n_ctx_train(model);
    check(cap>0 && cap<=limit,"outside the configured limit");
    auto cp=llama_context_default_params();
    cp.n_ctx=cap;
    cp.n_batch=1024;
    cp.n_ubatch=128;
    cp.n_seq_max=1;
    cp.flash_attn_type=LLAMA_FLASH_ATTN_TYPE_DISABLED;
    cp.type_k=cp.type_v=GGML_TYPE_F16;
    auto ctx=llama_init_from_model(model,cp);
    check(ctx,"context allocation");
    auto mem=llama_get_memory(ctx);
    auto encode=[&](const std::string &s) {
        tokens t(s.size()+8);
        int n=llama_tokenize(vocab,s.data(),s.size(),t.data(),t.size(),false,true);
        check(n>=0,"tokenization");
        t.resize(n);
        return t;
    };
    auto one=[&](const std::string &s) {
        auto a=encode(s);
        check(a.size()==1,"expected one token");
        return a[0];
    };
    tokens letters;
    for (char l='A'; l<='H';++l) letters.push_back(one(std::string(1,l)));
    std::cout<<json{{"limit",limit},{"positions",llama_n_ctx(ctx)},{"letters",letters},
                    {"newline",one("\n")},{"row",encode("12345 -> 99999\n").size()}}<<std::endl;
    int cached=0;
    for (std::string line; std::getline(std::cin,line);) {
        json req=json::parse(line);
        if (req.contains("count")) {
            std::cout<<json{{"n",encode(req.at("count")).size()}}<<std::endl;
            continue;
        }
        auto start=Clock::now();
        auto suffix=encode(req.at("suffix"));
        bool reuse=!req.contains("prompt");
        tokens t;
        int pad=0;
        if (reuse) {
            check(cached>0 && llama_memory_seq_rm(mem,0,cached,-1),"restore prefix");
        } else {
            llama_memory_clear(mem,false);
            t=encode(req.at("prompt"));
            if (req.value("fill",false)) {
                pad=cap-1-int(t.size()+suffix.size());
                check(pad>=0 && pad<32,"padding exceeds one incomplete record");
                t.insert(t.end(),pad,one("\n"));
            }
            cached=t.size();
        }
        int used=cached+suffix.size();
        check(used<cap && !suffix.empty(),"prompt overflow");
        t.insert(t.end(),suffix.begin(),suffix.end());
        auto encoded=micros(start);
        for (int i=0;i<int(t.size());i+=1024) {
            auto b=llama_batch_get_one(t.data()+i,std::min(1024,int(t.size())-i));
            check(llama_decode(ctx,b)==0,"decode failed");
        }
        const float *p=llama_get_logits_ith(ctx,-1);
        check(p && llama_memory_seq_pos_max(mem,0)==used-1,"wrong context position");
        std::vector<float> ls;
        for (auto k:letters) {check(std::isfinite(p[k]),"non-finite logits");ls.push_back(p[k]);}
        auto pred=std::max_element(ls.begin(),ls.end())-ls.begin();
        std::cout<<json{{"pred",pred},{"logits",ls},{"used",used},{"cached",reuse?cached:0},
                        {"pad",pad},{"encode_us",encoded},{"total_us",micros(start)}}<<std::endl;
    }
    llama_free(ctx);
    llama_model_free(model);
    llama_backend_free();
    return 0;
} catch (const std::exception &e) {
    std::cerr<<"readout: "<<e.what()<<"\n"; return 2;
}
