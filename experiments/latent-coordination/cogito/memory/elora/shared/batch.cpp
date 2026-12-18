// One constrained next-token decision per independent Qwen sequence.
// Input and output are JSON lines. No shared prefixes, history or server.
#include "llama.h"
#include "nlohmann/json.hpp"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

using json = nlohmann::json;
using Clock = std::chrono::steady_clock;
using Tokens = std::vector<llama_token>;
constexpr int clients = 100;
constexpr int batch_size = 1000;

static void check(bool ok, const char *why) {
    if (!ok) throw std::runtime_error(why);
}

int main(int argc, char **argv) try {
    check(argc == 2 || argc == 3, "usage: batch MODEL.gguf [256|512]");
    const int slots = argc == 3 ? std::stoi(argv[2]) : 256;
    check(slots == 256 || slots == 512, "invalid sequence capacity");
    llama_backend_init();
    auto mp = llama_model_default_params();
    mp.n_gpu_layers = 999;
    auto *model = llama_model_load_from_file(argv[1], mp);
    check(model, "load weights");
    const auto *vocab = llama_model_get_vocab(model);
    auto cp = llama_context_default_params();
    cp.n_ctx = slots * clients;
    cp.n_seq_max = clients;
    cp.n_batch = batch_size;
    cp.n_ubatch = batch_size;
    cp.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_DISABLED;
    cp.type_k = cp.type_v = GGML_TYPE_F16;
    auto *ctx = llama_init_from_model(model, cp);
    check(ctx, "context allocation");
    auto mem = llama_get_memory(ctx);
    // Each token belongs to exactly one sequence. The last argument here
    // bounds sequence IDs per token, not the number of independent readers.
    auto b = llama_batch_init(batch_size, 0, 1);
    auto encode = [&](const std::string &s) {
        Tokens ids(s.size()+8);
        const int n = llama_tokenize(vocab, s.data(), s.size(), ids.data(), ids.size(), false, true);
        check(n >= 0, "tokenization");
        ids.resize(n);
        return ids;
    };
    std::cout << json{{"positions", llama_n_ctx(ctx)}, {"slots", slots}, {"clients", clients},
                      {"batch", batch_size}, {"ubatch", cp.n_ubatch}} << std::endl;

    for (std::string line; std::getline(std::cin, line);) {
        auto req = json::parse(line);
        if (req.contains("count")) {
            std::cout << json{{"n", encode(req.at("count")).size()}} << std::endl;
            continue;
        }
        const auto start = Clock::now();
        llama_memory_clear(mem, false);
        const auto choices = req.value("choices", std::string("12345678"));
        check(choices == "12345678" || choices == "ABCDEFGH", "unsupported choice set");
        Tokens allowed;
        for (char c : choices) {
            auto ids = encode(std::string(1, c));
            check(ids.size() == 1, "choice is not one token");
            allowed.push_back(ids[0]);
        }
        const auto &prompts = req.at("prompts");
        check(prompts.is_array() && !prompts.empty() && prompts.size() <= clients,
              "expected 1 to 100 prompts");
        std::vector<Tokens> inputs;
        size_t longest = 0;
        for (const auto &p : prompts) {
            inputs.push_back(encode(p));
            const size_t n = inputs.back().size();
            check(n && n+1 <= size_t(slots) && n+1 < 512, "empty prompt or token cap exceeded");
            longest = std::max(longest, n);
        }

        std::vector<json> rows(inputs.size());
        auto flush = [&]() {
            if (!b.n_tokens) return;
            check(llama_decode(ctx, b) == 0, "decode failed");
            // Positive indices address tokens in this decode call. Collect
            // the sparse last-token outputs before advancing to another batch.
            for (int i = 0; i < b.n_tokens; ++i) {
                if (!b.logits[i]) continue;
                const int seq = b.seq_id[i][0];
                const float *p = llama_get_logits_ith(ctx, i);
                check(p && rows[seq].is_null(), "missing or duplicate logits");
                check(llama_memory_seq_pos_max(mem, seq) == int(inputs[seq].size())-1,
                      "wrong sequence position");
                std::vector<float> scores;
                for (auto token : allowed) {
                    check(std::isfinite(p[token]), "non-finite logits");
                    scores.push_back(p[token]);
                }
                const auto pred = std::max_element(scores.begin(), scores.end()) - scores.begin();
                rows[seq] = {{"used", inputs[seq].size()}, {"logits", scores}, {"pred", pred}};
            }
            b.n_tokens = 0;
        };

        // Interleave by position so every reader advances in the same set
        // of decode calls. A shorter sequence finishes without padding.
        b.n_tokens = 0;
        for (size_t pos = 0; pos < longest; ++pos) {
            for (size_t seq = 0; seq < inputs.size(); ++seq) {
                if (pos >= inputs[seq].size()) continue;
                const int i = b.n_tokens++;
                b.token[i] = inputs[seq][pos];
                b.pos[i] = pos;
                b.n_seq_id[i] = 1;
                b.seq_id[i][0] = seq;
                b.logits[i] = (pos+1 == inputs[seq].size());
                if (b.n_tokens == batch_size) flush();
            }
        }
        flush();
        for (const auto &row : rows) check(!row.is_null(), "missing output");
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count();
        std::cout << json{{"rows", rows}, {"us", us}} << std::endl;
    }
    llama_batch_free(b);
    llama_free(ctx);
    llama_model_free(model);
    llama_backend_free();
    return 0;
} catch (const std::exception &e) {
    std::cerr << "batch: " << e.what() << "\n";
    return 2;
}
