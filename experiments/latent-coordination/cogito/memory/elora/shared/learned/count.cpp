// Count Qwen tokens in the exact text rendering of the little-endian feed.
// The vocabulary is read-only. Each worker owns its stream and token buffer.
#include "llama.h"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using Clock = std::chrono::steady_clock;
constexpr size_t chunk_rows = 4096;
constexpr size_t record_bytes = 8;
constexpr size_t text_bytes = 17; // "123456 -> 910001\n"

static uint32_t read32(const unsigned char *p) {
    return uint32_t(p[0]) | (uint32_t(p[1]) << 8) |
           (uint32_t(p[2]) << 16) | (uint32_t(p[3]) << 24);
}

static void six(char *out, uint32_t n) {
    for (int i = 5; i >= 0; --i) {
        out[i] = char('0' + n % 10);
        n /= 10;
    }
}

struct Counts {
    uint64_t rows = 0, tokens = 0, chunks = 0;
};

static Counts count_range(const llama_vocab *vocab, const char *path,
                          uint64_t first, uint64_t stop) {
    std::ifstream in(path, std::ios::binary);
    if (!in.seekg(first * record_bytes)) throw std::runtime_error("feed seek failed");
    std::vector<unsigned char> raw(chunk_rows * record_bytes);
    std::string text(chunk_rows * text_bytes, ' ');
    std::vector<llama_token> ids(text.size() + 8);
    Counts counts;
    for (uint64_t row = first; row < stop; row += chunk_rows) {
        const size_t length = std::min<uint64_t>(stop - row, chunk_rows);
        if (!in.read(reinterpret_cast<char *>(raw.data()), length * record_bytes))
            throw std::runtime_error("short read at row " + std::to_string(row));
        for (size_t i = 0; i < length; ++i) {
            auto p = raw.data() + i * record_bytes;
            const auto source = read32(p), dest = read32(p + 4);
            if (source < 100000 || source > 899999 ||
                (dest != 0 && (dest < 100000 || dest > 910007)))
                throw std::runtime_error("invalid edge at row " + std::to_string(row + i));
            auto line = text.data() + i * text_bytes;
            six(line, source);
            line[7] = '-';
            line[8] = '>';
            six(line + 10, dest);
            line[16] = '\n';
        }
        // Split only after complete newline-terminated records, never in an ID.
        const int n = llama_tokenize(vocab, text.data(), int(length * text_bytes),
                                     ids.data(), int(ids.size()), false, true);
        if (n <= 0) throw std::runtime_error("tokenization failed at row " + std::to_string(row));
        counts.rows += length;
        counts.tokens += n;
        ++counts.chunks;
    }
    return counts;
}

int main(int argc, char **argv) try {
    if (argc != 3) throw std::runtime_error("usage: count MODEL.gguf feed.bin");
    const auto start = Clock::now();
    std::ifstream file(argv[2], std::ios::binary | std::ios::ate);
    const std::streamoff length = file.tellg();
    if (length <= 0 || length % record_bytes != 0)
        throw std::runtime_error("need a nonempty feed of complete uint32 pairs");
    const uint64_t rows = length / record_bytes;
    const uint64_t workers = std::min<uint64_t>(8, (rows + chunk_rows - 1) / chunk_rows);
    llama_backend_init();
    auto params = llama_model_default_params();
    params.vocab_only = true;
    params.n_gpu_layers = 0;
    std::unique_ptr<llama_model, decltype(&llama_model_free)> model(
        llama_model_load_from_file(argv[1], params), llama_model_free);
    if (!model) throw std::runtime_error("vocabulary load failed");
    auto vocab = llama_model_get_vocab(model.get());
    std::vector<std::future<Counts>> jobs;
    for (uint64_t i = 0; i < workers; ++i)
        jobs.emplace_back(std::async(std::launch::async, count_range, vocab, argv[2],
                                     rows * i / workers, rows * (i + 1) / workers));
    Counts total;
    for (auto &job : jobs) {
        auto part = job.get();
        total.rows += part.rows;
        total.tokens += part.tokens;
        total.chunks += part.chunks;
    }
    if (total.rows != rows || !file.seekg(0, std::ios::end) || file.tellg() != length)
        throw std::runtime_error("feed length changed");
    model.reset();
    llama_backend_free();
    const auto ms = std::chrono::duration<double, std::milli>(Clock::now() - start).count();
    std::cout << "{\"rows\":" << total.rows << ",\"tokens\":" << total.tokens
              << ",\"chunks\":" << total.chunks << ",\"workers\":" << workers
              << ",\"elapsed_ms\":" << ms << "}\n";
    return 0;
} catch (const std::exception &e) {
    std::cerr << "count: " << e.what() << '\n';
    return 2;
}
