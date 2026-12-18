// Exact depth-three oracle from study.py. Run via exact.py.
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <numeric>
#include <vector>

namespace {
struct Action {
    uint8_t need, gain, loss;

    unsigned apply(unsigned state) const {
        return (need & ~state) ? state : (state | gain) & ~loss;
    }
};

struct Scenario {
    unsigned initial;
    Action actions[3];
};

uint8_t mask(const float *flags) {
    unsigned value = 0;
    for (unsigned j = 0; j < 8; ++j)
        value |= static_cast<unsigned>(flags[j]) << j;
    return static_cast<uint8_t>(value);
}

Scenario pack(const float *input) {
    Scenario s{mask(input), {}};
    for (auto &a : s.actions) {
        a = {mask(input + 8), mask(input + 16), mask(input + 24)};
        input += 32;
    }
    return s;
}

// Scaling by eight makes each 0.125 cost exactly one unit. Evaluate all
// 3 + 9 + 27 descendants, allowing termination after any move.
int choose(const Scenario &s) {
    int best = -4, winner = 0;
    for (int i = 0; i < 3; ++i) {
        const unsigned a = s.actions[i].apply(s.initial);
        int score = std::popcount(a) * 8 - 1;
        for (const auto &second : s.actions) {
            const unsigned b = second.apply(a);
            score = std::max(score, std::popcount(b) * 8 - 2);
            for (const auto &third : s.actions)
                score = std::max(score, std::popcount(third.apply(b)) * 8 - 3);
        }
        if (score > best) {
            best = score;
            winner = i;
        }
    }
    return winner;
}

template <class Predict>
bool measure(Predict predict, const uint8_t *targets, int n, int repeats, double *out) {
    using Clock = std::chrono::steady_clock;
    std::vector<uint8_t> picks(n);
    std::vector<double> samples(repeats);
    // Time serial sweeps to avoid clock granularity on sub-microsecond decisions.
    // Keep every result observable and compare outside the timed window.
    for (int r = -10; r < repeats; ++r) {
        const auto start = Clock::now();
        for (int i = 0; i < n; ++i)
            picks[i] = static_cast<uint8_t>(predict(i));
        const auto end = Clock::now();
        if (!std::equal(picks.begin(), picks.end(), targets)) return false;
        if (r >= 0) samples[r] = std::chrono::duration<double, std::nano>(end-start).count() / n;
    }
    std::sort(samples.begin(), samples.end());
    out[0] = std::accumulate(samples.begin(), samples.end(), 0.0) / repeats;
    out[1] = samples[repeats / 2 - 1];
    out[2] = samples[95 * repeats / 100 - 1];
    return true;
}
} // namespace

extern "C" bool bench(const float *x, const uint8_t *targets, int n, int repeats, double *out) {
    if (n < 1 || repeats < 100) return false;
    std::vector<Scenario> packed(n);
    for (int i = 0; i < n; ++i) packed[i] = pack(x + 96 * i);
    return measure([&](int i) { return choose(packed[i]); }, targets, n, repeats, out)
        && measure([&](int i) { return choose(pack(x + 96 * i)); }, targets, n, repeats, out + 3);
}
