#pragma once
#include <array>
#include <bit>
#include <cstdint>
#include <random>
#include <vector>

// Same square numbering, capture rules and experimental draw stops as ../checkers.
namespace draughts {
using Bits = std::uint64_t;
constexpr Bits bit(int s) { return Bits{1} << s; }

struct Board {
    Bits pieces[2]{};
    Bits kings = 0;
    bool operator==(const Board&) const = default;
};
inline Board initial() {
    Board b;
    for (int s = 0; s < 24; ++s) {
        if ((s / 8 + s % 8) % 2) {
            b.pieces[0] |= bit(s);
            b.pieces[1] |= bit(63 - s);
        }
    }
    return b;
}

struct Turn {
    Board next;
    bool capture, crown, king;
};
using Turns = std::vector<Turn>;

// A direction's high bit denotes a move toward the top of the board.
constexpr int neighbor(int from, int dir, int distance) {
    int y = from / 8 + (dir & 2 ? -distance : distance);
    int x = from % 8 + (dir & 1 ? distance : -distance);
    return unsigned(y) < 8 && unsigned(x) < 8 ? 8*y+x : -1;
}

template<bool jump>
inline void extend(const Board &b, int side, int from, Turns &out) {
    const bool king = b.kings & bit(from);
    const Bits occupied = b.pieces[0] | b.pieces[1];
    for (int dir = king ? 0 : 2*side; dir < (king ? 4 : 2*side+2); ++dir) {
        const int to = neighbor(from, dir, jump ? 2 : 1);
        if (to < 0 || (occupied & bit(to))) continue;
        Board next = b;
        if constexpr (jump) {
            Bits taken = bit((from + to) / 2);
            if (!(b.pieces[1-side] & taken)) continue;
            next.pieces[1-side] &= ~taken;
            next.kings &= ~taken;
        }
        next.pieces[side] ^= bit(from) | bit(to);
        bool crown = !king && to / 8 == (side ? 0 : 7);
        next.kings &= ~bit(from);
        if (king || crown) next.kings |= bit(to);
        if constexpr (jump) {
            if (!crown) {
                auto n = out.size();
                extend<true>(next, side, to, out);
                if (n != out.size()) continue;
            }
        }
        out.push_back({next, jump, crown, king});
    }
}

inline void legal(const Board &b, int side, Turns &out) {
    out.clear();
    for (Bits p=b.pieces[side]; p; p &= p-1)
        extend<true>(b,side,std::countr_zero(p),out);
    if (out.empty())
        for (Bits p=b.pieces[side]; p; p &= p-1)
            extend<false>(b,side,std::countr_zero(p),out);
}

inline int value(const Board &b, int side) {
    const Bits p = b.pieces[side];
    const Bits men = p & ~b.kings;
    // Material plus central squares and advancement for men. The masks
    // decompose each row number into its three binary digits.
    int y = std::popcount(men & 0xff00ff00ff00ff00ULL)
          + 2*std::popcount(men & 0xffff0000ffff0000ULL)
          + 4*std::popcount(men & 0xffffffff00000000ULL);
    if (side) y = 7*std::popcount(men) - y;
    return 100*std::popcount(p) + 72*std::popcount(p & b.kings)
         + 4*std::popcount(p & 0x00003c3c3c3c0000ULL) + 2*y;
}
inline int score(const Board &b, int side) { return value(b,side)-value(b,1-side); }

inline int play(std::uint64_t seed, Decisions &policy) {
    std::mt19937_64 rng(seed);
    Board board = initial();
    std::array<Board,81> history;
    Turns moves, replies;
    moves.reserve(24);
    replies.reserve(24);
    int quiet = 0;
    bool scored[2]{};
    for (int ply=0;;++ply) {
        int side = ply%2;
        legal(board,side,moves);
        if (moves.empty()) {
            policy.finish(ply,false);
            return side ? 1 : -1;
        }
        // Only noncapturing king moves can lead back to a previous position.
        int visits = 1;
        for (int i=quiet-2; i>=0; i-=2)
            visits += history[i] == board;
        if (visits >= 3 || quiet >= 80 || ply >= 500) {
            policy.finish(ply,ply>=500 && visits<3 && quiet<80);
            return 0;
        }
        history[quiet] = board;
        const int n = int(moves.size());
        int pick = int(rng()%n);
        if (ply >= 6 && n > 1) {
            // Both evaluations share a seeded tie order.
            int immediate=-100000, plan=-100000, now=pick, later=pick;
            for (int j=0;j<n;++j) {
                int k = (pick+j)%n;
                const Board &next = moves[k].next;
                int quick = score(next,side);
                if (quick > immediate) { immediate=quick; now=k; }
                legal(next,1-side,replies);
                int worst = 30000;
                for (const auto &r : replies) {
                    int v = score(r.next,side);
                    if (v < worst) worst=v;
                    if (worst <= plan) break;
                }
                if (worst > plan) { plan=worst; later=k; }
            }
            pick = now;
            if (moves[now].next != moves[later].next) {
                int count = std::popcount(board.pieces[0] | board.pieces[1]);
                int stage = count > 16 ? 0 : count > 8 ? 1 : 2;
                int urgency = scored[1-side] ? 2 : scored[side] ? 1 : 0;
                if (policy.choose(side,stage,urgency)) pick=later;
            }
        }
        const Turn &chosen = moves[pick];
        scored[side] = chosen.capture || chosen.crown;
        quiet = chosen.king && !chosen.capture ? quiet+1 : 0;
        board = chosen.next;
    }
}
} // namespace draughts
