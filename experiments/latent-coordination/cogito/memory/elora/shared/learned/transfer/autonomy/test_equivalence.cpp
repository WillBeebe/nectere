// Standalone parity checks for seeded search and complete games.
#include "router.hpp"
#include "chess_fast.hpp"
#include "checkers_search.hpp"

namespace {
constexpr int seeds = 300;

void require(bool ok, const char* what, uint64_t seed, int ply) {
    if (ok) return;
    std::cerr << what << " seed=" << seed << " ply=" << ply << '\n';
    std::exit(1);
}

// Test non-forced decisions along varied legal lines. No examined variant
// gets to choose the positions used to judge its own equivalence.
int chess_positions(uint64_t seed) {
    std::mt19937_64 rng(seed);
    chess::Board b;
    Decisions reference;
    int count = 0;
    for (int ply=0; ply<240; ++ply) {
        chess::Movelist legal;
        chess::movegen::legalmoves(legal,b);
        if (legal.empty() || chessgame::draw(b)) break;
        auto move = legal[rng()%legal.size()];
        if (ply>=6 && legal.size()>1) {
            const auto before = b;
            const auto& prices = chessgame::values[b.occ().count()<=11];
            const int base = chessgame::static_score(b,prices);
            const auto original = chessgame::decide(b,legal,ply%2,0,reference);
            uint64_t nodes = 0;
            const auto picks = deepchess::baseline(b,legal,prices,base,nodes);
            require(picks.planned==original && b.fullyEquals(before),"chess baseline",seed,ply);
            const auto ordered = deepchess::ordered<2,0>(b,legal,prices,base,nodes);
            require(ordered==original && b.fullyEquals(before),"chess ordered",seed,ply);
            const auto fast = fastchess::planned(b,legal,nodes);
            require(fast==original && b.fullyEquals(before),"chess fast",seed,ply);
            ++count;
            const auto choice = rng()%5;
            if (choice) move = choice==1 ? picks.immediate : original;
        }
        b.makeMove<true>(move);
    }
    return count;
}

int checkers_positions(uint64_t seed) {
    std::mt19937_64 rng(seed);
    auto b = draughts::initial();
    draughts::Turns legal;
    deepcheck::Search search;
    std::array<draughts::Board,81> history;
    int quiet = 0, count = 0;
    for (int ply=0; ply<500; ++ply) {
        int side = ply%2, visits = 1;
        for (int i=quiet-2; i>=0; i-=2) visits += history[i]==b;
        if (visits>=3 || quiet>=80) break;
        history[quiet] = b;
        draughts::legal(b,side,legal);
        if (legal.empty()) break;
        int pick = int(rng()%legal.size());
        if (ply>=6 && legal.size()>1) {
            const auto base = search.two(legal,side,pick,false);
            const auto ordered = search.two(legal,side,pick,true);
            require(base.immediate==ordered.immediate && base.planned==ordered.planned
                    && base.regret==ordered.regret,"checkers ordered",seed,ply);
            ++count;
            const auto choice = rng()%5;
            if (choice) pick = choice==1 ? base.immediate : base.planned;
        }
        const auto& move = legal[pick];
        quiet = move.king && !move.capture ? quiet+1 : 0;
        b = move.next;
    }
    return count;
}

void whole_game(uint64_t seed, bool checkers) {
    const Config cfg{};
    Decisions reference;
    const int original = (checkers ? draughts::play : chessgame::play)(seed,reference);
    const auto play = checkers ? deepcheck::play : fastchess::play;
    // The unmodified Decisions sink exposes only the result. Compare the
    // recorded plies and safety stops of all routed variants with PLAN.
    Router baseline(cfg,seed,seed%2,PLAN,1);
    const char* domain = checkers ? "checkers full game" : "chess full game";
    const int result = play(seed,baseline);
    require(result==original && baseline.plies>0,domain,seed,baseline.plies);
    for (int arm : {ORDER, FAST}) {
        if (checkers && arm==FAST) continue;
        Router r(cfg,seed,seed%2,arm,1);
        const int z = play(seed,r);
        require(z==original && r.plies==baseline.plies && r.capped==baseline.capped,
                domain,seed,r.plies);
    }
}
} // namespace

int main() {
    int chess_count = 0, checkers_count = 0;
    for (int i=0; i<seeds; ++i) {
        const uint64_t a=60000000+i, b=61000000+i;
        chess_count += chess_positions(a);
        checkers_count += checkers_positions(b);
        whole_game(a,false);
        whole_game(b,true);
    }
    require(chess_count>=seeds && checkers_count>=seeds,"insufficient test coverage",0,0);
    std::cout << "All matched. Chess positions=" << chess_count
              << " checkers positions=" << checkers_count
              << " full game seeds per domain=" << seeds << '\n';
}
