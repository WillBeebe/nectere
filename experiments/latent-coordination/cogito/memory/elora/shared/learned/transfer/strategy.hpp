#pragma once

// Shared incumbents for the small board engines. The host supplies a legal,
// nonterminal frontier and accounts for the visits on this one turn.
// Keep the original implementations frozen for historical replays.
#include "autonomy/router.hpp"
#include "autonomy/chess_fast.hpp"
#include "autonomy/checkers_search.hpp"

namespace strategy {
template<class Move>
struct Decision {
    Move move;
    uint64_t visits;
};

// Same two-ply choices as the original planner with legal refutation reuse.
inline Decision<chessgame::Move> quick(chessgame::Board& board, const chessgame::Movelist& moves) {
    assert(!moves.empty());
    uint64_t visits=0;
    auto move=fastchess::planned(board,moves,visits);
    return {move,visits};
}

// Three regular plies plus up to two forcing plies. Preserve phase and
// tie rules on every call so comparisons can share openings and history.
inline Decision<chessgame::Move> tactical(chessgame::Board& board, const chessgame::Movelist& moves) {
    assert(!moves.empty());
    uint64_t visits=0;
    const auto& prices=chessgame::values[board.occ().count()<=11];
    auto move=deepchess::ordered<3,2>(board,moves,prices,chessgame::static_score(board,prices),visits);
    return {move,visits};
}

inline Decision<int> tactical(const draughts::Turns& moves,int side,int tieStart) {
    assert(!moves.empty() && (side==0 || side==1) && tieStart>=0 && tieStart<int(moves.size()));
    deepcheck::Search search;
    constexpr int tacticalMode=6; // Router::mode for COMBO
    auto move=search.deeper(moves,side,tieStart,tacticalMode);
    return {move,search.nodes};
}
} // namespace strategy
