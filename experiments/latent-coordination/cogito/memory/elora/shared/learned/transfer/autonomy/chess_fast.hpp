#pragma once
#include "chess_search.hpp"

namespace fastchess {
using chessgame::Board;
using chessgame::Move;
using chessgame::Movelist;

// Score all root moves once, then search the best immediate move first.
// A legal reply from a sibling gives an upper bound on this move's score.
// Only a proven cutoff may skip generating the full reply list.
inline Move planned(Board& b,const Movelist& legal,uint64_t& nodes) {
    const auto& p=chessgame::values[b.occ().count()<=11];
    const int base=chessgame::static_score(b,p);
    int gain[chess::constants::MAX_MOVES];
    int first=0;
    for (int i=0;i<legal.size();++i) {
        gain[i]=chessgame::delta(b,legal[i],p);
        if (gain[i]>gain[first]) first=i;
    }
    nodes+=legal.size();
    int chosen=0, best=-deepchess::inf;
    Move refutation=Move::NO_MOVE;
    for (int i=0;i<legal.size();++i) {
        const int k=deepchess::swap_index(i,first);
        const int alpha=best-int(k<chosen);
        const Move m=legal[k];
        const int v=base+gain[k];
        b.makeMove<true>(m);
        int score;
        if (chessgame::draw(b)) {
            // Checkmate takes precedence over the fifty-move rule.
            score=b.inCheck() && !chess::movegen::anylegalmoves(b) ? deepchess::mate : 0;
        } else {
            if (refutation!=Move::NO_MOVE && b.isLegal(refutation)) {
                ++nodes;
                if (v-chessgame::delta(b,refutation,p)<=alpha) {
                    b.unmakeMove(m);
                    continue;
                }
            }
            Movelist replies;
            chess::movegen::legalmoves(replies,b);
            if (replies.empty()) {
                score=b.inCheck()?deepchess::mate:0;
            } else {
                score=deepchess::inf;
                Move worst=replies[0];
                for (Move reply:replies) {
                    ++nodes;
                    const int after=v-chessgame::delta(b,reply,p);
                    if (after<score) { score=after; worst=reply; }
                    if (score<=alpha) break;
                }
                if (score>alpha) refutation=worst;
            }
        }
        b.unmakeMove(m);
        if (score>alpha) { best=score; chosen=k; }
        if (best==deepchess::mate && chosen==0) break;
    }
    return legal[chosen];
}

template<int limit>
inline int match(uint64_t seed,Router& r) {
    std::mt19937_64 rng(seed);
    Board b;
    bool scored[2]{};
    for (int ply=0;;++ply) {
        const int side=ply%2;
        Movelist legal;
        chess::movegen::legalmoves(legal,b);
        if (legal.empty()) {
            r.finish(ply,false);
            return b.inCheck() ? (side?1:-1) : 0;
        }
        if (chessgame::draw(b)) {
            r.finish(ply,false);
            return 0;
        }
        if (ply==limit) {
            r.finish(ply,true);
            return 0;
        }
        Move m=legal[0];
        if (ply<6) {
            m=legal[rng()%legal.size()];
        } else if (legal.size()>1 && r.mode(side)==5) {
            uint64_t nodes=0;
            m=planned(b,legal,nodes);
            r.count(side,nodes);
        } else {
            m=deepchess::decide(b,legal,side,scored[1-side]?2:int(scored[side]),r);
        }
        scored[side]=b.isCapture(m) || m.typeOf()==Move::PROMOTION;
        b.makeMove<true>(m);
    }
}
inline int play(uint64_t seed,Router& r) {return match<240>(seed,r);}
} // namespace fastchess
