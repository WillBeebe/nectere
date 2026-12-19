#pragma once
#include "../chess_game.hpp"

namespace deepchess {
using chessgame::Board;
using chessgame::Move;
using chessgame::Movelist;
using chessgame::Prices;
using chessgame::delta;
using chessgame::draw;

constexpr int mate=50000, inf=100000;

struct Choices {
    Move immediate, planned;
    int regret;
};

// Keep the original search order, static reply horizon and strict tie breaks.
inline Choices baseline(Board& b,const Movelist& legal,const Prices& p,int base,uint64_t& nodes) {
    int immediate=-inf, planned=-inf, plan_now=0;
    Move now=legal[0], later=now;
    for (Move m : legal) {
        ++nodes;
        int v=base+delta(b,m,p);
        b.makeMove<true>(m);
        Movelist replies;
        chess::movegen::legalmoves(replies,b);
        int future;
        if (replies.empty()) {
            future=v=b.inCheck()?mate:0;
        } else if (draw(b)) {
            future=v=0;
        } else {
            future=inf;
            for (Move reply : replies) {
                ++nodes;
                future=std::min(future,v-delta(b,reply,p));
                if (future<=planned) break;
            }
        }
        b.unmakeMove(m);
        if (v>immediate) { immediate=v; now=m; }
        if (future>planned) { planned=future; later=m; plan_now=v; }
        if (planned==mate) break;
    }
    return {now,later,immediate-plan_now};
}

// Rank only the first candidate. Favor large victims and cheap attackers.
// Other moves retain generator order except for the first-candidate swap.
inline int lead(const Board& b,const Movelist& ms) {
    int index=0, top=0;
    for (int i=0;i<ms.size();++i) {
        Move m=ms[i];
        int rank=0;
        if (b.isCapture(m))
            rank=8*(1+int(b.getCapturing<chess::PieceType>(m)))-int(b.at<chess::PieceType>(m.from()));
        if (m.typeOf()==Move::PROMOTION) rank+=40+int(m.promotionType());
        if (rank>top) {top=rank; index=i;}
    }
    return index;
}

inline int swap_index(int i,int preferred) {
    return i==0 ? preferred : i==preferred ? 0 : i;
}

// All values are from the side-to-move perspective. The final ply, including
// a final tactical reply, uses the same static horizon as the original search.
template<int depth,int extra>
inline int search(Board& b,const Prices& p,int base,int alpha,int beta,uint64_t& nodes) {
    constexpr bool tactical=depth==0;
    Movelist ms;
    chess::movegen::legalmoves(ms,b);
    if (ms.empty()) return b.inCheck()?-mate:0;
    if (draw(b)) return 0;
    const bool stand_pat=tactical && !b.inCheck();
    int best=stand_pat ? base : -inf;
    if (best>=beta) return best;
    alpha=std::max(alpha,best);
    const int first=lead(b,ms);
    for (int i=0;i<ms.size();++i) {
        Move m=ms[swap_index(i,first)];
        if (stand_pat && !b.isCapture(m) && m.typeOf()!=Move::PROMOTION) continue;
        ++nodes;
        int value=base+delta(b,m,p);
        if constexpr (depth+extra>1) {
            b.makeMove<true>(m);
            value=-search<(depth?depth-1:0),(depth?extra:extra-1)>(b,p,-value,-beta,-alpha,nodes);
            b.unmakeMove(m);
        }
        best=std::max(best,value);
        if (best>=beta) break;
        alpha=std::max(alpha,best);
    }
    return best;
}

template<int depth,int extra>
inline Move ordered(Board& b,const Movelist& legal,const Prices& p,int base,uint64_t& nodes) {
    int best=-inf, chosen=0;
    const int first=lead(b,legal);
    for (int i=0;i<legal.size();++i) {
        const int k=swap_index(i,first);
        // Widen by one centipawn when a tie would win in the original order.
        const int alpha=best-int(k<chosen);
        Move m=legal[k];
        ++nodes;
        const int v=base+delta(b,m,p);
        b.makeMove<true>(m);
        const int score=-search<depth-1,extra>(b,p,-v,-inf,-alpha,nodes);
        b.unmakeMove(m);
        if (score>alpha) {best=score; chosen=k;}
        if (best==mate && chosen==0) break;
    }
    return legal[chosen];
}

inline Move decide(Board& b,const Movelist& legal,int side,int urgency,Router& r) {
    if (legal.size()==1) return legal[0];
    const int mode=r.mode(side);
    const int pieces=b.occ().count();
    const auto& p=chessgame::values[pieces<=11];
    const int base=chessgame::static_score(b,p);
    uint64_t nodes=0;
    Move chosen=legal[0];
    int action=mode;
    if (mode==0 || mode==4) {
        const Choices c=baseline(b,legal,p,base,nodes);
        const bool disagree=c.immediate!=c.planned;
        const bool tactical=b.inCheck() || b.isCapture(c.planned) || c.planned.typeOf()==Move::PROMOTION;
        const int stage=pieces>24?0:pieces>12?1:2;
        if (mode==4 || disagree)
            action=r.select(side,stage,urgency,disagree,c.regret,legal.size(),tactical);
        chosen=action==0?c.immediate:c.planned;
    }
    if (mode==1) chosen=ordered<2,0>(b,legal,p,base,nodes);
    if (action==2) chosen=ordered<3,0>(b,legal,p,base,nodes);
    if (action==3) chosen=ordered<2,2>(b,legal,p,base,nodes);
    if (action==6) chosen=ordered<3,2>(b,legal,p,base,nodes);
    if (action==7) chosen=ordered<4,0>(b,legal,p,base,nodes);
    r.count(side,nodes);
    return chosen;
}

inline int play(uint64_t seed, Router& r) {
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
        if (draw(b)) {
            r.finish(ply,false);
            return 0;
        }
        if (ply==240) {
            r.finish(ply,true);
            return 0;
        }
        const int urgency=scored[1-side]?2:int(scored[side]);
        const Move m=ply<6 ? legal[rng()%legal.size()] : decide(b,legal,side,urgency,r);
        scored[side]=b.isCapture(m) || m.typeOf()==Move::PROMOTION;
        b.makeMove<true>(m);
    }
}
} // namespace deepchess
