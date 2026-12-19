#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <random>
#include "chess.hpp"

namespace chessgame {
using chess::Board;
using chess::Move;
using chess::Movelist;

// Piece values include a positional term from the chess experiments. Keep
// the phase fixed for both horizons at a decision, then update on the next turn.
using Prices = std::array<std::array<int,64>,13>;
inline constexpr Prices prices(bool end) {
    Prices p{};
    for (int side=0; side<2; ++side) {
        for (int s=0; s<64; ++s) {
            const int x=s%8, y=s/8;
            const int c=7-((x<4?7-2*x:2*x-7)+(y<4?7-2*y:2*y-7))/2;
            const int i=6*side, j=s^(side?56:0);
            p[i][j]=100+c*4+(end?7:2)*y*y;
            p[i+1][j]=320+c*11-12*(y==0);
            p[i+2][j]=336+c*5-12*(y==0);
            p[i+3][j]=510+c*2+16*(y==6);
            p[i+4][j]=935+c*2;
            p[i+5][j]=end?c*11:-c*9-y*16+35*(y==0&&(x==2||x==6));
        }
    }
    return p;
}
inline constexpr Prices values[2]={prices(false),prices(true)};

inline int delta(const Board& b, Move m, const Prices& p) {
    const auto src=m.from(), dst=m.to();
    const int a=src.index(), z=dst.index(), mover=b.at(src);
    if (m.typeOf()==Move::CASTLING) {
        const int k=chess::Square::castling_king_square(z>a,b.sideToMove()).index();
        const int r=chess::Square::castling_rook_square(z>a,b.sideToMove()).index();
        const int rook=b.at(dst);
        return p[mover][k]-p[mover][a]+p[rook][r]-p[rook][z];
    }
    const auto taken=m.typeOf()==Move::ENPASSANT?dst.ep_square():dst;
    const int arrives=m.typeOf()==Move::PROMOTION
        ? int(chess::Piece(m.promotionType(), b.sideToMove())) : mover;
    return p[arrives][z]-p[mover][a]+p[b.at(taken)][taken.index()];
}

inline int static_score(const Board& b,const Prices& p) {
    int v=0;
    auto bb=b.occ();
    while (bb) {
        const int s=bb.pop();
        const auto piece=b.at(chess::Square(s));
        v+=(piece.color()==b.sideToMove()?1:-1)*p[piece][s];
    }
    return v;
}

inline bool draw(const Board& b) {
    return b.isRepetition() || b.isHalfMoveDraw() || b.isInsufficientMaterial();
}

// The immediate player scores the board after one move. The planner also
// subtracts the opponent's best legal reply. Replies use a static horizon.
inline Move decide(Board& b,const Movelist& legal,int side,int urgency, Decisions& policy) {
    if (legal.size()==1) return legal[0];
    const int pieces=b.occ().count();
    const auto& p=values[pieces<=11];
    const int base=static_score(b,p);
    int immediate=-100000, planned=-100000;
    Move now=legal[0], later=now;
    for (Move m : legal) {
        int v=base+delta(b,m,p);
        b.makeMove<true>(m);
        Movelist replies;
        chess::movegen::legalmoves(replies,b);
        int future=v;
        if (replies.empty()) {
            v=future=b.inCheck()?50000:0;
        } else if (draw(b)) {
            v=future=0;
        } else {
            future=100000;
            for (Move reply : replies) {
                future=std::min(future,v-delta(b,reply,p));
                if (future<=planned) break;
            }
        }
        b.unmakeMove(m);
        if (v>immediate) { immediate=v; now=m; }
        if (future>planned) { planned=future; later=m; }
        if (planned==50000) break;
    }
    const int stage=pieces>24?0:pieces>12?1:2;
    return now!=later && policy.choose(side,stage,urgency) ? later : now;
}

inline int play(uint64_t seed, Decisions& policy) {
    constexpr int limit=240;
    std::mt19937_64 rng(seed);
    Board b;
    bool scored[2]{};
    for (int ply=0;;++ply) {
        const int side=ply%2;
        Movelist legal;
        chess::movegen::legalmoves(legal,b);
        if (legal.empty()) {
            policy.finish(ply,false);
            return b.inCheck() ? (side?1:-1) : 0;
        }
        if (draw(b)) {
            policy.finish(ply,false);
            return 0;
        }
        if (ply==limit) {
            policy.finish(ply,true);
            return 0;
        }
        const int urgency=scored[1-side]?2:int(scored[side]);
        const Move m=ply<6 ? legal[rng()%legal.size()] : decide(b,legal,side,urgency,policy);
        scored[side]=b.isCapture(m) || m.typeOf()==Move::PROMOTION;
        b.makeMove<true>(m);
    }
}
} // namespace chessgame
