#pragma once
#include "../checkers.hpp"
#include <algorithm>
#include <cassert>

namespace deepcheck {
using draughts::Board;
using draughts::Turn;
using draughts::Turns;
constexpr int win = 30000, infinity = 100000;

struct Picks {
    int immediate, planned, regret;
};

struct Search {
    struct Candidate {
        int index, rank, quick;
    };
    std::vector<Candidate> order;
    std::array<Turns,4> children;
    std::uint64_t nodes = 0;

    Search() {
        order.reserve(24);
        for (auto &v : children) v.reserve(24);
    }

    // Raise a likely refutation without running static evaluations on unseen
    // leaves. Prefer crowns, then captures of more material or central landings.
    static void promote(Turns &list, const Board &before, int side) {
        if (list.size()<2) return;
        int best=-1;
        auto first=list.begin();
        for (auto it=list.begin();it!=list.end();++it) {
            const auto &next=it->next;
            auto landing = next.pieces[side] & ~before.pieces[side];
            int key = 8*int(it->crown) + int(bool(landing & 0x00003c3c3c3c0000ULL));
            if (it->capture) {
                auto removed = before.pieces[1-side] & ~next.pieces[1-side];
                key += 12*std::popcount(removed) + 6*std::popcount(removed & before.kings);
            }
            if (key>best) { best=key; first=it; }
        }
        if (first!=list.begin()) std::iter_swap(first,list.begin());
    }

    Picks two(const Turns &moves,int side,int start,bool ordered) {
        const int n=int(moves.size());
        order.clear();
        int immediate=-infinity, now=start;
        for (int j=0;j<n;++j) {
            int k=(start+j)%n;
            ++nodes;
            int v=score(moves[k].next,side);
            order.push_back({k,j,v});
            if (v>immediate) { immediate=v; now=k; }
        }
        if (ordered)
            std::sort(order.begin(),order.end(),[](Candidate a,Candidate b){
                return a.quick!=b.quick ? a.quick>b.quick : a.rank<b.rank;
            });
        int plan=-infinity, best_rank=n, later=start, regret=0;
        auto &replies=children[0];
        for (auto c:order) {
            const Board &next=moves[c.index].next;
            legal(next,1-side,replies);
            if (ordered) promote(replies,next,1-side);
            int worst=win;
            // An earlier candidate in the seeded order must beat a tied
            // incumbent. Refuting it requires a strictly lower score.
            bool earlier=c.rank<best_rank;
            for (const auto &r:replies) {
                ++nodes;
                worst=std::min(worst,score(r.next,side));
                if (worst<plan || (!earlier && worst==plan)) break;
            }
            if (worst>plan || (earlier && worst==plan)) {
                plan=worst; best_rank=c.rank; later=c.index; regret=immediate-c.quick;
            }
        }
        return {now,later,regret};
    }

    int search(const Board &b,int side,int depth,int extra,int ply,int alpha,int beta) {
        ++nodes;
        if (!depth && !extra) return score(b,side);
        auto &list=children[ply-1];
        legal(b,side,list);
        if (list.empty()) return -win;
        // With captures mandatory there is no option to stop on a capture.
        // Each full multi-jump counts as one ply.
        if (!depth && !list.front().capture) return score(b,side);
        promote(list,b,side);
        int best=-infinity;
        for (const auto &m:list) {
            int v=-search(m.next,1-side,depth ? depth-1 : 0,depth ? extra : extra-1,
                          ply+1,-beta,-alpha);
            best=std::max(best,v);
            alpha=std::max(alpha,v);
            if (alpha>=beta) break;
        }
        return best;
    }

    int deeper(const Turns &moves,int side,int start,int mode) {
        const int n=int(moves.size());
        int best=-infinity, pick=start;
        assert(mode==2 || mode==3 || mode==6 || mode==7);
        int remaining=mode==7 ? 3 : mode==3 ? 1 : 2;
        int captures=(mode==3 || mode==6) ? 2 : 0;
        for (int j=0;j<n;++j) {
            int k=(start+j)%n;
            int v=-search(moves[k].next,1-side,remaining,captures,
                          1,-infinity,-best);
            if (v>best) { best=v; pick=k; }
        }
        return pick;
    }
};

inline int play(std::uint64_t seed,Router &r) {
    std::mt19937_64 rng(seed);
    Board board=draughts::initial();
    std::array<Board,81> history;
    Turns moves;
    moves.reserve(24);
    Search s;
    int quiet=0;
    bool scored[2]{};
    for (int ply=0;;++ply) {
        int side=ply%2;
        legal(board,side,moves);
        if (moves.empty()) {
            r.finish(ply,false);
            return side ? 1 : -1;
        }
        int visits=1;
        for (int i=quiet-2;i>=0;i-=2) visits += history[i]==board;
        if (visits>=3 || quiet>=80 || ply>=500) {
            r.finish(ply,ply>=500 && visits<3 && quiet<80);
            return 0;
        }
        history[quiet]=board;
        int n=int(moves.size());
        int pick=int(rng()%n);
        if (ply>=6 && n>1) {
            const int mode=r.mode(side);
            s.nodes=0;
            if (mode==2 || mode==3 || mode==6 || mode==7) {
                pick=s.deeper(moves,side,pick,mode);
            } else {
                Picks p=s.two(moves,side,pick,mode==1);
                bool disagree=moves[p.immediate].next!=moves[p.planned].next;
                int action=1;
                if (mode==4 || (mode==0 && disagree)) {
                    int pieces=std::popcount(board.pieces[0] | board.pieces[1]);
                    int stage=pieces>16 ? 0 : pieces>8 ? 1 : 2;
                    int urgency=scored[1-side] ? 2 : scored[side] ? 1 : 0;
                    const Turn &plan=moves[p.planned];
                    action=r.select(side,stage,urgency,disagree,p.regret,n,plan.capture || plan.crown);
                }
                if (action>=2) pick=s.deeper(moves,side,pick,action);
                else pick=action ? p.planned : p.immediate;
            }
            r.count(side,s.nodes);
        }
        const auto &chosen=moves[pick];
        scored[side]=chosen.capture || chosen.crown;
        quiet=chosen.king && !chosen.capture ? quiet+1 : 0;
        board=chosen.next;
    }
}
} // namespace deepcheck
