#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstdint>
#include <random>

namespace four {

// Bit index 6 * column + row, from the bottom. Keep the four-cell
// scoring windows that can change on each drop.
struct Windows {
    std::array<std::array<uint64_t,13>,42> masks{};
    std::array<int,42> count{};
    Windows() {
        for (int c=0;c<7;++c) for (int r=0;r<6;++r) for (int delta : {1,5,6,7}) {
            if (delta!=1 && c>=4) continue;
            if ((delta==1 || delta==7) && r>=3) continue;
            if (delta==5 && r<3) continue;
            uint64_t mask=0;
            int first=6*c+r;
            for (int i=0;i<4;++i) mask|=uint64_t(1)<<(first+i*delta);
            for (int i=0;i<4;++i) {
                int sq=first+i*delta;
                masks[sq][count[sq]++]=mask;
            }
        }
    }
};
inline const Windows windows{};
constexpr int win=1000000;
constexpr int order[]={3,2,4,1,5,0,6};
struct Position {
    uint64_t board[2]={};
    int height[7]={};
    // Compute the change in score from the moving player's perspective.
    // Only unblocked windows score. A newly formed open three is a threat.
    int gain(int s,int col,bool &threat) const {
        constexpr int value[]={0,1,7,45};
        int sq=6*col+height[col], diff=std::min(col,6-col);
        threat=false;
        for (int i=0;i<windows.count[sq];++i) {
            uint64_t mask=windows.masks[sq][i];
            int ours=std::popcount(board[s]&mask);
            int theirs=std::popcount(board[1-s]&mask);
            if (ours==3) return win;
            if (!theirs) {
                diff+=value[ours+1]-value[ours];
                if (ours==2) threat=true;
            } else if (!ours) {
                diff+=value[theirs];
            }
        }
        return diff;
    }
    void drop(int s,int col) {
        assert(height[col]<6);
        board[s]|=uint64_t(1)<<(6*col+height[col]++);
    }
    int reply(int s) const {
        int best=0;
        bool threat;
        for (int c : order) if (height[c]<6)
            best=std::max(best,gain(s,c,threat));
        return best;
    }
};

inline int play(uint64_t seed, Decisions &policy) {
    std::mt19937_64 rng(seed);
    Position p;
    bool scored[2]={};
    for (int ply=0;ply<42;++ply) {
        int s=ply%2, col;
        if (ply<4) {
            col=int(rng()%7);
        } else {
            int immediate=-1, plan=-1, high=-2*win, deep=-2*win;
            for (int c : order) if (p.height[c]<6) {
                bool threat;
                int v=p.gain(s,c,threat);
                if (v>high) { high=v; immediate=c; }
                if (v!=win) {
                    auto next=p;
                    next.drop(s,c);
                    v-=next.reply(1-s);
                }
                if (v>deep) { deep=v; plan=c; }
            }
            int urgency=scored[1-s] ? 2 : int(scored[s]);
            col=(immediate!=plan && policy.choose(s,ply/14,urgency)) ? plan : immediate;
        }
        bool won=p.gain(s,col,scored[s])==win;
        p.drop(s,col);
        if (won) {
            policy.finish(ply+1,false);
            return s ? -1 : 1;
        }
    }
    policy.finish(42,false);
    return 0;
}
}
