#pragma once
#include <array>
#include <cassert>
#include <cstdint>
#include <random>

namespace fleet {

// Five independent placement sets. Both length-three vessels contribute.
constexpr std::array<int,5> lengths{5,4,3,3,2};
using Grid = std::array<bool,100>;
struct Segment {
    int start, step, length;
};
struct Layouts {
    std::array<Segment,760> segments{};
    std::array<std::array<int,34>,100> through{};
    std::array<int,100> count{};
    Layouts() {
        int id = 0;
        for (int size : lengths) for (int step : {1,10}) for (int sq=0;sq<100;++sq) {
            if ((step==1 ? sq%10 : sq/10)+size>10) continue;
            segments[id]={sq,step,size};
            for (int i=0;i<size;++i) {
                int j=sq+i*step;
                through[j][count[j]++]=id;
            }
            ++id;
        }
        assert(id==760);
    }
};
inline const Layouts layouts{};

inline Grid deploy(std::mt19937_64 &rng) {
    Grid occupied{};
    int offset=0;
    for (int size : lengths) {
        int choices=20*(11-size);
        for (;;) {
            auto s=layouts.segments[offset+rng()%choices];
            bool clear=true;
            for (int i=0;i<size;++i) clear &= !occupied[s.start+i*s.step];
            if (!clear) continue;
            for (int i=0;i<size;++i) occupied[s.start+i*s.step]=true;
            break;
        }
        offset+=choices;
    }
    return occupied;
}

// A player only sees its own shots and their binary outcomes. The density
// approximation treats ship placements independently, allowing overlap.
struct Knowledge {
    Grid fired{};
    std::array<int,100> neighbors{}, density=layouts.count;
    std::array<int,760> weight{};
    int hits=0;
    Knowledge() { weight.fill(1); }

    void observe(int sq, bool hit) {
        assert(!fired[sq]);
        fired[sq]=true;
        if (hit) {
            ++hits;
            if (sq%10>0) ++neighbors[sq-1];
            if (sq%10<9) ++neighbors[sq+1];
            if (sq>=10) ++neighbors[sq-10];
            if (sq<90) ++neighbors[sq+10];
        }
        for (int n=0;n<layouts.count[sq];++n) {
            int id=layouts.through[sq][n];
            if (!weight[id]) continue;
            int next=hit ? 8*weight[id] : 0;
            auto s=layouts.segments[id];
            for (int i=0;i<s.length;++i)
                density[s.start+i*s.step]+=next-weight[id];
            weight[id]=next;
        }
    }

    int shot(int start, int side, int stage, int urgency, Decisions &policy) const {
        int a=-1,b=-1;
        for (int i=0,j=start;i<100;++i,j=(j==99 ? 0 : j+1)) {
            if (fired[j]) continue;
            if (a<0 || neighbors[j]>neighbors[a]) a=j;
            if (b<0 || density[j]>density[b]) b=j;
        }
        assert(a>=0 && b>=0);
        return a!=b && policy.choose(side,stage,urgency) ? b : a;
    }
};

inline int play(uint64_t seed, Decisions &policy) {
    std::mt19937_64 rng(seed);
    const Grid boards[2]={deploy(rng),deploy(rng)};
    Knowledge players[2];
    bool previous[2]={};
    for (int ply=0;ply<200;++ply) {
        int side=ply%2;
        int urgency=previous[1-side] ? 2 : int(previous[side]);
        auto &p=players[side];
        int sq=p.shot(int(rng()%100),side,(ply>=50)+(ply>=100),urgency,policy);
        previous[side]=boards[1-side][sq];
        p.observe(sq,previous[side]);
        if (p.hits==17) {
            policy.finish(ply+1,false);
            return side ? -1 : 1;
        }
    }
    assert(false && "all vessels must have been hit");
    policy.finish(200,true);
    return 0;
}
}
