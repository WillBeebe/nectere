#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <vector>
#include <thread>
#include <atomic>

using Policy = std::array<double,9>;
struct Decisions {
    std::mt19937_64 rng[2];
    int seat, plies=-1, offered=0, planned=0;
    bool capped=false;
    const Policy& policy;
    int first[2][9]{};
    Decisions(uint64_t seed, int s, const Policy& p) :
        rng{std::mt19937_64(seed+70000000),std::mt19937_64(seed+80000000)}, seat(s), policy(p) {}
    bool choose(int side,int stage,int urgency) {
        assert((side==0||side==1) && stage>=0 && stage<3 && urgency>=0 && urgency<3);
        int ctx=stage*3+urgency;
        double p=side==seat?policy[ctx]:0.5;
        bool plan=(rng[side]()>>11)*0x1p-53<p;
        if (side==seat) {++offered; planned+=plan;}
        if (!first[side][ctx]) first[side][ctx]=plan?2:1;
        return plan;
    }
    void finish(int n, bool c) {assert(plies==-1 && n>=0); plies=n; capped=c;}
};
#include "chess_game.hpp"
#include "checkers.hpp"
#include "fleet.hpp"
#include "four.hpp"

int main(int argc,char **argv) {
    if(argc!=5 && argc!=6) return 2;
    const bool probe=argc==6 && std::string(argv[5])=="probe";
    const bool council=argc==6 && std::string(argv[5])=="council";
    if(argc==6 && !probe && !council) return 2;
    using Play=int(*)(uint64_t,Decisions&);
    const Play games[]={chessgame::play,draughts::play,fleet::play,four::play};
    const int domain=std::stoi(argv[1]), workers=std::stoi(argv[2]);
    const bool training=std::string(argv[3])=="train";
    assert(domain>=0 && domain<4 && workers>0 && (training || domain<2));
    const int n=training?(domain<2?40000:10000):5000;
    std::vector<Policy> policies;
    if(training) policies.emplace_back();
    else {
        std::ifstream in(argv[3]);
        for(int a=0;a<(council?8:probe?7:5);++a) {
            Policy p;
            for(auto& v:p) {in>>v; assert(in && v>=0 && v<=1);}
            policies.push_back(p);
        }
    }
    std::atomic<int> next{0};
    std::vector<std::string> rows(n);
    std::vector<std::thread> threads;
    for(int j=0;j<workers;++j) threads.emplace_back([&]() {
        for (int i;(i=next.fetch_add(1))<n;) {
            const uint64_t seed=1000000+domain*1000000+(training?0:council?520000:probe?510000:500000)+i;
            std::ostringstream line;
            for (const auto& p:policies) for(int seat=training?-1:0;seat<(training?0:2);++seat) {
                Decisions d(seed,seat,p);
                int value=games[domain](seed,d);
                assert(d.plies>=0 && value>=-1 && value<=1 && (!d.capped || !value));
                if(training) {
                    line<<seed<<' '<<value<<' '<<d.plies<<' '<<d.capped<<' ';
                    for(auto& side:d.first) for(int v:side) line<<v;
                } else {
                    if(line.tellp()==0) line<<seed;
                    line<<' '<<(seat?-value:value)<<' '<<d.plies<<' '<<d.capped<<' '<<d.offered<<' '<<d.planned;
                }
            }
            rows[i]=line.str();
        }
    });
    for(auto& t:threads) t.join();
    std::ofstream out(argv[4]);
    for(const auto& row:rows) out<<row<<'\n';
    out.close();
    if(!out) return 3;
    std::cout<<domain<<" "<<(training?"training":"evaluation")<<" "<<n*policies.size()*(training?1:2)<<" games\n";
}
