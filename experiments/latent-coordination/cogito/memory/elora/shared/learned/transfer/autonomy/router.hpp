#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using Features=std::array<int,9>;
enum Arm {HOME, MORE, TRUST, ASK, COIN, PLAN, ORDER, THREE, FORCE, ADAPT, LOTTERY, FAST, COMBO, FOUR,
          IMMEDIATE_TEST, PLAN_TEST, BASE_TEST, THREE_TEST, FORCE_TEST};
constexpr const char* names[]={"home","more","trust","ask","coin","plan","order","three","force","adapt","lottery","fast","combo","four"};
struct Node {
    int feature, threshold, left, right;
    double prediction;
};
struct Tree {
    std::vector<Node> nodes;
    double predict(const Features& x) const {
        size_t i=0;
        while (nodes.at(i).feature>=0) {
            const auto& n=nodes[i];
            i=x.at(n.feature)<=n.threshold?n.left:n.right;
        }
        return nodes[i].prediction;
    }
};
struct Config {
    std::array<double,9> home{},more{},trust{};
    std::array<Tree,5> models;
    double price=0.,call=0.,three=0.,force=0.;
    void load(const char* path) {
        std::ifstream in(path);
        for(auto* a:{&home,&more,&trust})
            for(double& p:*a) { in>>p; assert(in && p>=0 && p<=1); }
        int size;
        if(!(in>>price>>call>>three>>force)) return;
        assert(call>=0 && call<=1 && three+force<=1.0000001);
        for(auto& t:models) {
            in>>size; assert(in && size>0 && size<1000);
            t.nodes.resize(size);
            for(auto& v:t.nodes) {
                in>>v.feature>>v.threshold>>v.left>>v.right>>v.prediction;
                assert(in && std::isfinite(v.prediction));
            }
        }
    }
};

// Enables the unchanged parent headers for baseline equivalence checks.
struct Decisions {
    bool choose(int,int,int) { return true; }
    void finish(int,bool) {}
};

struct Router {
    const Config& c;
    const int who,arm,opponent,target;
    std::mt19937_64 coins[2], lottery;
    uint64_t nodes=0, rivalNodes=0;
    int plies=-1, capped=0, turns=0, disagree=0, asks=0, plan=0, deepen=0, tactical=0;
    bool found=false;
    Features saved{};
    uint64_t before=0, through=0;
    Router(const Config& cfg,uint64_t seed,int side,int policy,int opp,int at=0):
        c(cfg),who(side),arm(policy),opponent(opp),target(at),
        coins{std::mt19937_64(seed+70000000),std::mt19937_64(seed+80000000)},
        lottery(seed+90000000+side) {}
    int mode(int side) const {
        if(side!=who) return opponent==2 ? 3 : opponent==3 ? 2 : opponent==4 ? 6 : 0;
        if(arm==COMBO || arm==FOUR) return arm==COMBO?6:7;
        if(arm==FAST) return 5;
        if(arm>=ORDER && arm<=FORCE) return arm-ORDER+1;
        if(arm==ADAPT || arm==LOTTERY || arm>=BASE_TEST) return 4;
        return 0;
    }
    void count(int side,uint64_t n) {
        if(side==who) {
            nodes+=n;
            if(found && !through) through=n;
        } else rivalNodes+=n;
    }
    void finish(int n,bool stop) {assert(plies<0); plies=n; capped=stop;}
    static double draw(std::mt19937_64& g) {return (g()>>11)*0x1p-53;}
    int select(int side,int stage,int urgency,bool diff,int regret,int choices,bool hot) {
        if(side!=who) return opponent || !diff || draw(coins[side])<.5;
        assert(stage>=0 && stage<3 && urgency>=0 && urgency<3 && regret>=0);
        ++turns;
        disagree+=diff;
        int ctx=3*stage+urgency;
        const Features x={ctx,stage,urgency,int(diff),std::min(regret,1500),choices,int(hot),turns,disagree};
        if (arm>=IMMEDIATE_TEST && turns==target) {
            found=true;
            saved=x;
            before=nodes;
            if (arm==IMMEDIATE_TEST) {if(diff) draw(coins[side]); return 0;}
            if (arm==PLAN_TEST) {if(diff) draw(coins[side]); return 1;}
            return arm==THREE_TEST?2:arm==FORCE_TEST?3:1;
        }
        if (arm>=BASE_TEST) return 1;
        if (arm==ADAPT || arm==LOTTERY) {
            int option=1;
            if(arm==LOTTERY) {
                double z=draw(lottery);
                option=z<c.three?2:z<c.three+c.force?3:1;
            } else {
                double d=c.models[1].predict(x)-c.price*c.models[3].predict(x);
                double q=c.models[2].predict(x)-c.price*c.models[4].predict(x);
                if(std::max(d,q)>0) option=d>q?2:3;
            }
            deepen+=option==2; tactical+=option==3;
            return option;
        }
        if(!diff) return 1;
        if(arm==PLAN) {++plan;return 1;}
        double p=arm==MORE?c.more[ctx]:c.home[ctx];
        bool call=arm==TRUST || (arm==ASK && c.models[0].predict(x)>0) ||
                  (arm==COIN && draw(lottery)<c.call);
        if(call) {++asks;p=c.trust[ctx];}
        bool use=draw(coins[side])<p;
        plan+=use;
        return use;
    }
};
