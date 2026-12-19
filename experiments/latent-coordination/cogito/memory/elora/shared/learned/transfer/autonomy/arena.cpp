#include "router.hpp"
#include "chess_search.hpp"
#include "chess_fast.hpp"
#include "checkers_search.hpp"

using Game=int(*)(uint64_t,Router&);
struct Trial {
    const Config& conf;
    Game game;
    uint64_t seed;
    int seat,opp;
    int play(Router& r) const {
        int z=game(seed,r);
        // The seeded chess opening can itself end in checkmate in four plies.
        assert(r.plies>=4 && z>=-1 && z<=1 && (!r.capped || !z));
        return seat ? -z : z;
    }
    void sample(std::ostream& out,bool peers) const {
        std::mt19937_64 random(seed+60000000+seat);
        const int target=1+random()%(peers?15:32);
        Router base(conf,seed,seat,peers?IMMEDIATE_TEST:BASE_TEST,opp,target);
        int first=play(base);
        if(!base.found) return;
        assert(base.through>0);
        out<<seed<<' '<<seat<<' '<<opp<<' '<<int(peers);
        for(int x:base.saved) out<<' '<<x;
        out<<' '<<first<<' '<<base.through;
        for(int arm=(peers?PLAN_TEST:THREE_TEST);arm<=(peers?PLAN_TEST:FORCE_TEST);++arm) {
            Router repeat(conf,seed,seat,arm,opp,target);
            int z=play(repeat);
            assert(repeat.found && repeat.before==base.before && base.saved==repeat.saved);
            assert(peers?repeat.through==base.through:repeat.through>base.through);
            out<<' '<<z<<' '<<repeat.through;
        }
        out<<'\n';
    }
    void compare(std::ostream& out, int arm) const {
        Router r(conf,seed,seat,arm,opp);
        int z=play(r);
        out<<seed<<' '<<seat<<' '<<opp<<' '<<names[arm]<<' '<<z<<' '<<r.plies<<' '<<r.capped
           <<' '<<r.nodes<<' '<<r.turns<<' '<<r.disagree<<' '<<r.asks<<' '<<r.plan<<' '<<r.deepen<<' '<<r.tactical<<'\n';
    }
};

int main(int argc,char**argv) {
    if(argc<9) return 2;
    int domain=std::stoi(argv[1]),n=std::stoi(argv[2]),worker=std::stoi(argv[3]);
    int start=std::stoi(argv[4]),opponent=std::stoi(argv[5]);
    assert(worker>0 && n>0 && (domain==0 || domain==1));
    bool train=std::string(argv[8])=="train";
    Config conf;
    conf.load(argv[6]);
    std::vector<std::string> rows(n);
    std::vector<std::thread> team;
    std::atomic<int> next=0;
    Game game=domain?deepcheck::play:fastchess::play;
    std::vector<int> arms;
    if(!train) for(int i=8;i<argc;i++) {
        int a=std::stoi(argv[i]);
        assert(a>=HOME && a<=FOUR && !(domain && a==FAST));
        arms.push_back(a);
    }
    auto begin=std::chrono::steady_clock::now();
    for(int k=0;k<worker;++k) team.emplace_back([&]() {
        for(int i;(i=next.fetch_add(1))<n;) {
            std::ostringstream out;
            for(int seat=0;seat<2;++seat) {
                Trial t{conf,game,uint64_t(start+i),seat,opponent<0 ? int(i%2) : opponent};
                if(train) {t.sample(out,true);t.sample(out,false);}
                else for(int a:arms)t.compare(out,a);
            }
            rows[i]=out.str();
        }
    });
    for(auto& t:team)t.join();
    std::ofstream f(argv[7]);
    for(auto& s:rows) f<<s;
    f.close();
    if(!f) return 1;
    std::cout<<argv[7]<<" "<<std::chrono::duration<double>(std::chrono::steady_clock::now()-begin).count()<<"s\n";
}
