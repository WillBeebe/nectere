// Repeat the final match with costs for both players and a longer chess safety stop.
#include "router.hpp"
#include "chess_fast.hpp"
#include "checkers_search.hpp"

int main(int argc,char** argv) {
    if(argc!=3) return 2;
    Config cfg;
    for(int d:{0,1}) {
        const int n=1000;
        std::atomic<int> cursor=0;
        std::vector<std::thread> workers;
        std::vector<std::string> lines(n);
        for(int j=0;j<std::stoi(argv[1]);++j)workers.emplace_back([&](){
            for(int i;(i=cursor.fetch_add(1))<n;) {
                auto seed=uint64_t(1700000+1000000*d+i);
                std::ostringstream out;
                for(int seat:{0,1}) {
                    Router player(cfg,seed,seat,FOUR,4);
                    int v=(d?deepcheck::play:fastchess::match<512>)(seed,player);
                    out<<seed<<' '<<seat<<' '<<(seat?-v:v)<<' '<<player.plies<<' '<<player.capped
                       <<' '<<player.nodes<<' '<<player.rivalNodes<<'\n';
                }
                lines[i]=out.str();
            }
        });
        for(auto& worker:workers) worker.join();
        std::ofstream out(std::string(argv[2])+std::to_string(d));
        for(const auto& s:lines)out<<s;
        out.close();
        if(!out) return 1;
    }
}
