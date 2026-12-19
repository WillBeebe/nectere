// One process, one thread, interleaved order. Includes both players' CPU time.
#include <ctime>
#include "router.hpp"
#include "chess_fast.hpp"
#include "checkers_search.hpp"
int main(int argc,char** argv) {
    if(argc!=4) return 2;
    for(int domain:{0,1}) {
        Config conf;
        conf.load(argv[domain+1]);
        auto game=domain?deepcheck::play:fastchess::play;
        std::vector<int> arms={PLAN,ORDER,THREE,FORCE,ADAPT,FOUR,COMBO};
        if(!domain) arms.push_back(FAST);
        int n=std::stoi(argv[3]);
        for(int rep=-1;rep<5;++rep) {
            std::rotate(arms.begin(),arms.begin()+3,arms.end());
            for(int a:arms) {
                uint64_t visits=0;
                int sum=0;
                auto start=std::clock();
                int k=rep<0 ? 3:n;
                for(int i=0;i<k;++i) for(int w:{0,1}) {
                    uint64_t seed=domain*1000000+1750000+i;
                    Router r(conf,seed,w,a,1);
                    int z=game(seed,r);
                    visits+=r.nodes;
                    sum+=(w?-z:z)+1;
                }
                double ms=1000.*(std::clock()-start)/CLOCKS_PER_SEC/(2*k);
                if(rep>=0) std::cout<<domain<<" "<<rep<<" "<<names[a]<<" "<<ms<<" "<<visits<<" "<<sum<<"\n";
            }
        }
    }
}
