// Hold local inputs and the action coin still. Substitute opposite recommendations.
// Only a real consultation may change the decision.
#include "router.hpp"

int main(int argc,char** argv) {
    assert(argc==3);
    for (int g=0;g<2;++g) {
        Config reject,accept;
        reject.load(argv[g+1]);
        accept=reject;
        reject.trust.fill(0);
        accept.trust.fill(1);
        int consulted=0,ignored=0;
        for(int stage:{0,1,2}) for(int urgency:{0,1,2}) for(int cost:{0,15,32,180,320})
        for(int moves:{3,7,10,26,34}) for(int tactical:{0,1}) for(int j:{1,4,8,13,18}) {
            uint64_t seed=6000000+consulted+ignored;
            Router a(reject,seed,0,ASK,0),b(accept,seed,0,ASK,0);
            a.turns=b.turns=a.disagree=b.disagree=j-1;
            int x=a.select(0,stage,urgency,true,cost,moves,tactical);
            int y=b.select(0,stage,urgency,true,cost,moves,tactical);
            assert(a.asks==b.asks && a.asks==(x!=y));
            if(a.asks) {
                assert(x==0 && y==1);
                ++consulted;
            } else ++ignored;
        }
        assert(consulted>0 && ignored>0);
        std::cout<<"Domain "<<g<<" consulted "<<consulted<<" ignored "<<ignored<<"\n";
    }
}
