// Split an iterative search at a fixed node count without restarting the tree.
void budgetCheck();
#include "core.hpp"

constexpr uint64_t probeLimit=8192;
uint64_t limit, completedNodes;
int depthDone;
bool requested;
std::string chosen;
int score;
struct Stop {};
struct Pass {int score;std::string choice;uint64_t nodes;};
std::vector<Pass> passes;
int roots, captures, pieces, inCheck, staticEval, rootQ, fromPly;

void probe(){
    requested=true;
    std::cout<<"P "<<chosen<<" "<<depthDone<<" "<<score<<" "<<nodes<<" "<<completedNodes
             <<" "<<roots<<" "<<captures<<" "<<pieces<<" "<<inCheck<<" "<<staticEval
             <<" "<<rootQ<<" "<<fromPly<<" "<<hits<<" "<<returns<<" "<<cuts;
    for(auto &p:passes)std::cout<<" "<<p.choice<<" "<<p.score<<" "<<p.nodes;
    std::cout<<std::endl;
    if(!(std::cin>>limit)||limit<probeLimit)std::exit(4);
    std::cin.ignore(512,'\n');
}
void budgetCheck(){
    if(nodes==probeLimit&&!requested)probe();
    if(nodes>=limit)throw Stop{};
}

void run(const std::string &fen){
    Board b(fen);
    Movelist legal; movegen::legalmoves(legal,b);
    if(legal.empty())std::exit(2);
    roots=legal.size(); pieces=b.occ().count(); inCheck=b.inCheck();
    staticEval=evaluate(b);captures=0;rootQ=b.pieces(PieceType::QUEEN).count();
    fromPly=b.fullMoveNumber();
    requested=false;limit=probeLimit;completedNodes=0;
    ++generation;selective=true;useCache=true;
    nodes=hits=returns=cuts=reduced=restored=nullcut=0;
    std::memset(killers,0,sizeof(killers));std::memset(history,0,sizeof(history));
    std::vector<Option> turns;
    for(auto m:legal){
        captures+=b.isCapture(m);
        turns.push_back({m,uci::moveToUci(m),rankMove(b,m,0,0)});
    }
    depthDone=0;score=staticEval;chosen=turns.front().name;passes.clear();
    try{
        if(roots>1)for(int d=1;d<=14;d++){
            int best=-infinity;
            std::string choice;
            std::stable_sort(turns.begin(),turns.end(),[](auto &a,auto &b){return a.order>b.order;});
            for(auto &turn:turns){
                b.makeMove(turn.m);
                int a=best-(turn.name<choice),s;
                if(best==-infinity)s=-traverse(b,d-1,-infinity,infinity,1,true);
                else{
                    s=-traverse(b,d-1,-a-1,-a,1,true);
                    if(s>a)s=-traverse(b,d-1,-infinity,-a,1,true);
                }
                b.unmakeMove(turn.m);
                turn.order=s;
                if(s>a){best=s;choice=turn.name;}
            }
            depthDone=d;score=best;chosen=choice;
            completedNodes=nodes;passes.push_back({best,choice,nodes});
            if(std::abs(best)>29000)break;
        }
    }catch(const Stop&){}
    if(!requested)probe();
    std::cout<<"R "<<chosen<<" "<<depthDone<<" "<<score<<" "<<nodes<<" "<<(nodes-completedNodes)
             <<" "<<hits<<" "<<returns<<" "<<cuts<<std::endl;
}
int main(){
    init();
    std::string fen;
    while(std::getline(std::cin,fen))run(fen);
    return 0;
}
