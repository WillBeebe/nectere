// Iterative-deepening version of the parent search. One hard cap per turn.
// P records are emitted only after every root move in a pass has been searched.
void budgetCheck();
#include "core.hpp"

struct OutOfNodes {};
uint64_t allowance;
void budgetCheck() {
    if (nodes >= allowance) throw OutOfNodes{};
}

void run(const std::string& fen) {
    Board b(fen);
    Movelist legal;
    movegen::legalmoves(legal, b);
    if (legal.empty()) std::exit(2);
    ++generation;
    selective = useCache = true;
    nodes = hits = returns = cuts = reduced = restored = nullcut = 0;
    std::memset(killers, 0, sizeof(killers));
    std::memset(history, 0, sizeof(history));
    std::vector<Option> turns;
    for (auto m : legal) turns.push_back({m, uci::moveToUci(m), rankMove(b,m,0,0)});
    std::string choice = turns.front().name;
    int depth = 0, score = evaluate(b);
    uint64_t complete = 0;
    try {
        if (turns.size() > 1) for (int d=1; d<=14; ++d) {
            int best = -infinity, leaders = 0;
            std::string lead;
            std::stable_sort(turns.begin(), turns.end(), [](auto& a,auto& b){return a.order>b.order;});
            for (auto& turn : turns) {
                b.makeMove(turn.m);
                int a=best-(turn.name<lead), s;
                if (best == -infinity) s=-traverse(b,d-1,-infinity,infinity,1,true);
                else {
                    s=-traverse(b,d-1,-a-1,-a,1,true);
                    if (s>a) s=-traverse(b,d-1,-infinity,-a,1,true);
                }
                b.unmakeMove(turn.m);
                turn.order=s;
                if (s>a) {best=s;lead=turn.name;++leaders;}
            }
            choice=lead; depth=d; score=best; complete=nodes;
            bool ask = d>=3 && d<14 && std::abs(score)<=29000 && nodes<allowance;
            std::cout<<"P "<<choice<<" "<<depth<<" "<<score<<" "<<nodes<<" "
                     <<hits<<" "<<returns<<" "<<cuts<<" "<<reduced<<" "<<restored<<" "
                     <<nullcut<<" "<<leaders<<" "<<ask<<'\n';
            if (ask) {
                std::cout.flush();
                int go;
                if (!(std::cin>>go) || (go!=0 && go!=1)) std::exit(3);
                if (!go) break;
            }
            if (nodes==allowance || std::abs(score)>29000) break;
        }
    } catch (const OutOfNodes&) {}
    std::cout<<"R "<<choice<<" "<<depth<<" "<<score<<" "<<nodes<<" "<<nodes-complete<<std::endl;
}

int main(){
    init();
    std::string fen;
    while (std::cin>>allowance>>std::ws && std::getline(std::cin,fen)) {
        if (allowance<1 || allowance>196608) return 4;
        run(fen);
    }
}
