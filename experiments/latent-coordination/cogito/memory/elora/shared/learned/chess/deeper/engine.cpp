// Fixed-depth chess benchmark. Keep the original material/position evaluator.
#define main original_main
#include "../engine.cpp"
#undef main
#include <vector>
#include <cstring>

struct Entry {
    uint64_t key;
    unsigned stamp;
    uint16_t hint;
    int16_t score;
    int8_t depth;
    uint8_t ply,flag,clock;
};
constexpr int EXACT=1,UPPER=2,LOWER=3;
Entry cache[1<<19];
unsigned stamp;
uint64_t reused,cutoffs;
int killer[64][2],hist[2][64][64];

inline int priority(const Board& b,Move m,int hint,int ply) {
    if(m.move()==hint)return 500000;
    int from=m.from().index(),to=m.to().index();
    int moving=b.at(m.from()).type();
    if(m.typeOf()==Move::PROMOTION)return 200000+value[m.promotionType()];
    if(b.isCapture(m))return 100000+value[b.at(m.to()).type()]*16-value[moving];
    if(killer[ply][0]==m.move())return 90000;
    if(killer[ply][1]==m.move())return 80000;
    int mirror=b.sideToMove()==Color::WHITE?0:56;
    auto p=table[b.occ().count()<=11][moving];
    return std::min(hist[b.sideToMove()][from][to],50000)+p[to^mirror]-p[from^mirror];
}
int solve(Board& b,int depth,int extra,int alpha,int beta,int ply) {
    ++nodes;
    const bool check=b.inCheck();
    if(depth<=0&&!extra){
        if(!movegen::anylegalmoves(b))return check?-30000+ply:0;
        if(b.isInsufficientMaterial()||b.isHalfMoveDraw())return 0;
        return evaluate(b);
    }
    auto key=b.hash();
    auto& e=cache[key&((1<<19)-1)];
    int hint=0;
    if(e.stamp==stamp&&e.key==key){
        hint=e.hint;
        if(e.depth==depth&&e.ply==ply&&e.clock==b.halfMoveClock()&&
           (e.flag==EXACT||(e.flag==UPPER&&e.score<=alpha)||(e.flag==LOWER&&e.score>=beta))){++reused;return e.score;}
    }
    int oldAlpha=alpha;
    int best=-32000;
    int bm=0;
    if(depth<=0&&!check){
        best=evaluate(b);
        if(best>=beta){
            if(!movegen::anylegalmoves(b)||b.isInsufficientMaterial()||b.isHalfMoveDraw())return 0;
            return best;
        }
        alpha=std::max(alpha,best);
    }
    Movelist moves;
    movegen::legalmoves(moves,b);
    if(moves.empty())return check?-30000+ply:0;
    if(b.isInsufficientMaterial()||b.isHalfMoveDraw())return 0;
    int sizes=0;
    int order[256];
    for(auto m:moves){
        if(depth<=0&&!check&&!b.isCapture(m)&&m.typeOf()!=Move::PROMOTION)continue;
        moves[sizes]=m;
        order[sizes++]=priority(b,m,hint,ply);
    }
    for(int i=0;i<sizes;i++) {
        int p=i;
        for(int j=i+1;j<sizes;j++)if(order[j]>order[p])p=j;
        Move m=moves[p];
        moves[p]=moves[i];order[p]=order[i];
        b.makeMove(m);
        int v;
        int ext=extra-(depth<=0);
        if(i&&alpha+1<beta){
            v=-solve(b,depth-1,ext,-alpha-1,-alpha,ply+1);
            if(v>alpha&&v<beta)v=-solve(b,depth-1,ext,-beta,-alpha,ply+1);
        }else v=-solve(b,depth-1,ext,-beta,-alpha,ply+1);
        b.unmakeMove(m);
        if(v>best){best=v;bm=m.move();}
        if(v>=beta){
            ++cutoffs;
            if(depth>0&&!b.isCapture(m)){
                if(killer[ply][0]!=m.move()){killer[ply][1]=killer[ply][0];killer[ply][0]=m.move();}
                hist[b.sideToMove()][m.from().index()][m.to().index()]+=depth*depth;
            }
            break;
        }
        alpha=std::max(alpha,best);
    }
    e.key=key;e.stamp=stamp;e.hint=bm;e.score=best;e.clock=b.halfMoveClock();
    e.depth=depth;e.ply=ply;e.flag=best<=oldAlpha?UPPER:best>=beta?LOWER:EXACT;
    return best;
}

int main(){
    init();
    std::string line;
    while(std::getline(std::cin,line)){
        int depth,extra;
        std::istringstream in(line);
        in>>depth>>extra>>std::ws;
        std::string fen;
        std::getline(in,fen);
        if(depth<1||depth>20||extra!=2)return 1;
        Board b(fen);
        Movelist ms;
        movegen::legalmoves(ms,b);
        if(ms.empty())return 2;
        struct Turn{Move m;std::string name;int order;};
        std::vector<Turn> turns;
        ++stamp;nodes=0;reused=cutoffs=0;
        memset(killer,0,sizeof(killer));memset(hist,0,sizeof(hist));
        for(auto m:ms)turns.push_back({m,uci::moveToUci(m),priority(b,m,0,0)});
        std::string choice;
        int best;
        for(int d=1;d<=depth;d++){
            std::stable_sort(turns.begin(),turns.end(),[](auto& a,auto& b){return a.order>b.order;});
            best=-32000;choice="";
            for(auto &turn:turns){
                // A lexically earlier tie must receive a full re-search.
                int a=best-(turn.name<choice);
                b.makeMove(turn.m);
                int v;
                if(best==-32000)v=-solve(b,d-1,extra,-32000,32000,1);
                else{
                    v=-solve(b,d-1,extra,-a-1,-a,1);
                    if(v>a)v=-solve(b,d-1,extra,-32000,-a,1);
                }
                b.unmakeMove(turn.m);
                turn.order=v;
                if(v>a){best=v;choice=turn.name;}
            }
        }
        if(std::getenv("CHESS_STATS"))
            std::cerr<<reused<<' '<<cutoffs<<' '<<ms.size()<<std::endl;
        std::cout<<choice<<' '<<best<<' '<<nodes<<std::endl;
    }
}
