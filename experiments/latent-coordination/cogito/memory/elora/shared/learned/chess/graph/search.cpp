// Practical full-root search. Set mode=exact for unreduced fixed-depth search.
// Input: mode depth allow-table FEN. Uses the same evaluator as the first panel.
#define main previous_player
#include "../engine.cpp"
#undef main
#include <cmath>
#include <cstring>
#include <vector>
#include <chrono>
using Clock=std::chrono::steady_clock;
constexpr int infinity=32000, mate=30000;
struct Memo {
    uint64_t key;
    uint32_t generation;
    int16_t score;
    uint16_t move;
    int8_t depth, ply;
    uint8_t type,clock;
};
constexpr int N=1<<21;
Memo graph[N];
uint32_t generation;
uint64_t hits, returns, cuts, reduced, restored, nullcut;
bool selective, useCache;
int killers[64][2], history[2][64][64];

int rankMove(const Board& b, Move m, int hint, int ply) {
    if(m.move()==hint) return 10000000;
    if(m.typeOf()==Move::PROMOTION) return 2000000+value[m.promotionType()];
    int piece=b.at(m.from()).type();
    if(b.isCapture(m)) return 1000000+16*value[b.at(m.to()).type()]-value[piece];
    if(killers[ply][0]==m.move())return 900000;
    if(killers[ply][1]==m.move())return 800000;
    int col=b.sideToMove(),a=m.from().index(),z=m.to().index(),mirror=col?56:0;
    auto pt=table[b.occ().count()<=11][piece];
    return history[col][a][z]+pt[z^mirror]-pt[a^mirror];
}
int traverse(Board& b,int depth,int alpha,int beta,int ply,bool nullOK) {
    ++nodes;
    const bool check=b.inCheck();
    if(depth<=-2){
        if(!movegen::anylegalmoves(b))return check?-mate+ply:0;
        if(b.isHalfMoveDraw()||b.isInsufficientMaterial())return 0;
        return evaluate(b);
    }
    const auto h=b.hash();
    auto &slot=graph[h&(N-1)];
    int hint=0;
    if(useCache && slot.generation==generation && slot.key==h){
        ++hits;hint=slot.move;
        if(slot.depth==depth&&slot.ply==ply&&slot.clock==b.halfMoveClock()&&
            (slot.type==1||(slot.type==2&&slot.score>=beta)||(slot.type==3&&slot.score<=alpha))){
            ++returns;return slot.score;
        }
    }
    int best=-infinity, start=alpha;
    if(depth<=0&&!check){
        best=evaluate(b);
        if(best>=beta){
            if(b.isHalfMoveDraw()||b.isInsufficientMaterial()||!movegen::anylegalmoves(b))return 0;
            return best;
        }
        alpha=std::max(alpha,best);
    }
    Movelist moves;movegen::legalmoves(moves,b);
    if(moves.empty())return check?-mate+ply:0;
    if(b.isHalfMoveDraw()||b.isInsufficientMaterial())return 0;
    // The selective policy is an approximation at the requested root depth.
    // No pass probes or reductions are permitted in exact mode.
    if(selective&&nullOK&&depth>=3&&!check&&beta==alpha+1&&std::abs(beta)<29000&&
       b.occ().count()>10&&b.us(b.sideToMove()).count()>b.pieces(PieceType::PAWN,b.sideToMove()).count()+1&&evaluate(b)>=beta){
        b.makeNullMove();
        int t=-traverse(b,std::max(0,depth-3-depth/5),-beta,1-beta,ply+1,false);
        b.unmakeNullMove();
        if(t>=beta){++nullcut;return beta;}
    }
    int rank[256],n=0,bestMove=0;
    for(auto m:moves){
        if(depth<=0&&!check&&!b.isCapture(m)&&m.typeOf()!=Move::PROMOTION)continue;
        moves[n]=m;rank[n++]=rankMove(b,m,hint,ply);
    }
    for(int i=0;i<n;i++){
        int p=i;
        for(int j=i+1;j<n;j++)if(rank[j]>rank[p])p=j;
        Move m=moves[p];int priority=rank[p];
        moves[p]=moves[i];rank[p]=rank[i];
        bool quiet=!b.isCapture(m)&&m.typeOf()!=Move::PROMOTION;
        b.makeMove(m);
        int v=-infinity;
        if(i==0)v=-traverse(b,depth-1,-beta,-alpha,ply+1,true);
        else{
            int r=0;
            if(selective&&quiet&&i>=3&&depth>=3&&!check&&!b.inCheck()&&priority<800000){
                r=std::min(depth-2,1+int(i>=7)+int(depth>=6)+int(i>=16&&depth>=5));
                ++reduced;
                v=-traverse(b,depth-1-r,-alpha-1,-alpha,ply+1,true);
            }
            if(!r||v>alpha){
                if(r)++restored;
                v=-traverse(b,depth-1,-alpha-1,-alpha,ply+1,true);
            }
            if(v>alpha&&v<beta)v=-traverse(b,depth-1,-beta,-alpha,ply+1,true);
        }
        b.unmakeMove(m);
        if(v>best){best=v;bestMove=m.move();}
        if(v>=beta){
            ++cuts;
            if(depth>0&&quiet){
                if(killers[ply][0]!=m.move()){killers[ply][1]=killers[ply][0];killers[ply][0]=m.move();}
                int &z=history[b.sideToMove()][m.from().index()][m.to().index()];
                int bonus=depth*depth;
                z+=bonus-z*bonus/32768;
            }
            break;
        }
        alpha=std::max(alpha,best);
    }
    if(useCache&&(slot.generation!=generation||depth>=slot.depth||h==slot.key)){
        slot.key=h;slot.generation=generation;slot.move=bestMove;slot.score=best;
        slot.type=best<=start?3:best>=beta?2:1;slot.ply=ply;slot.depth=depth;slot.clock=b.halfMoveClock();
    }
    return best;
}
struct Option{Move m;std::string name;int order;};
int main(){
    init();
    std::string line;
    while(std::getline(std::cin,line)){
        std::istringstream in(line);std::string mode,fen;
        int depth;in>>mode>>depth>>useCache>>std::ws;std::getline(in,fen);
        if(!in||depth<1||depth>24||(mode!="exact"&&mode!="fast"))return 2;
        auto started=Clock::now();
        selective=mode=="fast";++generation;nodes=hits=returns=cuts=reduced=restored=nullcut=0;
        memset(killers,0,sizeof(killers));memset(history,0,sizeof(history));
        Board b(fen);Movelist legal;movegen::legalmoves(legal,b);
        if(legal.empty())return 3;
        std::vector<Option> turns;
        for(auto m:legal)turns.push_back({m,uci::moveToUci(m),rankMove(b,m,0,0)});
        std::string choice;int best;
        for(int d=1;d<=depth;d++){
            best=-infinity;choice="";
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
        }
        auto us=std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-started).count();
        std::cout<<choice<<' '<<best<<' '<<nodes<<' '<<hits<<' '<<returns<<' '<<cuts<<' '<<reduced<<' '<<restored<<' '<<nullcut<<' '<<us;
        for(auto &t:turns)std::cout<<' '<<t.name;
        std::cout<<std::endl;
    }
}
