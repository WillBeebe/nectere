// Reuse the chess experiment's exact PST, leaf evaluation and draw semantics.
#define main reference_main
#include "../engine.cpp"
#undef main
#include <chrono>
#include <unordered_map>
#ifdef __APPLE__
#include <pthread.h>
#endif

namespace ending {
constexpr int infinity=32000;
struct Entry{int score; int bound; Move best;};
std::unordered_map<uint32_t,Entry> memo;
uint64_t calls=0, cutoffs=0, hits=0, leaves=0, expanded=0;
int max_ply=0;
bool use_ab=true;

// A unique packing for two kings and up to one other piece. No castling or
// en passant is possible. The halfmove clock cannot reach 100 on this panel.
// Each search starts with a clean table, so ply also determines remaining depth.
uint32_t key(const Board& b, int ply){
    uint32_t w=b.kingSq(Color::WHITE).index(), k=b.kingSq(Color::BLACK).index();
    auto nonking=b.occ() ^ b.pieces(PieceType::KING);
    uint32_t x=0;
    if(!nonking.empty()){
        auto sq=nonking.lsb();
        x=1+64*int(b.at(Square(sq)))+sq;
    }
    return w|(k<<6)|(x<<12)|(uint32_t(b.sideToMove())<<22)|(uint32_t(ply)<<23);
}

int solve(Board& b,int left,int ply,int alpha,int beta){
    ++calls;
    max_ply=std::max(max_ply,ply);
    const auto id=key(b,ply);
    auto prev=memo.find(id);
    if(prev!=memo.end()){
        Entry e=prev->second;
        if(!e.bound || (e.bound>0&&e.score>=beta) || (e.bound<0&&e.score<=alpha)){
            ++hits;
            return e.score;
        }
    }
    Movelist ms;
    movegen::legalmoves(ms,b);
    if(ms.empty()||b.isInsufficientMaterial()||b.isHalfMoveDraw()||left==0){
        ++leaves;
        int v=ms.empty() ? (b.inCheck()?-30000+ply:0) :
            b.isInsufficientMaterial()||b.isHalfMoveDraw()?0:evaluate(b);
        memo[id]={v,0,Move::NO_MOVE};
        return v;
    }
    ++expanded;
    if(use_ab){
        for(auto& m:ms){
            int score=0;
            if(prev!=memo.end()&&prev->second.best==m)score+=5000;
            if(b.isCapture(m))score+=2000;
            if(m.typeOf()==Move::PROMOTION)score+=1000+int(m.promotionType());
            b.makeMove(m);
            score-=evaluate(b);
            b.unmakeMove(m);
            m.setScore(score);
        }
        std::sort(ms.begin(),ms.end(),[](Move a,Move b){return a.score()!=b.score()?a.score()>b.score():a.move()<b.move();});
    }
    const int initial=alpha;
    int best=-infinity;
    Move chosen=Move::NO_MOVE;
    for(auto m:ms){
        b.makeMove(m);
        int v=-solve(b,left-1,ply+1,-beta,-alpha);
        b.unmakeMove(m);
        if(v>best){best=v;chosen=m;}
        if(use_ab&&ply>0){
            if(best>=beta){++cutoffs;break;}
            alpha=std::max(alpha,best);
        }
    }
    memo[id]={best,best>=beta?1:best<=initial?-1:0,chosen};
    return best;
}
void run(Board b,int depth,int mode){
    if(b.occ().count()!=3||b.castlingRights().has(Color::WHITE)||b.castlingRights().has(Color::BLACK)
        ||b.halfMoveClock()+depth>=100||depth<1||depth>20)throw std::runtime_error("invalid panel input");
    use_ab=mode==1;
    memo.clear(); calls=cutoffs=hits=leaves=expanded=max_ply=0;
    auto t0=std::chrono::steady_clock::now();
    int score=solve(b,depth,0,-infinity,infinity);
    double ms=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-t0).count();
    std::cout<<"{\"depth\":"<<depth<<",\"ab\":"<<mode<<",\"score\":"<<score<<",\"nodes\":"<<calls<<",\"max_ply\":"<<max_ply<<",\"unique\":"<<memo.size()<<",\"cutoffs\":"<<cutoffs<<",\"hits\":"<<hits<<",\"expanded\":"<<expanded<<",\"leaves\":"<<leaves<<",\"ms\":"<<ms<<",\"moves\":{";
    Movelist ms0;
    movegen::legalmoves(ms0,b);
    bool sep=false;
    for(auto m:ms0){
        b.makeMove(m);
        Entry x=memo.at(key(b,1));
        if(x.bound)throw std::runtime_error("inexact root alternative");
        b.unmakeMove(m);
        if(sep)std::cout<<",";
        std::cout<<"\""<<uci::moveToUci(m)<<"\":"<<-x.score;
        sep=true;
    }
    std::cout<<"},\"pv\":[";
    for(int ply=0;ply<depth;++ply){
        auto e=memo.at(key(b,ply));
        if(e.bound||e.score!=(ply%2?-score:score))throw std::runtime_error("inexact principal variation");
        if(e.best==Move::NO_MOVE)break;
        if(ply)std::cout<<",";
        std::cout<<"\""<<uci::moveToUci(e.best)<<"\"";
        b.makeMove(e.best);
    }
    std::cout<<"]}"<<std::endl;
}
}
int main(){
#ifdef __APPLE__
    if(pthread_set_qos_class_self_np(QOS_CLASS_BACKGROUND,0))return 2;
#endif
    init();
    int depth, ab;
    while(std::cin>>depth>>ab>>std::ws){
        std::string fen;
        std::getline(std::cin,fen);
        ending::run(Board(fen),depth,ab);
    }
}
