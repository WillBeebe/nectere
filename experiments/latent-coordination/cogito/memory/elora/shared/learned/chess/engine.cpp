#include <algorithm>
#include <array>
#include <iostream>
#include <sstream>
#include <string>
#include "chess.hpp"

using namespace chess;
constexpr int value[]={100,320,336,510,935,0,0};
int table[2][6][64];
void init() {
    for(int end=0;end<=1;end++) for(int s=0;s<64;s++) {
        int x=s%8,y=s/8;
        int center=7-(abs(x*2-7)+abs(y*2-7))/2;
        auto& pst=table[end];
        pst[0][s]=100+center*4+(end?7:2)*y*y;
        pst[1][s]=320+center*11-12*(y==0);
        pst[2][s]=336+center*5-12*(y==0);
        pst[3][s]=510+center*2+16*(y==6);
        pst[4][s]=935+center*2;
        pst[5][s]=end?center*11:-center*9-y*16+35*(y==0&&(x==2||x==6));
    }
}
int evaluate(const Board& b) {
    int s=0;
    int end=b.occ().count()<=11;
    for(int color=0;color<2;color++) {
        Color side=color?Color::BLACK:Color::WHITE;
        int v=0;
        for(int p=0;p<6;p++){
            auto bb=b.pieces(PieceType(static_cast<PieceType::underlying>(p)),side);
            if(p==2&&bb.count()>=2)v+=25;
            while(!bb.empty()) v+=table[end][p][bb.pop()^(color?56:0)];
        }
        s+=color?-v:v;
    }
    if(end&&abs(s)>265) {
        int us=b.kingSq(Color::WHITE).index(),them=b.kingSq(Color::BLACK).index();
        s-=(s>0?1:-1)*10*std::max(abs(us%8-them%8),abs(us/8-them/8));
    }
    return b.sideToMove()==Color::WHITE?s:-s;
}
uint64_t nodes;
int negamax(Board& b,int depth,int extra,int alpha,int beta,int ply){
    ++nodes;
    Movelist moves;
    movegen::legalmoves(moves,b);
    const bool check=b.inCheck();
    if(moves.empty()) return check?-30000+ply:0;
    if(b.isInsufficientMaterial()||b.isHalfMoveDraw())return 0;
    int best=-32000;
    if(depth<=0) {
        if(!extra)return evaluate(b);
        if(!check){
            best=evaluate(b);
            if(best>=beta)return best;
            alpha=std::max(alpha,best);
        }
    }
    for(auto m:moves){
        if(depth<=0&&!check&&!b.isCapture(m)&&m.typeOf()!=Move::PROMOTION)continue;
        b.makeMove(m);
        int v=-negamax(b,depth-1,extra-(depth<=0),-beta,-alpha,ply+1);
        b.unmakeMove(m);
        best=std::max(best,v);
        if(best>=beta)break;
        alpha=std::max(alpha,best);
    }
    return best;
}
uint64_t perft(Board& b,int d){
    if(!d)return 1;
    Movelist ms;movegen::legalmoves(ms,b);
    uint64_t n=0;
    for(auto m:ms){b.makeMove(m);n+=perft(b,d-1);b.unmakeMove(m);}
    return n;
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
        Board b(fen);
        if(depth==0){std::cout<<perft(b,extra)<<std::endl; continue;}
        Movelist moves;
        movegen::legalmoves(moves,b);
        nodes=0;
        for(auto m:moves){
            b.makeMove(m);
            int v=-negamax(b,depth-1,extra,-32000,32000,1);
            b.unmakeMove(m);
            std::cout<<uci::moveToUci(m)<<' '<<v<<' ';
        }
        std::cout<<nodes<<std::endl;
    }
}
