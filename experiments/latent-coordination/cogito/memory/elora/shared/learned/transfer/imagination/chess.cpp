// One matched branch intervention per reached decision. All games use the
// previous two-ply policy before and after that decision.
#include "../strategy.hpp"

namespace {
using chessgame::Board;
using chessgame::Move;
using chessgame::Movelist;
using chessgame::Prices;
using chessgame::delta;
using chessgame::draw;
using deepchess::inf;
using deepchess::mate;
constexpr int cap=4096, limit=240;

struct Exhausted {};
struct Search {
    const Prices& prices;
    int max_nodes, nodes=0;

    // Scores are from the perspective of the side about to move. Each call
    // charges the move leading here, including at the horizon and at cutoffs.
    int visit(Board& b,int base,int depth,int extra,int alpha,int beta) {
        if (nodes==max_nodes) throw Exhausted{};
        ++nodes;
        if (!depth && !extra) {
            if (!chess::movegen::anylegalmoves(b)) return b.inCheck()?-mate:0;
            return draw(b)?0:base;
        }
        Movelist moves;
        chess::movegen::legalmoves(moves,b);
        if (moves.empty()) return b.inCheck()?-mate:0;
        if (draw(b)) return 0;
        const bool quiet=!depth && !b.inCheck();
        int score=quiet?base:-inf;
        if (score>=beta) return score;
        alpha=std::max(alpha,score);
        const int first=deepchess::lead(b,moves);
        for (int i=0;i<moves.size();++i) {
            const Move m=moves[deepchess::swap_index(i,first)];
            if (quiet && !b.isCapture(m) && m.typeOf()!=Move::PROMOTION) continue;
            const int v=base+delta(b,m,prices);
            b.makeMove<true>(m);
            const int value=-visit(b,-v,depth?depth-1:0,depth?extra:extra-1,-beta,-alpha);
            b.unmakeMove(m);
            score=std::max(score,value);
            if (score>=beta) break;
            alpha=std::max(alpha,score);
        }
        return score;
    }

    int branch(Board& b,Move move,int base,int depth,int extra) {
        const int v=base+delta(b,move,prices);
        b.makeMove<true>(move);
        const int value=-visit(b,-v,depth-1,extra,-inf,inf);
        b.unmakeMove(move);
        return value;
    }
};

struct Option { Move move=Move::NO_MOVE; int value=-inf; };
struct Extension { int nodes; bool capped, switch_move; };

Extension extend(Board board,const Prices& prices,int base,Option leader,Option runner,bool first) {
    // An aborted traversal can only affect this private copy of the shared history.
    Search search{prices,cap};
    try {
        const int score=search.branch(board,first?leader.move:runner.move,base,3,2);
        return {search.nodes,false,first?score<runner.value:score>leader.value};
    } catch (const Exhausted&) {
        return {search.nodes,true,false};
    }
}

bool tactical(const Board& b,Move m) {
    return b.isCapture(m) || m.typeOf()==Move::PROMOTION || b.givesCheck(m)!=chess::CheckType::NO_CHECK;
}

struct Result { int value; bool capped; };
Result finish(Board b,Move pick,int ply,int seat) {
    b.makeMove<true>(pick);
    for (++ply;;++ply) {
        Movelist moves;
        chess::movegen::legalmoves(moves,b);
        if (moves.empty()) return {b.inCheck()?((ply%2==seat)?-1:1):0,false};
        if (draw(b)) return {0,false};
        if (ply>=limit) return {0,true};
        b.makeMove<true>(moves.size()==1?moves[0]:strategy::quick(b,moves).move);
    }
}

struct Row {
    std::string text;
    int changed[3]{}, stops[4]{};
};

Row game(uint64_t seed) {
    std::mt19937_64 opening(seed),assignment(seed+80000000);
    const int seat=assignment()%2, target=1+assignment()%18;
    Board b;
    int turns=0;
    for (int ply=0;ply<limit;++ply) {
        Movelist moves;
        chess::movegen::legalmoves(moves,b);
        if (moves.empty() || draw(b)) break;
        if (ply<6) {
            b.makeMove<true>(moves[opening()%moves.size()]);
            continue;
        }
        if (moves.size()==1) {
            b.makeMove<true>(moves[0]);
            continue;
        }
        if (ply%2!=seat || ++turns!=target) {
            b.makeMove<true>(strategy::quick(b,moves).move);
            continue;
        }

        const int pieces=b.occ().count(), stage=pieces>24?0:pieces>12?1:2;
        const auto& prices=chessgame::values[pieces<=11];
        const int base=chessgame::static_score(b,prices);
        Search shallow{prices,1000000};
        Option leader,runner;
        // Fresh full window on every root move. A bound cannot occupy second place.
        for (Move m:moves) {
            const int value=shallow.branch(b,m,base,2,0);
            if (value>leader.value) {
                runner=leader;
                leader={m,value};
            } else if (value>runner.value) runner={m,value};
        }
        assert(leader.value>=runner.value && runner.value>-inf);
        const int signal=tactical(b,runner.move)?2:int(tactical(b,leader.move));
        const auto a=extend(b,prices,base,leader,runner,true);
        const auto z=extend(b,prices,base,leader,runner,false);
        const auto [full,full_cost]=strategy::tactical(b,moves);
        const Result home=finish(b,leader.move,ply,seat);
        // Reuse a continuation only when it makes the exact same first move.
        const Result alt=finish(b,runner.move,ply,seat);
        const Result results[]={home,a.switch_move?alt:home,z.switch_move?alt:home,
            full==leader.move?home:full==runner.move?alt:finish(b,full,ply,seat)};
        Row row;
        row.changed[0]=a.switch_move;
        row.changed[1]=z.switch_move;
        row.changed[2]=full!=leader.move;
        std::ostringstream out;
        out<<seed<<' '<<seat<<' '<<stage<<' '<<signal;
        for (int i=0;i<4;++i) {
            row.stops[i]=results[i].capped;
            out<<' '<<results[i].value;
        }
        out<<' '<<a.nodes<<' '<<z.nodes<<' '<<a.capped<<' '<<z.capped<<' '<<shallow.nodes<<' '<<full_cost
           <<' '<<alt.value<<'\n';
        row.text=out.str();
        return row;
    }
    return {};
}
} // namespace

int main(int argc,char **argv) {
    if (argc!=4) return 2;
    const uint64_t start=std::stoull(argv[1]);
    const int n=std::stoi(argv[2]), workers=std::stoi(argv[3]);
    if (n<1 || workers<1 || workers>4) return 2;
    const auto begin=std::chrono::steady_clock::now();
    std::vector<Row> rows(n);
    std::atomic<int> next{0};
    std::vector<std::thread> threads;
    for (int j=0;j<workers;++j) threads.emplace_back([&] {
        for (int i;(i=next.fetch_add(1))<n;) rows[i]=game(start+i);
    });
    for (auto& t:threads) t.join();
    int kept=0, changed[3]{}, stops[4]{};
    for (const auto& row:rows) {
        if (row.text.empty()) continue;
        ++kept;
        std::cout<<row.text;
        for (int j=0;j<3;++j) changed[j]+=row.changed[j];
        for (int j=0;j<4;++j) stops[j]+=row.stops[j];
    }
    std::cerr<<"chess "<<start<<" attempted "<<n<<" reached "<<kept<<" choices changed";
    for (int x:changed) std::cerr<<' '<<x;
    std::cerr<<" stops";
    for (int x:stops) std::cerr<<' '<<x;
    std::cerr<<" seconds "<<std::chrono::duration<double>(std::chrono::steady_clock::now()-begin).count()<<'\n';
    return std::cout?0:1;
}
