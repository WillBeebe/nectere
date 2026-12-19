// Counterfactual play at one preselected decision per checkers game.
#include "../strategy.hpp"

namespace {
using namespace deepcheck;
using Row = std::array<int,15>;
constexpr int cap = 4096;

struct State {
    std::array<Board,501> board;
    std::array<int,501> quiet{};
    int ply = 0;
    State() { board[0]=draughts::initial(); }
    int side() const { return ply%2; }
    const Board& current() const { return board[ply]; }
    void push(const Turn& m) {
        assert(ply<500);
        board[ply+1]=m.next;
        quiet[ply+1]=m.king && !m.capture ? quiet[ply]+1 : 0;
        ++ply;
    }
    bool stopped() const {
        if (ply>=500 || quiet[ply]>=80) return true;
        int visits=1;
        for (int i=ply-2;i>=ply-quiet[ply];i-=2)
            if (board[i]==current() && ++visits==3) return true;
        return false;
    }
};

struct Choice {
    int index=-1, value=-infinity;
    bool tactical=false;
};

// Score every legal reply with the original static two-ply horizon. Keeping
// only the first two in seeded tie order avoids using cutoff bounds as ranks.
std::array<Choice,2> rank(const Turns& moves,int side,int start,int& nodes) {
    std::array<Choice,2> best{};
    Turns replies;
    for (int i=0;i<int(moves.size());++i) {
        int k=(start+i)%moves.size();
        const auto& m=moves[k];
        ++nodes;
        legal(m.next,1-side,replies);
        Choice c{k,win,m.capture || m.crown || (!replies.empty() && replies[0].capture)};
        for (const auto& reply:replies) {
            ++nodes;
            c.value=std::min(c.value,score(reply.next,side));
        }
        if (c.value>best[0].value) {
            best[1]=best[0];
            best[0]=c;
        } else if (c.value>best[1].value) best[1]=c;
    }
    return best;
}

struct Extension {
    int nodes=0;
    bool capped=false;
    std::array<Turns,5> lists;

    // One complete turn, including all jumps, is one edge. The new horizon
    // checks actual termination and repetition before static evaluation.
    int visit(State& s,int depth,int alpha,int beta) {
        if (nodes==cap) { capped=true; return 0; }
        ++nodes;
        auto& moves=lists[depth-1];
        legal(s.current(),s.side(),moves);
        if (moves.empty()) return -win;
        if (s.stopped()) return 0;
        if (depth==5 || (depth>=3 && !moves.front().capture))
            return score(s.current(),s.side());
        Search::promote(moves,s.current(),s.side());
        int best=-infinity;
        for (const auto& m:moves) {
            s.push(m);
            int v=-visit(s,depth+1,-beta,-alpha);
            --s.ply;
            if (capped) return 0;
            best=std::max(best,v);
            alpha=std::max(alpha,v);
            if (alpha>=beta) break;
        }
        return best;
    }
    int evaluate(State& s,const Turn& root) {
        s.push(root);
        int v=-visit(s,1,-infinity,infinity);
        --s.ply;
        return v;
    }
};

// Clone the full history and next tie-break draw at the intervention point.
int finish(State s,const Turn& first,std::mt19937_64 rng) {
    const int seat=s.side();
    s.push(first);
    Search search;
    Turns moves;
    for (;;) {
        legal(s.current(),s.side(),moves);
        if (moves.empty()) return s.side()==seat ? -1 : 1;
        if (s.stopped()) return 0;
        int start=rng()%moves.size();
        int pick=moves.size()==1 ? 0 : search.two(moves,s.side(),start,false).planned;
        s.push(moves[pick]);
    }
}

Row sample(int seed) {
    std::mt19937_64 select(seed+60000000ULL), rng(seed);
    const int seat=select()%2;
    int target=1+select()%18;
    State s;
    Turns moves;
    Search prior;
    for (;;) {
        legal(s.current(),s.side(),moves);
        if (moves.empty() || s.stopped()) return {};
        int pick=rng()%moves.size();
        if (s.ply>=6 && moves.size()>1) {
            if (s.side()==seat && --target==0) {
                int base_cost=0;
                auto [a,b]=rank(moves,seat,pick,base_cost);
                assert(a.index==prior.two(moves,seat,pick,false).planned && b.index>=0);
                int pieces=std::popcount(s.current().pieces[0] | s.current().pieces[1]);
                int stage=pieces>16 ? 0 : pieces>8 ? 1 : 2;
                int signal=b.tactical ? 2 : int(a.tactical);
                Extension leader, runner;
                int x=leader.evaluate(s,moves[a.index]);
                int y=runner.evaluate(s,moves[b.index]);
                // A tie or incomplete extension keeps the shallow leader.
                bool swap_a=!leader.capped && x<b.value;
                bool swap_b=!runner.capped && y>a.value;
                const auto [all,full_cost]=strategy::tactical(moves,seat,pick);
                int z=finish(s,moves[a.index],rng);
                int other=finish(s,moves[b.index],rng);
                int reference=all==a.index ? z : all==b.index ? other : finish(s,moves[all],rng);
                return {seed,seat,stage,signal,z,swap_a ? other : z,swap_b ? other : z,
                        reference,leader.nodes,runner.nodes,leader.capped,runner.capped,
                        base_cost,int(full_cost),other};
            }
            pick=prior.two(moves,s.side(),pick,false).planned;
        }
        s.push(moves[pick]);
    }
}
} // namespace

int main(int argc,char** argv) {
    if (argc!=4) return 2;
    int start=std::stoi(argv[1]), n=std::stoi(argv[2]), workers=std::stoi(argv[3]);
    if (start<=0 || n<1 || workers<1 || workers>3) return 2;
    std::vector<Row> rows(n);
    std::vector<std::thread> group;
    std::atomic<int> next{0};
    for (int j=0;j<workers;++j) group.emplace_back([&] {
        for (int i;(i=next.fetch_add(1))<n;) rows[i]=sample(start+i);
    });
    for (auto& thread:group) thread.join();
    for (const auto& row:rows) if (row[0]) {
        for (size_t i=0;i<row.size();++i) std::cout<<(i?" ":"")<<row[i];
        std::cout<<'\n';
    }
    return std::cout ? 0 : 1;
}
