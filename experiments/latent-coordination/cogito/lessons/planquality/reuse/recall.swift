// Offline diagnostic only. No host state, write paths, worker IDs or leases.
// The scorer does not see expected IDs, labels or constraints.
import Foundation
import NaturalLanguage

struct Goal: Decodable {
    let goal: String
    let tasks: [Task]
}
struct Task: Decodable { let id: String }
struct Probe: Decodable { let repeatGoal: String; let different: String
    enum CodingKeys: String, CodingKey { case repeatGoal = "repeat"; case different }
}

func read<T: Decodable>(_ file: String) throws -> [T] {
    try JSONDecoder().decode([T].self, from: Data(contentsOf: URL(fileURLWithPath: file)))
}

typealias Vector = [Double]
func normalized(_ vector: Vector) -> Vector {
    let norm = sqrt(vector.reduce(0) { $0 + $1 * $1 })
    return norm > 0 ? vector.map { $0 / norm } : vector
}

struct Hit {
    let index: Int
    let score: Double
    let gap: Double
}
struct Index {
    let encode: (String) -> Vector
    let rows: [Vector]
    init(_ cases: [Goal], _ encode: @escaping (String) -> Vector) {
        self.encode = encode
        self.rows = cases.map { normalized(encode($0.goal)) }
    }
    func search(_ query: String) -> Hit {
        let vec = normalized(encode(query))
        var top = -Double.infinity, runnerUp = top, index = -1
        for (i, row) in rows.enumerated() {
            var score = 0.0
            for j in row.indices { score += vec[j] * row[j] }
            if score > top {
                runnerUp = top
                top = score
                index = i
            } else { runnerUp = max(runnerUp, score) }
        }
        return Hit(index: index, score: top, gap: top - runnerUp)
    }
}

func terms(_ s: String) -> Set<String> {
    Set(s.lowercased().split { !$0.isLetter && !$0.isNumber }.map(String.init))
}

let targets: [Goal] = try read("../testdata/teacher-replication.json")
let distractors: [Goal] = try read("../testdata/teacher-test.json")
let early: [Goal] = try read("../testdata/teacher-dev.json")
let bank = targets + distractors + early
let probes: [Probe] = try read("reasks.json")
precondition(probes.count == targets.count && bank.count == 36 && probes.count == 16)
let vocabulary = Set(bank.flatMap { terms($0.goal) }).sorted()
let idf = vocabulary.map { word in
    log(Double(bank.count + 1) / Double(1 + bank.filter { terms($0.goal).contains(word) }.count))
}
let lexical = Index(bank) { query in
    let words = terms(query)
    return vocabulary.enumerated().map { words.contains($1) ? idf[$0] : 0 }
}
guard let encoder = NLEmbedding.sentenceEmbedding(for: .english, revision: 1) else {
    fatalError("English sentence embedding revision 1 unavailable")
}
let semantic = Index(bank) { query in
    guard let v = encoder.vector(for: query) else { fatalError("Missing sentence embedding") }
    return v
}
print("Reference bank \(bank.count). Reasks \(probes.count). Same-subject changes \(probes.count).")
for (label, index) in [("lexical",lexical),("sentence",semantic)] {
    let repeats = probes.map { index.search($0.repeatGoal) }
    let negatives = probes.map { index.search($0.different) }
    var ns = [UInt64]()
    var checksum = 0
    for _ in 0..<10 {
        for probe in probes {
            for q in [probe.repeatGoal,probe.different] {
                let t = DispatchTime.now().uptimeNanoseconds
                let result = index.search(q)
                ns.append(DispatchTime.now().uptimeNanoseconds - t)
                checksum += result.index
            }
        }
    }
    ns.sort()
    print("\(label) n=\(ns.count) warm p50=\(ns[(ns.count-1)/2]/1000)us p95=\(ns[(95*ns.count-1)/100]/1000)us checksum=\(checksum)")
    print("floor | margin | right repeat | wrong repeat | missed repeat | false reuse on changed goal")
    for (floor, gap) in [(-1.0,0.0),(0.55,0.1),(0.70,0.1),(0.80,0.1),(0.85,0.1),(0.90,0.1)] {
        func accepts(_ h: Hit) -> Bool { h.score >= floor && h.gap >= gap }
        var right = 0, wrong = 0
        for (idx, h) in repeats.enumerated() where accepts(h) {
            if h.index == idx { right += 1 } else { wrong += 1 }
        }
        print(String(format:"%.2f | %.2f | %d | %d | %d | %d", floor, gap, right, wrong, probes.count - right - wrong, negatives.filter(accepts).count))
    }
}
