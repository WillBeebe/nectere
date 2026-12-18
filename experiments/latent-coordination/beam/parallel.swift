// Offline only. One request carries a whole wave of independent three-way decisions.
// Each model instance owns one tile. Array positions preserve (replica, case) order.
import CoreML
import Foundation

typealias Question = [[Int]]
typealias Input = MLDictionaryFeatureProvider

struct Invalid: Error {
    let reason: String
    init(_ reason: String) { self.reason = reason }
}

func pack(_ rows: ArraySlice<Question>) throws -> Input {
    let a = try MLMultiArray(shape: [NSNumber(value: rows.count), 3, 32], dataType: .float32)
    a.withUnsafeMutableBufferPointer(ofType: Float.self) { buffer, strides in
        for (i, question) in rows.enumerated() {
            for j in 0..<3 {
                for k in 0..<32 {
                    buffer[i * strides[0] + j * strides[1] + k * strides[2]] = Float(question[j][k])
                }
            }
        }
    }
    return try Input(dictionary: ["candidates": MLFeatureValue(multiArray: a)])
}

func choose(_ model: MLModel, _ input: Input, _ count: Int) throws -> [Int] {
    let output = try model.prediction(from: input)
    guard let scores = output.featureValue(for: "scores")?.multiArrayValue,
          scores.dataType == .float32, scores.shape == [NSNumber(value: count), 3]
    else { throw Invalid("Expected one score triple per question") }
    return try (0..<count).map { i in
        var best = 0
        var maxScore = -Float.infinity
        for j in 0..<3 {
            let s = scores[3 * i + j].floatValue
            guard s.isFinite else { throw Invalid("Nonfinite score") }
            if s > maxScore { maxScore = s; best = j }
        }
        return best
    }
}

// One slot per tile per request. Only its own iteration writes to it.
// concurrentPerform joins every iteration before the caller reads the slots.
private final class Tile: @unchecked Sendable {
    let model: MLModel
    let input: Input
    var answer: Result<[Int], Error>?
    init(_ model: MLModel, _ input: Input) { self.model = model; self.input = input }
}

struct Wave {
    let models: [MLModel]
    let size: Int

    init(_ urls: [URL], size: Int) throws {
        let config = MLModelConfiguration()
        config.computeUnits = .cpuOnly
        guard size > 0, !urls.isEmpty else { throw Invalid("Empty wave") }
        self.models = try urls.map { try MLModel(contentsOf: $0, configuration: config) }
        self.size = size
    }

    func prepare(_ questions: [Question]) throws -> [Input] {
        guard questions.count == size * models.count else { throw Invalid("Wrong wave length") }
        return try models.indices.map { try pack(questions[($0 * size)..<(($0 + 1) * size)]) }
    }

    func decide(_ inputs: [Input]) throws -> [Int] {
        guard inputs.count == models.count else { throw Invalid("Wrong tile count") }
        if inputs.count == 1 { return try choose(models[0], inputs[0], size) }
        let tiles = zip(models, inputs).map { Tile($0, $1) }
        let count = size
        DispatchQueue.concurrentPerform(iterations: tiles.count) { i in
            let t = tiles[i]
            t.answer = Result { try choose(t.model, t.input, count) }
        }
        return try tiles.flatMap { t -> [Int] in
            guard let answer = t.answer else { throw Invalid("Missing tile") }
            return try answer.get()
        }
    }
}

let replicas = 13
let width = 100
let roots = replicas * width

// A synthetic join. Each imagined move contributes one vote per check to its own column.
// No proposal is executed. These bits are hypothetical inputs to the next model only.
func join(_ questions: [Question], _ picks: [Int]) -> [Question] {
    var children = Array(questions.suffix(width))
    for column in 0..<width {
        var votes = [Int](repeating: 0, count: 8)
        for replica in 0..<replicas {
            let i = replica * width + column
            let row = questions[i][picks[i]]
            let blocked = (0..<8).contains { row[$0] == 0 && row[8 + $0] == 1 }
            for k in 0..<8 {
                votes[k] += blocked ? row[k] : (row[k] | row[16 + k]) & (1 - row[24 + k])
            }
        }
        for j in 0..<3 {
            for k in 0..<8 { children[column][j][k] = votes[k] > replicas / 2 ? 1 : 0 }
        }
    }
    return children
}

func run(_ directory: URL) throws {
    func file(_ name: String) -> URL { directory.appendingPathComponent(name) }
    let rows = try JSONDecoder().decode([Question].self, from: Data(contentsOf: file("inputs.json")))
    guard rows.count == roots + width, rows.allSatisfy({ q in
        q.count == 3 && q.allSatisfy { row in
            row.count == 32 && row.allSatisfy { $0 == 0 || $0 == 1 } && row.prefix(8) == q[0].prefix(8)
        }
    }) else { throw Invalid("Expected 1,400 binary three-way questions with consistent states") }

    let one = try MLModel.compileModel(at: file("full.mlpackage"))
    defer { try? FileManager.default.removeItem(at: one) }
    let small = try MLModel.compileModel(at: file("b25.mlpackage"))
    defer { try? FileManager.default.removeItem(at: small) }
    let large = try MLModel.compileModel(at: file("b100.mlpackage"))
    defer { try? FileManager.default.removeItem(at: large) }

    let serial = try Wave([one], size: 1)
    let split = try Wave(Array(repeating: small, count: 4), size: 25)
    let tensor = try Wave([large], size: width)
    let group = try Wave(Array(repeating: large, count: replicas), size: width)
    let parents = Array(rows.prefix(roots))
    let first = Array(parents.prefix(width))
    let singles = try parents.indices.map { try pack(parents[$0...$0]) }
    let four = try split.prepare(first)
    let hundred = try tensor.prepare(first)
    let all = try group.prepare(parents)
    func baseline(_ inputs: ArraySlice<Input>) throws -> [Int] {
        try inputs.flatMap { try choose(serial.models[0], $0, 1) }
    }
    let reference = try baseline(singles[...])
    let prefix = Array(reference.prefix(width))
    let joined = join(rows, reference)
    let changed = join(rows, reference.map { ($0 + 1) % 3 })
    func serialChildren(_ questions: [Question]) throws -> [Int] {
        try baseline(questions.indices.map { try pack(questions[$0...$0]) }[...])
    }
    let expected = try serialChildren(joined)
    let alternate = try serialChildren(changed)
    let repeats = 100
    var timings: [String: [String: Double]] = [:]
    func measure(_ name: String, _ target: [Int], _ work: () throws -> [Int]) throws {
        var ms: [Double] = []
        for i in -10..<repeats {
            try autoreleasepool {
                let start = DispatchTime.now().uptimeNanoseconds
                let picks = try work()
                let elapsed = DispatchTime.now().uptimeNanoseconds - start
                guard picks == target else { throw Invalid("Serial disagreement in " + name) }
                if i >= 0 { ms.append(Double(elapsed) / 1e6) }
            }
        }
        ms.sort()
        timings[name] = ["mean_ms": ms.reduce(0, +) / Double(repeats),
                         "p50_ms": ms[49], "p95_ms": ms[94]]
    }
    try measure("serial_100", prefix) { try baseline(singles.prefix(width)) }
    try measure("tensor_100", prefix) { try tensor.decide(hundred) }
    try measure("four_by_25", prefix) { try split.decide(four) }
    try measure("thirteen_by_100", reference) { try group.decide(all) }
    func graph(_ ready: [Input]) throws -> [Int] {
        let p = try group.decide(ready)
        let c = try split.decide(split.prepare(join(rows, p)))
        return p + c
    }
    try measure("graph_1400", reference + expected) { try graph(all) }
    try measure("graph_1400_with_packing", reference + expected) { try graph(group.prepare(parents)) }
    let picks = try group.decide(all)
    let next = join(rows, picks)
    let answers = try split.decide(split.prepare(next))
    let flipped = try split.decide(split.prepare(join(rows, picks.map { ($0 + 1) % 3 })))
    guard picks == reference, answers == expected, flipped == alternate else { throw Invalid("Parity") }
    let result: [String: Any] = [
        "parents": picks, "children": answers, "counterfactual": flipped,
        "states": next.map { Array($0[0].prefix(8)) }, "serial_parity": true, "timings": timings,
        "warmups": 10, "repeats": repeats
    ]
    try JSONSerialization.data(withJSONObject: result).write(to: file("output.json"))
}

do {
    guard CommandLine.arguments.count == 2 else { throw Invalid("Expected fixture directory") }
    try run(URL(fileURLWithPath: CommandLine.arguments[1]))
} catch {
    FileHandle.standardError.write(Data("parallel: \(error)\n".utf8))
    exit(1)
}
