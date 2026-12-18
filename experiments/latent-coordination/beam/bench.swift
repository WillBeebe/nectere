// swiftc -O bench.swift -o /tmp/beam-bench
// /tmp/beam-bench policy.mlpackage [cpu|all] fixtures.json
import CoreML
import Foundation

struct Fixture: Decodable {
    let inputs: [[[Float]]]
    let picks: [Int]
    let targets: [Int]
}

struct BenchError: Error, CustomStringConvertible {
    let description: String
    init(_ message: String) { description = message }
}

func now() -> UInt64 {
    DispatchTime.now().uptimeNanoseconds
}

func features(_ branches: [[Float]]) throws -> MLDictionaryFeatureProvider {
    guard branches.count == 3,
          branches.allSatisfy({ $0.count == 32 && $0.allSatisfy(\.isFinite) })
    else { throw BenchError("Each fixture input must contain 3 branches of 32 finite values") }
    let array = try MLMultiArray(shape: [1, 3, 32], dataType: .float32)
    for (i, value) in branches.joined().enumerated() {
        array[i] = NSNumber(value: value)
    }
    return try MLDictionaryFeatureProvider(dictionary: ["candidates": MLFeatureValue(multiArray: array)])
}

func predict(_ model: MLModel, _ input: MLFeatureProvider) throws -> Int {
    let result = try model.prediction(from: input)
    guard let scores = result.featureValue(for: "scores")?.multiArrayValue,
          scores.dataType == .float32, scores.shape == [1, 3]
    else { throw BenchError("Expected a float32 scores output of shape [1, 3]") }
    var best = 0
    var maximum = -Float.infinity
    for i in 0..<3 {
        let value = scores[i].floatValue
        guard value.isFinite else { throw BenchError("Non-finite model score") }
        if value > maximum {
            maximum = value
            best = i
        }
    }
    return best
}

func benchmark(_ args: [String]) throws {
    let compute = args.count == 4 ? args[2] : "cpu"
    guard (args.count == 3 || args.count == 4), compute == "cpu" || compute == "all"
    else { throw BenchError("Usage: beam-bench policy.mlpackage [cpu|all] fixtures.json") }
    let url = URL(fileURLWithPath: args[1])
    let fixtureURL = URL(fileURLWithPath: args[args.count - 1])
    let fixture = try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: fixtureURL))
    let count = fixture.inputs.count
    guard count > 0, fixture.picks.count == count, fixture.targets.count == count,
          (fixture.picks + fixture.targets).allSatisfy({ (0..<3).contains($0) })
    else { throw BenchError("Expected equally many inputs, picks and targets with zero-based choices") }
    let inputs = try fixture.inputs.map(features)
    let config = MLModelConfiguration()
    config.computeUnits = compute == "cpu" ? .cpuOnly : .all
    let compileStart = now()
    let compiled = try MLModel.compileModel(at: url)
    let compileTime = now() - compileStart
    defer { try? FileManager.default.removeItem(at: compiled) }
    let loadStart = now()
    let model = try MLModel(contentsOf: compiled, configuration: config)
    let loadTime = now() - loadStart

    // Score every fixture once, independently of the timing sample.
    var predictions: [Int] = []
    for input in inputs {
        predictions.append(try autoreleasepool { try predict(model, input) })
    }
    let matches = zip(predictions, fixture.picks).filter { $0 == $1 }.count
    let correct = zip(predictions, fixture.targets).filter { $0 == $1 }.count
    let warmup = 100
    for i in 0..<warmup {
        _ = try autoreleasepool { try predict(model, inputs[i % count]) }
    }

    // A single synchronous batch-one prediction including score extraction and argmax.
    // Cycle over the prebuilt inputs. Keep setup, comparisons and pool drain out of the timer.
    let n = 1000
    var durations: [Double] = []
    durations.reserveCapacity(n)
    var unstable = 0
    for i in 0..<n {
        let index = i % count
        let input = inputs[index]
        try autoreleasepool {
            let start = now()
            let pick = try predict(model, input)
            let elapsed = now() - start
            durations.append(Double(elapsed) / 1000)
            if pick != predictions[index] { unstable += 1 }
        }
    }
    durations.sort()
    let mean = durations.reduce(0, +) / Double(n)
    let summary: [String: Any] = [
        "model": url.lastPathComponent, "compute": compute,
        "compile_ms": Double(compileTime) / 1e6, "load_ms": Double(loadTime) / 1e6,
        "fixtures": count, "parity": matches, "correct": correct,
        "parity_rate": Double(matches) / Double(count), "accuracy": Double(correct) / Double(count),
        "warmup": warmup, "predictions": n, "unstable_picks": unstable,
        "mean_us": mean, "p50_us": durations[n / 2 - 1], "p95_us": durations[n * 95 / 100 - 1],
        "decisions_per_second": 1e6 / mean,
    ]
    let data = try JSONSerialization.data(withJSONObject: summary, options: [.sortedKeys])
    print(String(decoding: data, as: UTF8.self))
}

// The child sees only the three verified proposal rows, never a pick or label.
func serve(_ package: String) throws {
    let config = MLModelConfiguration()
    config.computeUnits = .cpuOnly
    let compiled = try MLModel.compileModel(at: URL(fileURLWithPath: package))
    defer { try? FileManager.default.removeItem(at: compiled) }
    let model = try MLModel(contentsOf: compiled, configuration: config)
    while let line = readLine() {
        try autoreleasepool {
            let rows = try JSONDecoder().decode([[Float]].self, from: Data(line.utf8))
            let reply = try predict(model, features(rows))
            FileHandle.standardOutput.write(Data("\(reply)\n".utf8))
        }
    }
}

do {
    let args = CommandLine.arguments
    if args.count == 3 && args[1] == "--serve" {
        try serve(args[2])
    } else {
        try benchmark(args)
    }
} catch {
    FileHandle.standardError.write(Data("beam-bench: \(error)\n".utf8))
    exit(1)
}
