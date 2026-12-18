// Keep the macOS voice loaded. Deliver mono PCM to the caller as it is synthesized.
// Output protocol is one metadata line followed by Int16 little-endian samples,
// terminated by an empty buffer. Nothing is played through a device.
import AVFoundation
import Foundation

func emit(_ line: String) {
    FileHandle.standardOutput.write(Data((line + "\n").utf8))
}

let synth = AVSpeechSynthesizer()
let voice = AVSpeechSynthesisVoice.speechVoices().first {
    $0.language == "en-US" && $0.name == "Samantha"
} ?? AVSpeechSynthesisVoice(language: "en-US")
guard let selected = voice else { exit(1) }
emit("voice " + selected.identifier)
while let phrase = readLine() {
    let utterance = AVSpeechUtterance(string: phrase)
    utterance.voice = selected
    utterance.rate = AVSpeechUtteranceDefaultSpeechRate
    let done = DispatchSemaphore(value: 0)
    synth.write(utterance) { raw in
        guard let buffer = raw as? AVAudioPCMBuffer else { exit(2) }
        let n = Int(buffer.frameLength)
        if n == 0 {
            emit("0 0")
            done.signal()
            return
        }
        let data: Data
        if let floats = buffer.floatChannelData {
            let pcm = (0..<n).map { Int16(clamping: Int(floats[0][$0 * buffer.stride] * 32767)) }
            data = pcm.withUnsafeBytes { Data($0) }
        } else if let shorts = buffer.int16ChannelData {
            let pcm = (0..<n).map { shorts[0][$0 * buffer.stride] }
            data = pcm.withUnsafeBytes { Data($0) }
        } else { exit(3) }
        emit("\(n) \(Int(buffer.format.sampleRate))")
        FileHandle.standardOutput.write(data)
    }
    let deadline = Date().addingTimeInterval(8)
    while done.wait(timeout: .now()) != .success {
        if Date() > deadline { exit(4) }
        RunLoop.current.run(until: Date().addingTimeInterval(0.002))
    }
}
