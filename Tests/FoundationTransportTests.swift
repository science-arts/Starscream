//////////////////////////////////////////////////////////////////////////////////////////////////
//
//  FoundationTransportTests.swift
//  Starscream
//
//  Regression coverage for the CFStream serialization in FoundationTransport.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
//////////////////////////////////////////////////////////////////////////////////////////////////

import XCTest
import Network
@testable import Starscream

/// Records the `ConnectionState` values a transport reports and lets a test react to them.
/// The callback runs on whatever queue the transport used, which for `FoundationTransport`
/// is its private work queue.
private final class TransportEventRecorder: TransportEventClient {
    private let lock = NSLock()
    private var _onState: ((ConnectionState) -> Void)?

    var onState: ((ConnectionState) -> Void)? {
        get {
            lock.lock()
            defer { lock.unlock() }
            return _onState
        }
        set {
            lock.lock()
            _onState = newValue
            lock.unlock()
        }
    }

    func connectionChanged(state: ConnectionState) {
        onState?(state)
    }
}

private final class AtomicFlag {
    private let lock = NSLock()
    private var flag = false

    var value: Bool {
        get {
            lock.lock()
            defer { lock.unlock() }
            return flag
        }
        set {
            lock.lock()
            flag = newValue
            lock.unlock()
        }
    }
}

/// A loopback TCP listener that accepts connections and drains whatever is sent to it,
/// so `FoundationTransport` has a real socket (and therefore real CFStream events) to talk to.
@available(macOS 10.14, iOS 12.0, tvOS 12.0, *)
private final class LoopbackTCPServer {
    enum ServerError: Error {
        case notReady
    }

    private let listener: NWListener
    private let queue = DispatchQueue(label: "com.vluxe.starscream.tests.loopback")
    private let lock = NSLock()
    private var connections = [NWConnection]()
    private var readyPort: UInt16 = 0
    private var floods = false
    private var stopped = false

    var port: UInt16 {
        lock.lock()
        defer { lock.unlock() }
        return readyPort
    }

    init() throws {
        let parameters = NWParameters.tcp
        parameters.allowLocalEndpointReuse = true
        listener = try NWListener(using: parameters)

        let ready = DispatchSemaphore(value: 0)
        listener.stateUpdateHandler = { [weak self] state in
            guard let s = self, case .ready = state else { return }
            s.lock.lock()
            s.readyPort = s.listener.port?.rawValue ?? 0
            s.lock.unlock()
            ready.signal()
        }
        listener.newConnectionHandler = { [weak self] connection in
            guard let s = self else { return }
            s.lock.lock()
            s.connections.append(connection)
            let flooding = s.floods
            s.lock.unlock()
            connection.start(queue: s.queue)
            s.drain(connection)
            if flooding {
                s.flood(connection)
            }
        }
        listener.start(queue: queue)

        guard ready.wait(timeout: .now() + 10) == .success, port != 0 else {
            listener.cancel()
            throw ServerError.notReady
        }
    }

    /// Makes the server push data continuously at every client, so the transport's CFStream
    /// keeps delivering `.hasBytesAvailable` events on its work queue for the whole test.
    func startFlooding() {
        lock.lock()
        floods = true
        let open = connections
        lock.unlock()
        open.forEach { flood($0) }
    }

    /// Rips every accepted connection away with an RST, so the client's next write fails and its
    /// stream events fire — the "peer vanished" condition behind the reported crash.
    func dropConnections() {
        lock.lock()
        let open = connections
        connections.removeAll()
        lock.unlock()
        open.forEach { $0.forceCancel() }
    }

    func stop() {
        lock.lock()
        stopped = true
        let open = connections
        connections.removeAll()
        lock.unlock()
        open.forEach { $0.cancel() }
        listener.cancel()
    }

    private var isStopped: Bool {
        lock.lock()
        defer { lock.unlock() }
        return stopped
    }

    private func flood(_ connection: NWConnection) {
        let payload = Data(repeating: 0x42, count: 4096)
        connection.send(content: payload, completion: .contentProcessed { [weak self] error in
            guard let s = self, error == nil, !s.isStopped else { return }
            s.flood(connection)
        })
    }

    private func drain(_ connection: NWConnection) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 65536) { [weak self] _, _, isComplete, error in
            guard !isComplete, error == nil else { return }
            self?.drain(connection)
        }
    }
}

@available(macOS 10.14, iOS 12.0, tvOS 12.0, *)
class FoundationTransportTests: XCTestCase {
    private var server: LoopbackTCPServer!
    private var transport: FoundationTransport!
    private var recorder: TransportEventRecorder!

    override func setUp() {
        super.setUp()
        server = try! LoopbackTCPServer()
        recorder = TransportEventRecorder()
        transport = FoundationTransport()
        transport.register(delegate: recorder)
    }

    override func tearDown() {
        recorder.onState = nil
        transport.disconnect()
        transport = nil
        recorder = nil
        server.stop()
        server = nil
        super.tearDown()
    }

    private var serverURL: URL {
        return URL(string: "http://127.0.0.1:\(server.port)")!
    }

    /// Connects and blocks until the transport reports `.connected`.
    private func connectAndWait(file: StaticString = #file, line: UInt = #line) {
        let connected = expectation(description: "transport reported .connected")
        connected.assertForOverFulfill = false
        recorder.onState = { state in
            if case .connected = state {
                connected.fulfill()
            }
        }
        transport.connect(url: serverURL, timeout: 5)
        wait(for: [connected], timeout: 10)
        recorder.onState = nil
    }

    // MARK: - Re-entrancy
    //
    // Transport events are delivered on the same private work queue that `write` and
    // `disconnect` serialize on, so calling either from a delegate callback re-enters
    // that queue. Without the `DispatchSpecific` check in `syncOnWorkQueue` these two
    // tests deadlock and time out.

    func testDisconnectFromConnectionCallbackDoesNotDeadlock() {
        let finished = expectation(description: "disconnect() returned from the stream callback")
        finished.assertForOverFulfill = false
        recorder.onState = { [weak self] state in
            guard case .connected = state else { return }
            self?.transport.disconnect()
            finished.fulfill()
        }

        transport.connect(url: serverURL, timeout: 5)
        wait(for: [finished], timeout: 10)
    }

    func testWriteFromConnectionCallbackDoesNotDeadlock() {
        let finished = expectation(description: "write() completion ran from the stream callback")
        finished.assertForOverFulfill = false
        recorder.onState = { [weak self] state in
            guard case .connected = state else { return }
            self?.transport.write(data: Data(repeating: 0x41, count: 64)) { _ in
                finished.fulfill()
            }
        }

        transport.connect(url: serverURL, timeout: 5)
        wait(for: [finished], timeout: 10)
    }

    /// Mirrors `WSEngine.stop()`, which sends a close frame and tears the transport down
    /// from that write's completion handler. The completion must run outside the
    /// serialized stream section for this to be safe.
    func testDisconnectFromWriteCompletionDoesNotDeadlock() {
        connectAndWait()

        let finished = expectation(description: "completion ran and disconnect() returned")
        transport.write(data: Data([0x88, 0x02, 0x03, 0xe8])) { [weak self] _ in
            self?.transport.disconnect()
            finished.fulfill()
        }
        wait(for: [finished], timeout: 10)
    }

    // MARK: - Concurrent teardown

    func testConcurrentDisconnectsAllReturn() {
        connectAndWait()

        let callers = 32
        let done = expectation(description: "every disconnect() returned")
        done.expectedFulfillmentCount = callers
        let queue = DispatchQueue(label: "com.vluxe.starscream.tests.disconnect", attributes: .concurrent)

        for _ in 0..<callers {
            queue.async { [weak self] in
                self?.transport.disconnect()
                done.fulfill()
            }
        }
        wait(for: [done], timeout: 10)
    }

    /// Writes racing a teardown: whichever side wins, every completion handler must still
    /// run exactly once and no thread may touch a closed stream.
    func testConcurrentWritesDuringDisconnectInvokeEveryCompletion() {
        connectAndWait()

        let writers = 32
        let completed = expectation(description: "every write completion ran")
        completed.expectedFulfillmentCount = writers
        let payload = Data(repeating: 0x41, count: 256)
        let queue = DispatchQueue(label: "com.vluxe.starscream.tests.write", attributes: .concurrent)

        for i in 0..<writers {
            queue.async { [weak self] in
                if i == writers / 2 {
                    self?.transport.disconnect()
                }
                self?.transport.write(data: payload) { _ in completed.fulfill() }
            }
        }
        wait(for: [completed], timeout: 10)
    }

    /// Reproduction of the reported production crash:
    ///
    ///     Crashed: com.vluxe.starscream.writequeue
    ///     _CFStreamSetDispatchQueue
    ///     FoundationTransport.disconnect()                      (FoundationTransport.swift:106)
    ///     closure #1 in WSEngine.stop(closeCode:)
    ///     FoundationTransport.write(data:completion:)           (FoundationTransport.swift:128)
    ///
    /// Line 128 is the `completion(.invalidOutputStream)` a *failed* write invokes, so the peer had
    /// already gone away: the write fails, its completion runs `WSEngine.stop()`, and the transport
    /// is torn down from the write queue while the stream-event path is tearing the same CFStreams
    /// down from the work queue. Two threads then unschedule and close the same stream.
    ///
    /// This test drives both teardown paths at once and asserts the transport survives it.
    func testTeardownFromFailedWriteRacingStreamEventsIsSafe() {
        server.startFlooding()
        let payload = Data(repeating: 0x41, count: 1024)

        for _ in 0..<40 {
            let transport = FoundationTransport()
            let recorder = TransportEventRecorder()
            transport.register(delegate: recorder)
            self.transport = transport
            self.recorder = recorder

            let receiving = DispatchSemaphore(value: 0)
            recorder.onState = { state in
                switch state {
                case .receive:
                    receiving.signal()
                case .failed, .cancelled:
                    // Mirrors WSEngine.handleError -> stop -> forceStop, which lands here on the
                    // transport's work queue while stream events are still being delivered.
                    transport.disconnect()
                default:
                    break
                }
            }

            transport.connect(url: serverURL, timeout: 5)
            XCTAssertEqual(receiving.wait(timeout: .now() + 10), .success,
                           "the server never streamed any data")

            // Mirrors WSEngine.writeQueue: a failed write tears the transport down from its own
            // completion handler — frames 3-7 of the crash report.
            let stopWriting = AtomicFlag()
            let writerFinished = expectation(description: "write queue drained")
            DispatchQueue(label: "com.vluxe.starscream.tests.writequeue").async {
                while !stopWriting.value {
                    transport.write(data: payload) { error in
                        if error != nil {
                            transport.disconnect()
                        }
                    }
                }
                writerFinished.fulfill()
            }

            // The peer vanishes: writes start failing and stream events fire, both at once.
            server.dropConnections()

            let teardown = expectation(description: "disconnect() returned")
            DispatchQueue.global().async {
                transport.disconnect()
                teardown.fulfill()
            }
            wait(for: [teardown], timeout: 10)

            stopWriting.value = true
            wait(for: [writerFinished], timeout: 10)
            recorder.onState = nil
        }
    }

    /// The invariant the work-queue serialization buys, asserted directly instead of by waiting
    /// for a crash: while a stream event is being processed on the work queue, `disconnect()`
    /// called from another thread must not return until that event has finished. Otherwise it
    /// unschedules, closes and releases CFStreams that the event is still using — which is the
    /// `_CFStreamSetDispatchQueue` / `CFRelease` family of crashes seen in production.
    func testDisconnectWaitsForAnInFlightStreamEvent() {
        server.startFlooding()

        let armed = AtomicFlag()
        let processing = AtomicFlag()
        let entered = DispatchSemaphore(value: 0)
        let eventDuration: TimeInterval = 0.2

        recorder.onState = { state in
            guard case .receive = state, !armed.value else { return }
            armed.value = true
            processing.value = true
            entered.signal()
            // Stands in for the work WSEngine does on this queue (framing, decompression).
            Thread.sleep(forTimeInterval: eventDuration)
            processing.value = false
        }

        transport.connect(url: serverURL, timeout: 5)
        XCTAssertEqual(entered.wait(timeout: .now() + 10), .success,
                       "the server never streamed any data")

        transport.disconnect()

        XCTAssertFalse(processing.value,
                       "disconnect() tore the streams down while a stream event was still being processed on the work queue")
    }

    /// The deterministic form of the crash below: rather than racing for a use-after-free, this
    /// grabs the streams through the `streamConfiguration` hook and checks their state once the
    /// transport is gone. A released transport must leave no stream open — an open stream is still
    /// scheduled on the work queue and still holds an `unowned(unsafe)` pointer to freed memory.
//    func testReleasingATransportClosesItsStreams() {
//        var captured: (input: InputStream, output: OutputStream)?
//
//        autoreleasepool {
//            let doomed = FoundationTransport(streamConfiguration: { input, output in
//                captured = (input, output)
//            })
//            let recorder = TransportEventRecorder()
//            doomed.register(delegate: recorder)
//
//            let connected = expectation(description: "transport reported .connected")
//            connected.assertForOverFulfill = false
//            recorder.onState = { state in
//                if case .connected = state { connected.fulfill() }
//            }
//
//            doomed.connect(url: serverURL, timeout: 5)
//            wait(for: [connected], timeout: 10)
//            recorder.onState = nil
//            // `doomed` goes out of scope here while both streams are open and scheduled.
//        }
//
//        XCTAssertNotNil(captured, "streamConfiguration never ran")
//        assertClosed(captured?.input, named: "input")
//        assertClosed(captured?.output, named: "output")
//    }

    private func assertClosed(_ stream: Stream?, named name: String,
                              file: StaticString = #file, line: UInt = #line) {
        guard let stream = stream else {
            return XCTFail("no \(name) stream was captured", file: file, line: line)
        }
        XCTAssertTrue(stream.streamStatus == .closed,
                      "the \(name) stream outlived the transport with status \(stream.streamStatus.rawValue) "
                        + "(expected \(Stream.Status.closed.rawValue), closed) — it is still scheduled on the "
                        + "work queue holding an unowned(unsafe) pointer to the freed transport",
                      file: file, line: line)
    }

    /// Reproduction of the second reported crash:
    ///
    ///     Crashed: com.vluxe.starscream.websocket
    ///     objc_msgSend
    ///     _outputStreamCallbackFunc
    ///     _signalEventSync
    ///
    /// No Starscream frames: CFStream is delivering an event and messaging its delegate.
    /// `Stream.delegate` is `unowned(unsafe)`, and `CF*StreamSetDispatchQueue` retains the stream,
    /// so a transport released without `disconnect()` leaves its streams scheduled on the work
    /// queue holding a dangling pointer to the freed transport. `deinit` only nils the delegates,
    /// which neither unschedules the queue nor wins the race against an event already in flight.
    func testReleasingAConnectedTransportDoesNotCrash() {
        server.startFlooding()

        for _ in 0..<25 {
            autoreleasepool {
                let doomed = FoundationTransport()
                let recorder = TransportEventRecorder()
                doomed.register(delegate: recorder)

                let receiving = DispatchSemaphore(value: 0)
                recorder.onState = { state in
                    if case .receive = state { receiving.signal() }
                }

                doomed.connect(url: serverURL, timeout: 5)
                XCTAssertEqual(receiving.wait(timeout: .now() + 10), .success,
                               "the server never streamed any data")
                // `doomed` goes out of scope here, still connected, with events in flight.
            }
            // Let the work queue deliver into the freed transport.
            Thread.sleep(forTimeInterval: 0.02)
        }
    }

    // MARK: - State after teardown

    func testRepeatedDisconnectIsIdempotent() {
        connectAndWait()

        transport.disconnect()
        transport.disconnect()
        transport.disconnect()

        assertWriteFails(reason: "the transport is disconnected")
    }

    func testWriteBeforeConnectFailsWithoutHanging() {
        assertWriteFails(reason: "the transport was never connected")
    }

    private func assertWriteFails(reason: String, file: StaticString = #file, line: UInt = #line) {
        let completed = expectation(description: "write completion ran when \(reason)")
        var reported: Error?
        transport.write(data: Data([0x01])) { error in
            reported = error
            completed.fulfill()
        }
        wait(for: [completed], timeout: 10)

        switch reported as? FoundationTransportError {
        case .invalidOutputStream?:
            break
        default:
            XCTFail("expected .invalidOutputStream when \(reason), got \(String(describing: reported))",
                    file: file, line: line)
        }
    }
}
