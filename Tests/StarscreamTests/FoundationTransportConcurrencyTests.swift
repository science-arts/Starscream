//////////////////////////////////////////////////////////////////////////////////////////////////
//
//  FoundationTransportConcurrencyTests.swift
//  StarscreamTests
//
//  Regression coverage for the use-after-free crash fixed by routing write()
//  and disconnect() through FoundationTransport.workQueue (see
//  docs/cfstream-crash-cause-and-fix.md).
//
//  Before the fix, disconnect() tore down the CFStream pair (delegate = nil,
//  CFxStreamSetDispatchQueue(nil), close()) on whichever queue called it,
//  while write() touched the same streams with no synchronization at all.
//  Both could run concurrently with CFStream's own event delivery on
//  workQueue, which is what crashed in production (CF_IS_OBJC /
//  objc_retain_x0 / CFRelease inside _signalEventSync).
//
//  This crash lives inside CoreFoundation's own (uninstrumented) internals,
//  so it cannot be forced deterministically from a unit test, and Thread
//  Sanitizer cannot see it either — TSan only instruments code we compile,
//  not CoreFoundation's shipped binary. What we *can* verify here is the
//  invariant the fix establishes: write() and disconnect() never touch a
//  FoundationTransport's streams concurrently, and heavy concurrent use
//  never crashes or hangs the process. That is a meaningful regression
//  guard even though it can't reproduce the original crash on demand.
//
//////////////////////////////////////////////////////////////////////////////////////////////////

import XCTest
import Network
@testable import Starscream

private final class Connru: TransportEventClient {
    let connected = XCTestExpectation(description: "connected")
    func connectionChanged(state: ConnectionState) {
        if case .connected = state {
            connected.fulfill()
        }
    }
}

final class FoundationTransportConcurrencyTests: XCTestCase {

    /// A local TCP echo listener so FoundationTransport has a real, actively
    /// flowing CFStream pair to exercise (echoed bytes keep read-side events
    /// arriving on workQueue while we hammer write()/disconnect()).
    private func startEchoListener() throws -> (NWListener, UInt16) {
        let listener = try NWListener(using: .tcp, on: .any)
        listener.newConnectionHandler = { conn in
            conn.stateUpdateHandler = { state in
                if state == .ready { Self.echoLoop(conn) }
            }
            conn.start(queue: .global())
        }
        let ready = XCTestExpectation(description: "listener ready")
        var port: UInt16 = 0
        listener.stateUpdateHandler = { state in
            if case .ready = state, let p = listener.port?.rawValue {
                port = p
                ready.fulfill()
            }
        }
        listener.start(queue: .global())
        wait(for: [ready], timeout: 5)
        return (listener, port)
    }

    private static func echoLoop(_ conn: NWConnection) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 65536) { data, _, isComplete, error in
            if let data = data, !data.isEmpty {
                conn.send(content: data, completion: .contentProcessed({ _ in }))
            }
            if !isComplete && error == nil {
                echoLoop(conn)
            }
        }
    }

    /// Hammers write() from several threads while firing disconnect() from
    /// several other threads concurrently, across many freshly-connected
    /// transports. This exercises exactly the pattern that crashed in
    /// production (concurrent write()/disconnect() on a live CFStream pair).
    /// Passing means: no crash, and every round completes within the
    /// timeout (no self-deadlock from the workQueue re-entrancy guard).
    func testConcurrentWriteAndDisconnectDoesNotCrashOrHang() throws {
        let (listener, port) = try startEchoListener()
        defer { listener.cancel() }

        let rounds = 30
        for round in 0..<rounds {
            let delegate = Connru()
            let transport = FoundationTransport()
            transport.register(delegate: delegate)
            transport.connect(url: URL(string: "ws://127.0.0.1:\(port)/")!)
            wait(for: [delegate.connected], timeout: 5)

            let payload = Data(repeating: 0x42, count: 64)
            let group = DispatchGroup()

            for _ in 0..<4 {
                group.enter()
                DispatchQueue.global().async {
                    for _ in 0..<200 {
                        transport.write(data: payload, completion: { _ in })
                    }
                    group.leave()
                }
            }
            for _ in 0..<3 {
                group.enter()
                DispatchQueue.global().async {
                    transport.disconnect()
                    group.leave()
                }
            }

            let result = group.wait(timeout: .now() + 10)
            XCTAssertEqual(result, .success, "round \(round) did not complete — possible self-deadlock in workQueue serialization")
        }
    }

    /// Regression test for the write()-completion re-entrancy case: WSEngine's
    /// graceful stop() writes a close frame and, from that write's completion,
    /// calls disconnect() on the very same call stack. Because write() and
    /// disconnect() now both serialize through workQueue, this must not
    /// deadlock — the DispatchSpecificKey check lets disconnect() run inline
    /// when it's invoked while already on workQueue.
    func testDisconnectFromWriteCompletionDoesNotDeadlock() throws {
        let (listener, port) = try startEchoListener()
        defer { listener.cancel() }

        let delegate = Connru()
        let transport = FoundationTransport()
        transport.register(delegate: delegate)
        transport.connect(url: URL(string: "ws://127.0.0.1:\(port)/")!)
        wait(for: [delegate.connected], timeout: 5)

        let done = XCTestExpectation(description: "write-then-disconnect completed")
        transport.write(data: Data([0x01, 0x02, 0x03]), completion: { _ in
            // Mirrors WSEngine.stop()'s completion calling forceStop() -> disconnect().
            transport.disconnect()
            done.fulfill()
        })

        wait(for: [done], timeout: 5)
    }
}
