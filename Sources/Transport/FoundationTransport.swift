//////////////////////////////////////////////////////////////////////////////////////////////////
//
//  FoundationTransport.swift
//  Starscream
//
//  Created by Dalton Cherry on 1/23/19.
//  Copyright © 2019 Vluxe. All rights reserved.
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

import Foundation

public enum FoundationTransportError: Error {
    case invalidRequest
    case invalidOutputStream
    case timeout
}

public class FoundationTransport: NSObject, Transport, StreamDelegate {
    private weak var delegate: TransportEventClient?
    private let workQueue = DispatchQueue(label: "com.vluxe.starscream.websocket", attributes: [])
    private let workQueueKey = DispatchSpecificKey<Void>()
    private var inputStream: InputStream?
    private var outputStream: OutputStream?
    private var isOpen = false
    private var onConnect: ((InputStream, OutputStream) -> Void)?
    private var isTLS = false
    private var certPinner: CertificatePinning?
    
    public var usingTLS: Bool {
        return self.isTLS
    }
    
    public init(streamConfiguration: ((InputStream, OutputStream) -> Void)? = nil) {
        super.init()
        workQueue.setSpecific(key: workQueueKey, value: ())
        onConnect = streamConfiguration
    }
    
    deinit {
        // Mirrors disconnect(): CF*StreamSetDispatchQueue keeps the streams
        // scheduled on workQueue independently of Swift's own reference
        // counting, and Stream.delegate is unowned(unsafe). If this
        // instance is released while still connected without an explicit
        // disconnect(), the streams stay scheduled and can message this
        // (now freed) delegate from workQueue — an EXC_BAD_ACCESS in
        // objc_retain/objc_release. Tearing down here, serialized the same
        // way as disconnect(), closes that gap.
        syncOnWorkQueue {
            tearDownStreamsIfNeeded()
        }
    }
    
    public func connect(url: URL, timeout: Double = 10, certificatePinning: CertificatePinning? = nil) {
        guard let parts = url.getParts() else {
            delegate?.connectionChanged(state: .failed(FoundationTransportError.invalidRequest))
            return
        }
        self.certPinner = certificatePinning
        self.isTLS = parts.isTLS
        var readStream: Unmanaged<CFReadStream>?
        var writeStream: Unmanaged<CFWriteStream>?
        let h = parts.host as NSString
        CFStreamCreatePairWithSocketToHost(nil, h, UInt32(parts.port), &readStream, &writeStream)
        inputStream = readStream!.takeRetainedValue()
        outputStream = writeStream!.takeRetainedValue()
        guard let inStream = inputStream, let outStream = outputStream else {
                return
        }
        inStream.delegate = self
        outStream.delegate = self
    
        if isTLS {
            let key = CFStreamPropertyKey(rawValue: kCFStreamPropertySocketSecurityLevel)
            CFReadStreamSetProperty(inStream, key, kCFStreamSocketSecurityLevelNegotiatedSSL)
            CFWriteStreamSetProperty(outStream, key, kCFStreamSocketSecurityLevelNegotiatedSSL)
        }
        
        onConnect?(inStream, outStream)
        
        isOpen = false
        CFReadStreamSetDispatchQueue(inStream, workQueue)
        CFWriteStreamSetDispatchQueue(outStream, workQueue)
        inStream.open()
        outStream.open()
        
        
        workQueue.asyncAfter(deadline: .now() + timeout, execute: { [weak self] in
            guard let s = self else { return }
            if !s.isOpen {
                s.delegate?.connectionChanged(state: .failed(FoundationTransportError.timeout))
            }
        })
    }
    
    public func disconnect() {
        /*
         Detach and close the streams on workQueue, the same queue their
         CFStream read/write/error events are delivered on. Running the
         teardown here guarantees any event already queued or in-flight
         on workQueue completes before the streams are detached/closed —
         this is what previously caused use-after-free crashes when
         RunLoop's event delivery raced against disconnect(). It replaces
         the fixed-duration sleep this method used to rely on, which
         could not guarantee the in-flight event had actually finished
         under load.
         */
        syncOnWorkQueue {
            tearDownStreamsIfNeeded()
        }
    }

    /// Must be called already serialized on workQueue (via syncOnWorkQueue).
    /// Shared by disconnect() and deinit so both tear the streams down the
    /// same way.
    private func tearDownStreamsIfNeeded() {
        // Skip if already disconnected. isOpen only becomes true once the
        // CFStream handshake (and, with cert pinning, trust evaluation)
        // completes, so checking it here would silently skip teardown —
        // leaking the streams — if this runs while a connection attempt is
        // still in flight. Stream presence is the accurate "is there
        // anything to tear down" signal, matching the check write() uses.
        guard inputStream != nil || outputStream != nil else { return }

        if let stream = inputStream {
            stream.delegate = nil
            CFReadStreamSetDispatchQueue(stream, nil)
            stream.close()
        }
        if let stream = outputStream {
            stream.delegate = nil
            CFWriteStreamSetDispatchQueue(stream, nil)
            stream.close()
        }

        isOpen = false
        outputStream = nil
        inputStream = nil
    }

    public func register(delegate: TransportEventClient) {
        self.delegate = delegate
    }

    public func write(data: Data, completion: @escaping ((Error?) -> ())) {
        let error: Error? = syncOnWorkQueue {
            guard let outStream = outputStream else {
                return FoundationTransportError.invalidOutputStream
            }

            var total = 0
            let buffer = UnsafeRawPointer((data as NSData).bytes).assumingMemoryBound(to: UInt8.self)
            while total < data.count {
                let written = outStream.write(buffer, maxLength: data.count)
                if written < 0 {
                    return FoundationTransportError.invalidOutputStream
                }
                total += written
            }
            return nil
        }

        // The completion may call disconnect(), so invoke it outside the
        // serialized stream operation to avoid re-entrant locking.
        completion(error)
    }

    private func syncOnWorkQueue<T>(_ block: () -> T) -> T {
        if DispatchQueue.getSpecific(key: workQueueKey) != nil {
            return block()
        }
        return workQueue.sync(execute: block)
    }
    
    private func getSecurityData() -> (SecTrust?, String?) {
        #if os(watchOS)
        return (nil, nil)
        #else
        guard let outputStream = outputStream else {
            return (nil, nil)
        }
        let trust = outputStream.property(forKey: kCFStreamPropertySSLPeerTrust as Stream.PropertyKey) as! SecTrust?
        var domain = outputStream.property(forKey: kCFStreamSSLPeerName as Stream.PropertyKey) as! String?
        
        if domain == nil,
            let sslContextOut = CFWriteStreamCopyProperty(outputStream, CFStreamPropertyKey(rawValue: kCFStreamPropertySSLContext)) as! SSLContext? {
            var peerNameLen: Int = 0
            SSLGetPeerDomainNameLength(sslContextOut, &peerNameLen)
            var peerName = Data(count: peerNameLen)
            let _ = peerName.withUnsafeMutableBytes { (peerNamePtr: UnsafeMutablePointer<Int8>) in
                SSLGetPeerDomainName(sslContextOut, peerNamePtr, &peerNameLen)
            }
            if let peerDomain = String(bytes: peerName, encoding: .utf8), peerDomain.count > 0 {
                domain = peerDomain
            }
        }
        return (trust, domain)
        #endif
    }
    
    private func read() {
        guard let stream = inputStream else {
            return
        }
        let maxBuffer = 4096
        let buf = NSMutableData(capacity: maxBuffer)
        let buffer = UnsafeMutableRawPointer(mutating: buf!.bytes).assumingMemoryBound(to: UInt8.self)
        let length = stream.read(buffer, maxLength: maxBuffer)
        if length < 1 {
            return
        }
        let data = Data(bytes: buffer, count: length)
        delegate?.connectionChanged(state: .receive(data))
    }
    
    // MARK: - StreamDelegate
    
    open func stream(_ aStream: Stream, handle eventCode: Stream.Event) {
        switch eventCode {
        case .hasBytesAvailable:
            if aStream == inputStream {
                read()
            }
        case .errorOccurred:
            delegate?.connectionChanged(state: .failed(aStream.streamError))
        case .endEncountered:
            if aStream == inputStream {
                delegate?.connectionChanged(state: .cancelled)
            }
        case .openCompleted:
            if aStream == inputStream {
                let (trust, domain) = getSecurityData()
                if let pinner = certPinner, let trust = trust {
                    pinner.evaluateTrust(trust: trust, domain:  domain, completion: { [weak self] (state) in
                        guard let self = self else { return }
                        // evaluateTrust's completion can run on an arbitrary
                        // queue, well after openCompleted fired, and
                        // disconnect() may have already torn the streams
                        // down in the meantime. Check on workQueue so we
                        // don't resurrect isOpen / report .connected (or
                        // .failed) for a transport that's already been
                        // disconnected.
                        self.syncOnWorkQueue {
                            guard self.inputStream != nil, self.outputStream != nil else { return }
                            switch state {
                            case .success:
                                self.isOpen = true
                                self.delegate?.connectionChanged(state: .connected)
                            case .failed(let error):
                                self.delegate?.connectionChanged(state: .failed(error))
                            }
                        }
                    })
                } else if inputStream != nil && outputStream != nil {
                    // Already on workQueue here (CFStream delegate
                    // callbacks are delivered on workQueue), so a plain
                    // presence check is enough — no need to re-enter
                    // syncOnWorkQueue.
                    isOpen = true
                    delegate?.connectionChanged(state: .connected)
                }
            }
        case .endEncountered:
            if aStream == inputStream {
                delegate?.connectionChanged(state: .cancelled)
            }
        default:
            break
        }
    }
}
