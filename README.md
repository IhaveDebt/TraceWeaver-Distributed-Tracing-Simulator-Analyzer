//
// TraceWeaver.swift
// TraceWeaver: Distributed Tracing Simulator & Analyzer
// - Simulates requests across microservices producing spans
// - Aggregates spans into traces, computes critical path (longest-latency path)
// - Exports traces as JSON and prints a simple ASCII flame display
//
// Swift 5+
//

import Foundation

// -----------------------------
// Models
// -----------------------------
struct Span: Codable {
    let traceID: UUID
    let spanID: UUID
    let parentSpanID: UUID?
    let service: String
    let operation: String
    let startMs: UInt64
    let durationMs: UInt64
    let tags: [String: String]
    
    func toDict() -> [String: Any] {
        return [
            "trace_id": traceID.uuidString,
            "span_id": spanID.uuidString,
            "parent_span_id": parentSpanID?.uuidString as Any,
            "service": service,
            "operation": operation,
            "start_ms": startMs,
            "duration_ms": durationMs,
            "tags": tags
        ]
    }
}

struct Trace {
    let traceID: UUID
    var spans: [Span]
    
    func durationMs() -> UInt64 {
        guard let minStart = spans.min(by: { $0.startMs < $1.startMs })?.startMs,
              let maxEnd = spans.max(by: { ($0.startMs + $0.durationMs) < ($1.startMs + $1.durationMs) }) else {
            return 0
        }
        return maxEnd - minStart
    }
}

// -----------------------------
// Utilities
// -----------------------------
extension UInt64 {
    static func nowMs() -> UInt64 {
        return UInt64(Date().timeIntervalSince1970 * 1000.0)
    }
}

func prettyMs(_ ms: UInt64) -> String {
    if ms >= 1000 { return String(format: "%.2fs", Double(ms)/1000.0) }
    return "\(ms)ms"
}

func jsonEncode(_ obj: Any) -> String {
    guard JSONSerialization.isValidJSONObject(obj) else { return "{}" }
    let data = try! JSONSerialization.data(withJSONObject: obj, options: [.prettyPrinted, .sortedKeys])
    return String(data: data, encoding: .utf8) ?? "{}"
}

func weightedRandomChoice<T>(_ items: [(T, Double)]) -> T {
    let sum = items.reduce(0.0) { $0 + $1.1 }
    var r = Double.random(in: 0..<sum)
    for item in items {
        r -= item.1
        if r <= 0 { return item.0 }
    }
    return items.first!.0
}

// -----------------------------
// Simulator: Services + topology
// -----------------------------
final class Service {
    let name: String
    // operations with mean durations (ms)
    let operations: [(String, Double)]
    // downstream calls: (serviceName, probability, average fanout)
    let downstream: [(String, Double, Int)]
    init(name: String, operations: [(String, Double)], downstream: [(String, Double, Int)]) {
        self.name = name
        self.operations = operations
        self.downstream = downstream
    }
    
    func sampleOperation() -> (String, UInt64) {
        let op = operations.randomElement()!
        // sample duration with jitter (normal-ish)
        let jitter = Double.random(in: -0.5...0.5) * 0.4 * op.1
        let dur = max(1.0, op.1 + jitter + Double.random(in: -op.1*0.1...op.1*0.1))
        return (op.0, UInt64(dur.rounded()))
    }
}

final class Topology {
    var services: [String: Service] = [:]
    func add(_ s: Service) { services[s.name] = s }
    func service(_ name: String) -> Service? { services[name] }
}

// -----------------------------
// Tracing Engine
// -----------------------------
final class TracingEngine {
    let topology: Topology
    var traces: [Trace] = []
    
    init(topology: Topology) {
        self.topology = topology
    }
    
    // Simulate a single incoming request that starts at 'entryService'
    func simulateRequest(entryService: String, samplingSeed: Int = Int.random(in: 0...1_000_000)) -> Trace {
        let traceID = UUID()
        var spans: [Span] = []
        let rootStart = UInt64.nowMs()
        // recursive simulate with simulated time offsets
        func visit(serviceName: String, parentID: UUID?, startOffsetMs: UInt64) {
            guard let svc = topology.service(serviceName) else { return }
            let op = svc.sampleOperation()
            let spanID = UUID()
            let startMs = rootStart + startOffsetMs
            let durationMs = op.1
            // create span for this service/operation
            let span = Span(traceID: traceID, spanID: spanID, parentSpanID: parentID, service: svc.name, operation: op.0, startMs: startMs, durationMs: durationMs, tags: ["env":"sim","seed":"\(samplingSeed)"])
            spans.append(span)
            // downstream fanout sampling: each downstream target may be called 0..fanout times
            for (downName, prob, fanout) in svc.downstream {
                if Double.random(in: 0..<1.0) <= prob {
                    let calls = Int.random(in: 1...fanout)
                    for c in 0..<calls {
                        // offset child start by some fraction of parent duration + network jitter
                        let offset = startOffsetMs + UInt64(Double(durationMs) * Double.random(in: 0.0...0.8)) + UInt64(Double.random(in: -10...30))
                        visit(serviceName: downName, parentID: spanID, startOffsetMs: offset)
                    }
                }
            }
        }
        visit(serviceName: entryService, parentID: nil, startOffsetMs: 0)
        let trace = Trace(traceID: traceID, spans: spans.sorted(by: { $0.startMs < $1.startMs }))
        traces.append(trace)
        return trace
    }
    
    // Bulk simulate many requests
    func runLoad(entry: String, qps: Int, durationSec: Int) {
        let total = qps * durationSec
        for i in 0..<total {
            let trace = simulateRequest(entryService: entry, samplingSeed: i)
            if i % max(1, total/10) == 0 {
                print("[Sim] Created \(i) / \(total) traces (latest trace duration \(prettyMs(trace.durationMs())))")
            }
        }
        print("[Sim] Done: total traces = \(traces.count)")
    }
    
    // Aggregate: group traces by traceID and produce JSON array of spans
    func exportTracesJSON() -> String {
        let all = traces.map { t in
            t.spans.map { $0.toDict() }
        }.flatMap { $0 }
        return jsonEncode(all)
    }
    
    // Compute critical path (longest-latency path) for a single trace
    // Build parent-child map and compute longest path (start offset + duration).
    func criticalPath(trace: Trace) -> [Span] {
        var byID: [UUID: Span] = [:]
        var children: [UUID: [Span]] = [:]
        var roots: [Span] = []
        for s in trace.spans {
            byID[s.spanID] = s
            if let pid = s.parentSpanID { children[pid, default: []].append(s) }
            else { roots.append(s) }
        }
        // DFS compute longest path from root (measured by end time)
        var bestPath: [Span] = []
        func dfs(_ cur: Span, path: [Span]) {
            let newPath = path + [cur]
            let childs = children[cur.spanID] ?? []
            if childs.isEmpty {
                // leaf: evaluate end time across path
                let end = newPath.map { $0.startMs + $0.durationMs }.max() ?? 0
                let start = newPath.map { $0.startMs }.min() ?? 0
                let spanLen = end - start
                let bestLen = (bestPath.map { $0.startMs + $0.durationMs }.max() ?? 0) - (bestPath.map { $0.startMs }.min() ?? 0)
                if spanLen > bestLen { bestPath = newPath }
            } else {
                for c in childs { dfs(c, path: newPath) }
            }
        }
        for r in roots { dfs(r, path: []) }
        return bestPath
    }
    
    // Produce a simple ASCII flame-like view for a trace (by indenting spans by depth and showing duration)
    func asciiFlame(trace: Trace, maxWidth: Int = 80) -> String {
        // create parent map
        var children: [UUID: [Span]] = [:]
        var roots: [Span] = []
        for s in trace.spans {
            if let p = s.parentSpanID { children[p, default: []].append(s) }
            else { roots.append(s) }
        }
        // compute trace start and end
        let tStart = trace.spans.map { $0.startMs }.min() ?? 0
        let tEnd = trace.spans.map { $0.startMs + $0.durationMs }.max() ?? 0
        let total = max(1, tEnd - tStart)
        
        var out = ""
        func renderSpan(_ s: Span, depth: Int) {
            let relStart = Int(Double(s.startMs - tStart) / Double(total) * Double(maxWidth))
            let relLen = max(1, Int(Double(s.durationMs) / Double(total) * Double(maxWidth)))
            let pad = String(repeating: " ", count: depth * 2)
            let left = String(repeating: " ", count: relStart)
            let bar = String(repeating: "=", count: relLen)
            out += "\(pad)\(left)[\(s.service).\(s.operation) \(prettyMs(s.durationMs))]\n"
            for c in (children[s.spanID] ?? []).sorted(by: { $0.startMs < $1.startMs }) {
                renderSpan(c, depth: depth + 1)
            }
        }
        for r in roots.sorted(by: { $0.startMs < $1.startMs }) {
            renderSpan(r, depth: 0)
        }
        return out
    }
}

// -----------------------------
// Demo Topology and Runner
// -----------------------------
func buildSampleTopology() -> Topology {
    let topo = Topology()
    // API gateway -> auth service, userservice, ordersservice
    topo.add(Service(name: "api-gateway",
                     operations: [("http.request", 20), ("http.proxy", 5)],
                     downstream: [("auth", 0.7, 1), ("user", 0.6, 1), ("orders", 0.8, 2)]))
    topo.add(Service(name: "auth",
                     operations: [("auth.verify", 8), ("auth.token", 12)],
                     downstream: [("db", 0.6, 1)]))
    topo.add(Service(name: "user",
                     operations: [("user.get", 15), ("user.update", 30)],
                     downstream: [("db", 0.8, 1), ("cache", 0.5, 1)]))
    topo.add(Service(name: "orders",
                     operations: [("orders.create", 120), ("orders.list", 40)],
                     downstream: [("payment", 0.6, 1), ("db", 0.9, 2)]))
    topo.add(Service(name: "payment",
                     operations: [("payment.charge", 200), ("payment.refund", 120)],
                     downstream: [("bank", 0.3, 1)]))
    topo.add(Service(name: "db",
                     operations: [("sql.query", 25), ("sql.update", 50)],
                     downstream: []))
    topo.add(Service(name: "cache",
                     operations: [("cache.get", 2), ("cache.set", 5)],
                     downstream: []))
    topo.add(Service(name: "bank",
                     operations: [("bank.call", 300)],
                     downstream: []))
    return topo
}

func demoTraceWeaver() {
    print("=== TraceWeaver: Distributed Tracing Simulator & Analyzer ===\n")
    let topo = buildSampleTopology()
    let engine = TracingEngine(topology: topo)
    // simulate modest load: 40 requests at varied times
    engine.runLoad(entry: "api-gateway", qps: 5, durationSec: 8) // 40 traces
    
    // pick a few traces to analyze
    if let trace = engine.traces.randomElement() {
        print("\n-- Sample Trace Overview (traceID: \(trace.traceID)) --")
        print("Trace duration:", prettyMs(trace.durationMs()))
        print("Span count:", trace.spans.count)
        
        // print spans sorted
        print("\nSpans (start,dur,service.operation):")
        for s in trace.spans {
            print(" - \(s.startMs) +\(s.durationMs) \(s.service).\(s.operation)")
        }
        
        // compute critical path
        let crit = engine.criticalPath(trace: trace)
        print("\nCritical Path (longest path):")
        for s in crit {
            print(" -> \(s.service).\(s.operation) \(prettyMs(s.durationMs))")
        }
        
        // print ASCII flame
        print("\nASCII Flame View:")
        let flame = engine.asciiFlame(trace: trace, maxWidth: 80)
        print(flame)
    } else {
        print("No traces created.")
    }
    
    // export aggregated spans to JSON file
    let jsonAll = engine.exportTracesJSON()
    let outURL = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent("traceweaver_spans.json")
    try? jsonAll.data(using: .utf8)?.write(to: outURL)
    print("Exported spans JSON to:", outURL.path)
}

demoTraceWeaver()
