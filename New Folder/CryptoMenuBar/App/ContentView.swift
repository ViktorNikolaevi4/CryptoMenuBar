// =============================
// CryptoMenuBar — minimal macOS Menu Bar app
// SwiftUI + MenuBarExtra + URLSessionWebSocketTask (Binance miniTicker)
// Requires: macOS 13+ (MenuBarExtra)
// No API key needed. Streams: wss://stream.binance.com:9443/
// =============================

// MARK: - CryptoMenuBarApp.swift
import SwiftUI

// MARK: - CryptoMenuBarApp.swift
import SwiftUI


// MARK: - Models
//struct Ticker: Identifiable, Equatable {
//    var id: String { symbol }
//    let symbol: String // e.g., "BTCUSDT"
//    var price: Double
//    var open: Double
//    var history: [Double] = [] // last N prices for sparkline
//
//    var changePercent: Double {
//        guard open != 0 else { return 0 }
//        return (price - open) / open * 100
//    }
//
//    var base: String { String(symbol.prefix { $0.isLetter }.uppercased()) }
//}

// MARK: - Binance payloads (combined-stream miniTicker)
private struct CombinedStream<T: Decodable>: Decodable {
    let stream: String
    let data: T
}

private struct MiniTicker: Decodable {
    let s: String   // symbol
    let c: String   // close price
    let o: String   // open price
}

// MARK: - ViewModel with WebSocket
final class TickerViewModel: ObservableObject {
    @Published var tickers: [String: Ticker] = [:] // key = symbol
    @Published var connectionStatus: String = ""
    @Published var inputSymbol: String = ""

    private var connectAttempt = 0


    private var symbols: [String]
    private lazy var session: URLSession = {
        let config = URLSessionConfiguration.default
        config.waitsForConnectivity = true
        return URLSession(configuration: config)
    }()
    private var ws: URLSessionWebSocketTask?
    private var pingTimer: Timer?
    private var reconnectWorkItem: DispatchWorkItem?
    private var isManualClose = false
    private let maxHistory = 60

    init(initialSymbols: [String]) {
        self.symbols = initialSymbols
        connect()
    }

    // MARK: - Public API
    var orderedTickers: [Ticker] { tickers.values.sorted { $0.symbol < $1.symbol } }

    func addSymbol() {
        let raw = inputSymbol.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        guard !raw.isEmpty else { return }
        let s = raw.hasSuffix("USDT") ? raw : raw + "USDT"
        guard !symbols.contains(s) else { inputSymbol = ""; return }
        symbols.append(s)
        inputSymbol = ""
        reconnect()
    }

    func remove(symbol: String) {
        symbols.removeAll { $0 == symbol }
        tickers[symbol] = nil
        reconnect()
    }

    // MARK: - WebSocket lifecycle
    func connect() {
        guard !symbols.isEmpty else { connectionStatus = "Add a symbol"; return }

        // 1) Список потоков
        let list = symbols.map { "\($0.lowercased())@miniTicker" }

        // 2) Перебор хостов/режимов:
        //    0: binance /stream?streams=...
        //    1: vision  /stream?streams=...
        //    2: binance /ws/<one> (если 1 тикер)
        //    3: vision  /ws/<one> (если 1 тикер)
        let mode = connectAttempt % 4
        let host = (mode == 0 || mode == 2) ? "stream.binance.com" : "data-stream.binance.vision"
        let useSingleWS = (mode >= 2) && list.count == 1

        var url: URL
        if useSingleWS {
            // одиночный поток
            url = URL(string: "wss://\(host)/ws/\(list[0])")!
        } else {
            // комбинированный поток
            let joined = list.joined(separator: "/")
            // у vision порт не обязателен, у stream.binance.com — норм и так, и без явного порта
            url = URL(string: "wss://\(host)/stream?streams=\(joined)")!
        }

        // 3) Запрос с «приятным» Origin — помогает с некоторыми прокси
        var req = URLRequest(url: url)
        req.setValue("https://binance.com", forHTTPHeaderField: "Origin")
        req.timeoutInterval = 15

        isManualClose = false
        connectionStatus = "Connecting…"

        ws?.cancel(with: .goingAway, reason: nil)
        let task = session.webSocketTask(with: req)
        ws = task
        task.resume()

        #if DEBUG
        print("[WS] URL =>", url.absoluteString, "| attempt:", connectAttempt)
        #endif

        startPing()
        receiveLoop()
        connectionStatus = "Connected"
    }


    func disconnect() {
        isManualClose = true
        stopPing()
        ws?.cancel(with: .normalClosure, reason: nil)
        ws = nil
        connectionStatus = "Disconnected"
    }

    func reconnect() {
        disconnect()
        let work = DispatchWorkItem { [weak self] in self?.connect() }
        reconnectWorkItem?.cancel()
        reconnectWorkItem = work
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.8, execute: work)
    }

    private func startPing() {
        stopPing()
        pingTimer = Timer.scheduledTimer(withTimeInterval: 20, repeats: true) { [weak self] _ in
            self?.ws?.sendPing { error in
                if let error = error { self?.handleError(error) }
            }
        }
    }

    private func stopPing() { pingTimer?.invalidate(); pingTimer = nil }

    private func receiveLoop() {
        ws?.receive { [weak self] result in
            guard let self else { return }
            switch result {
            case .failure(let error):
                self.handleError(error)
            case .success(let message):
                switch message {
                case .data(let data): self.handleMessageData(data)
                case .string(let text): self.handleMessageText(text)
                @unknown default: break
                }
                self.receiveLoop() // keep listening
            }
        }
    }

    private func handleMessageText(_ text: String) {
        guard let data = text.data(using: .utf8) else { return }
        handleMessageData(data)
    }

    private func handleMessageData(_ data: Data) {
        if let payload = try? JSONDecoder().decode(CombinedStream<MiniTicker>.self, from: data) {
            applyMiniTicker(payload.data)
        } else if let mt = try? JSONDecoder().decode(MiniTicker.self, from: data) {
            applyMiniTicker(mt)
        } else {
            // silently ignore other frames
        }
    }

    private func applyMiniTicker(_ mt: MiniTicker) {
        guard let price = Double(mt.c), let open = Double(mt.o) else { return }
        DispatchQueue.main.async {
            var t = self.tickers[mt.s] ?? Ticker(symbol: mt.s, price: price, open: open, history: [])
            t.price = price
            t.open = open
            var hist = t.history
            hist.append(price)
            if hist.count > self.maxHistory { hist.removeFirst(hist.count - self.maxHistory) }
            t.history = hist
            self.tickers[mt.s] = t
        }
    }

    private func handleError(_ error: Error) {
        connectAttempt += 1
        DispatchQueue.main.async { self.connectionStatus = "Error: \(error.localizedDescription)" }
        guard !isManualClose else { return }
        DispatchQueue.main.asyncAfter(deadline: .now() + 1.0) { [weak self] in
            self?.connect()
        }
    }

}

// MARK: - Views
struct ContentView: View {
    @EnvironmentObject var vm: TickerViewModel

    var body: some View {
        VStack(spacing: 12) {
            HStack {
                Text("Crypto Quotes")
                    .font(.headline)
                Spacer()
                ConnectionDot(status: vm.connectionStatus)
            }
            .padding(.horizontal)

            if vm.orderedTickers.isEmpty {
                Text("Добавьте тикер (например, BTC или ETH)")
                    .foregroundStyle(.secondary)
                    .padding(.vertical, 16)
            } else {
                ScrollView {
                    LazyVStack(alignment: .leading, spacing: 10) {
                        ForEach(vm.orderedTickers) { t in
                            TickerRow(ticker: t) {
                                vm.remove(symbol: t.symbol)
                            }
                            .padding(.horizontal, 10)
                        }
                    }
                }
                .frame(maxHeight: 280)
            }

            HStack(spacing: 8) {
                TextField("BTC / ETH / UNI …", text: $vm.inputSymbol)
                    .textFieldStyle(.roundedBorder)
                    .onSubmit { vm.addSymbol() }
                Button(action: vm.addSymbol) { Image(systemName: "plus.circle.fill") }
                    .buttonStyle(.borderless)
            }
            .padding(.horizontal)

            HStack {
                Text(vm.connectionStatus)
                    .font(.footnote)
                    .foregroundStyle(.secondary)
                Spacer()
                Button("Reconnect") { vm.reconnect() }
                    .buttonStyle(.link)
            }
            .padding([.horizontal, .bottom])
        }
        .padding(.top, 10)
        .frame(minWidth: 300)
    }
}

struct TickerRow: View {
    let ticker: Ticker
    var onRemove: () -> Void

    private var priceFormatter: NumberFormatter { let nf = NumberFormatter(); nf.numberStyle = .decimal; nf.maximumFractionDigits = 2; return nf }

    var body: some View {
        HStack(alignment: .center, spacing: 10) {
            VStack(alignment: .leading, spacing: 2) {
                HStack(spacing: 6) {
                    Text(ticker.base)
                        .font(.headline)
                    Text(ticker.symbol.suffix(4)) // USDT
                        .font(.subheadline)
                        .foregroundStyle(.secondary)
                }
                Text(priceFormatter.string(from: NSNumber(value: ticker.price)) ?? String(format: "%.2f", ticker.price))
                    .font(.title3.weight(.semibold))
            }
            Spacer(minLength: 12)
            Sparkline(values: ticker.history)
                .frame(width: 86, height: 28)
                .padding(.vertical, 2)
            ChangePill(percent: ticker.changePercent)
            Button(role: .destructive, action: onRemove) { Image(systemName: "minus.circle") }
                .buttonStyle(.plain)
                .padding(.leading, 2)
        }
        .padding(10)
        .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 12, style: .continuous))
    }
}

struct ChangePill: View {
    let percent: Double
    var body: some View {
        let up = percent >= 0
        Text(String(format: "%+.2f%%", percent))
            .font(.subheadline.weight(.semibold))
            .foregroundStyle(.white)
            .padding(.horizontal, 8).padding(.vertical, 4)
            .background(up ? Color.green : Color.red, in: Capsule())
    }
}

struct ConnectionDot: View {
    let status: String
    var body: some View {
        HStack(spacing: 6) {
            Circle()
                .fill(status.hasPrefix("Connected") ? Color.green : (status.hasPrefix("Connecting") ? Color.orange : Color.gray))
                .frame(width: 8, height: 8)
            Text(status).font(.caption).foregroundStyle(.secondary)
        }
    }
}

// MARK: - Sparkline
struct Sparkline: View {
    let values: [Double]

    var body: some View {
        GeometryReader { geo in
            let w = geo.size.width
            let h = geo.size.height
            let vals = values
            if let minV = vals.min(), let maxV = vals.max(), maxV > minV, vals.count > 1 {
                let scale = maxV - minV
                let step = w / CGFloat(vals.count - 1)
                Path { p in
                    for (i, v) in vals.enumerated() {
                        let x = CGFloat(i) * step
                        let y = h - (CGFloat((v - minV) / scale) * h)
                        if i == 0 { p.move(to: CGPoint(x: x, y: y)) } else { p.addLine(to: CGPoint(x: x, y: y)) }
                    }
                }
                .stroke(Color.yellow, lineWidth: 2)
            } else {
                // placeholder line
                Path { p in
                    p.move(to: CGPoint(x: 0, y: h * 0.6))
                    p.addLine(to: CGPoint(x: w, y: h * 0.4))
                }
                .stroke(.secondary, style: StrokeStyle(lineWidth: 1, dash: [3,3]))
            }
        }
    }
}

