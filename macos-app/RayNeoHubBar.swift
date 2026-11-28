import AppKit
import Carbon
import SwiftUI

private let HUB_ROOT: String = {
    if let envRoot = ProcessInfo.processInfo.environment["RAYNEO_HUB_ROOT"], !envRoot.isEmpty {
        return envRoot
    }
    if let plistRoot = Bundle.main.infoDictionary?["RayNeoHubRoot"] as? String, !plistRoot.isEmpty {
        return plistRoot
    }
    return NSHomeDirectory() + "/Developer/personal/rayneo-hub"
}()
private let HUB_PY = "\(HUB_ROOT)/approval_hub.py"
private let PYTHON_BIN: String = {
    let brew = "/opt/homebrew/bin/python3"
    return FileManager.default.isExecutableFile(atPath: brew) ? brew : "/usr/bin/python3"
}()
private let KNOWN_PROJECTS: [String] = {
    let cfgPath = ProcessInfo.processInfo.environment["RAYNEO_PROJECTS_FILE"]
        ?? (NSHomeDirectory() + "/.config/rayneo-hub/projects.json")
    guard let data = try? Data(contentsOf: URL(fileURLWithPath: cfgPath)),
          let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
          let list = obj["projects"] as? [[String: Any]] else {
        return ["general"]
    }
    let ids = list.compactMap { ($0["id"] as? String)?.trimmingCharacters(in: .whitespacesAndNewlines) }
        .filter { !$0.isEmpty }
    return ids.isEmpty ? ["general"] : ids
}()

struct QueueItem: Codable, Identifiable, Equatable {
    let id: Int
    let revision: Int
    let source: String?
    let tier: String
    let status: String
    let action_type: String
    let project: String
    let target_chat: String
    let summary: String
    let draft_reply: String
    let risk: String
    let execution_status: String?
    let execution_note: String?
}

struct JobItem: Codable, Identifiable, Equatable {
    let id: Int
    let decision_id: Int
    let executor: String
    let state: String
    let project: String
    let summary: String
    let result_summary: String
    let external_url: String
    let updated_at: String
}

struct BoardSnapshot: Codable {
    let glasses_online: Bool
    let ntfy_configured: Bool?
    let bark_configured: Bool?
    let webhook_configured: Bool?
    let push_channels: [String]?
    let poki_running: Bool
    let watcher_running: Bool
    let hub_server_running: Bool?
    let daily_push_count: Int
    let daily_cap: Int
    let daily_t3_count: Int?
    let daily_t3_cap: Int?
    let poki_breaker_open: Bool
    let llm_mode: String
    let llm_model: String
    let focused_id: Int?
    let queue: [QueueItem]
    let recent_jobs: [JobItem]?
}

private struct UpdateDraftResp: Codable {
    let ok: Bool
    let revision: Int?
    let status: String?
    let error: String?
}

final class HubModel: ObservableObject {
    @Published var snapshot: BoardSnapshot?
    @Published var draftText: String = ""
    @Published var busy: Bool = false
    @Published var toast: String = "就绪 · ⌃⌥→ 下一条 · ⌃⌥↵ 确认 · ⌃⌥⌫ 跳过"
    @Published var isPinnedOnTop: Bool = true {
        didSet { onPinChanged?(isPinnedOnTop) }
    }

    var onBadgeUpdated: ((Int, Bool) -> Void)?
    var onPinChanged: ((Bool) -> Void)?

    private var lastSyncedItemID: Int?
    private var lastSyncedRevision: Int?
    private var lastSyncedDraft: String = ""
    private var refreshTimer: Timer?

    var focusedItem: QueueItem? {
        guard let snap = snapshot, !snap.queue.isEmpty else { return nil }
        if let fid = snap.focused_id, let found = snap.queue.first(where: { $0.id == fid }) {
            return found
        }
        return snap.queue.first
    }

    var stackRunning: Bool {
        (snapshot?.poki_running ?? false) && (snapshot?.watcher_running ?? false)
    }

    func startAutoRefresh() {
        refresh()
        refreshTimer?.invalidate()
        refreshTimer = Timer.scheduledTimer(withTimeInterval: 4.0, repeats: true) { [weak self] _ in
            guard let self, !self.busy else { return }
            self.refresh(silent: true)
        }
    }

    func ensureStackRunning() {
        runShell("\(HUB_ROOT)/start-stack.sh") { [weak self] _, _ in
            self?.refresh(silent: true)
        }
    }

    func toggleStack() {
        guard !busy else { return }
        busy = true
        let script = stackRunning ? "\(HUB_ROOT)/stop-stack.sh" : "\(HUB_ROOT)/start-stack.sh"
        toast = stackRunning ? "正在停止后台服务…" : "正在启动 Poki / 回调 / 接入服务…"
        runShell(script) { [weak self] _, _ in
            DispatchQueue.main.async {
                self?.busy = false
                self?.toast = (self?.stackRunning ?? false) ? "后台服务已停止" : "后台服务已启动"
                self?.refresh(silent: true)
            }
        }
    }

    func refresh(silent: Bool = false) {
        runPython(["action", "snapshot"]) { [weak self] code, stdout, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                guard code == 0, let data = stdout.data(using: .utf8),
                      let decoded = try? JSONDecoder().decode(BoardSnapshot.self, from: data) else {
                    if !silent {
                        self.toast = "刷新失败：\(stderr.prefix(80))"
                    }
                    return
                }
                self.snapshot = decoded
                let cur = self.focusedItem
                if cur?.id != self.lastSyncedItemID || cur?.revision != self.lastSyncedRevision {
                    self.lastSyncedItemID = cur?.id
                    self.lastSyncedRevision = cur?.revision
                    self.lastSyncedDraft = cur?.draft_reply ?? ""
                    self.draftText = cur?.draft_reply ?? ""
                } else if let cur, self.draftText == self.lastSyncedDraft, cur.draft_reply != self.lastSyncedDraft {
                    self.lastSyncedDraft = cur.draft_reply
                    self.draftText = cur.draft_reply
                }
                self.onBadgeUpdated?(decoded.queue.count, decoded.poki_running && decoded.watcher_running)
            }
        }
    }

    func nextItem() {
        guard !busy else { return }
        busy = true
        toast = "切换下一条…"
        runPython(["action", "next", "--channel", "mac_hud"]) { [weak self] code, _, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                self.toast = code == 0 ? "已切换焦点条目" : "切换失败：\(stderr.prefix(60))"
                self.refresh(silent: true)
            }
        }
    }

    func focusItem(_ id: Int) {
        guard !busy else { return }
        busy = true
        toast = "聚焦 #\(id)…"
        runPython(["action", "focus", "--id", "\(id)"]) { [weak self] code, _, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                self.toast = code == 0 ? "已聚焦 #\(id)" : "聚焦失败：\(stderr.prefix(60))"
                self.refresh(silent: true)
            }
        }
    }

    func setProject(for item: QueueItem, project: String) {
        guard !busy else { return }
        busy = true
        toast = "设置 #\(item.id) 项目为 \(project)…"
        runPython([
            "action", "set-project",
            "--id", "\(item.id)",
            "--revision", "\(item.revision)",
            "--project", project,
        ]) { [weak self] code, stdout, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                if code == 0 {
                    self.toast = "✓ #\(item.id) 已绑定项目 \(project)（需重新预览确认）"
                } else {
                    self.toast = "⚠️ 切换项目失败：\(stderr.isEmpty ? stdout.prefix(60) : stderr.prefix(60))"
                }
                self.refresh(silent: true)
            }
        }
    }

    func confirmFocused() {
        guard !busy, let item = focusedItem else { return }
        let edited = draftText.trimmingCharacters(in: .whitespacesAndNewlines)
        // Blocker #3 fix: never send old DB draft when user cleared the editor to empty/whitespace!
        if (item.action_type == "wechat_reply" || item.action_type == "t3_task") && edited.isEmpty {
            toast = "⚠️ 正文不能为空，已中止确认发送"
            return
        }
        busy = true
        let needsSave = !edited.isEmpty && edited != item.draft_reply
        let isStep2 = item.status == "awaiting_second_confirm" && !needsSave

        let executeConfirm = { (targetRev: Int, targetStatus: String) in
            self.toast = isStep2 ? "正在校验并执行 #\(item.id)…" : "正在进入 #\(item.id) 第一步预览确认…"
            self.runPython([
                "action", "confirm",
                "--id", "\(item.id)",
                "--revision", "\(targetRev)",
                "--expected-status", targetStatus,
                "--enable-t3",
                "--channel", "mac_hud",
            ]) { code, stdout, stderr in
                DispatchQueue.main.async {
                    self.busy = false
                    let parsed = stdout.data(using: .utf8).flatMap { try? JSONSerialization.jsonObject(with: $0) as? [String: Any] }
                    let topStatus = parsed?["status"] as? String ?? ""
                    let rec = parsed?["record"] as? [String: Any]
                    let dispatchObj = rec?["dispatch"] as? [String: Any]
                    let dispatchStatus = dispatchObj?["status"] as? String ?? ""
                    let rowObj = parsed?["row"] as? [String: Any]
                    let execStatus = rowObj?["execution_status"] as? String ?? ""
                    let effectiveStatus = !topStatus.isEmpty ? topStatus : (!dispatchStatus.isEmpty ? dispatchStatus : execStatus)

                    if code != 0 || ["stale_revision", "stale_state", "conflict_retry", "not_actionable", "not_found", "duplicate_event", "empty_draft"].contains(effectiveStatus) {
                        if ["stale_revision", "stale_state", "conflict_retry", "not_actionable"].contains(effectiveStatus) {
                            self.toast = "⚠️ #\(item.id) 内容或状态已变更，已中止防错发，请刷新核对"
                        } else {
                            let detail = stderr.isEmpty ? (effectiveStatus.isEmpty ? String(stdout.prefix(70)) : effectiveStatus) : String(stderr.prefix(70))
                            self.toast = "确认失败：\(detail)"
                        }
                    } else if effectiveStatus == "needs_project" {
                        self.toast = "⚠️ #\(item.id) 未明确目标项目，请先在卡片选择项目"
                    } else if effectiveStatus == "t3_daily_capped" {
                        self.toast = "⚠️ 今日 T3 派单已达安全上限"
                    } else if effectiveStatus == "blocked_allowlist" {
                        self.toast = "🚫 #\(item.id) 不在白名单，已拦截未发送"
                    } else if effectiveStatus == "awaiting_second_confirm" {
                        self.toast = "👀 已锁定 #\(item.id) 预览，核对无误再按 ⌃⌥↵ 发出"
                    } else if ["sent_poki", "sent_and_audited"].contains(effectiveStatus) || execStatus == "sent_poki" {
                        self.toast = "✅ #\(item.id) 已安全代发并留底"
                    } else if effectiveStatus == "dispatched" || execStatus == "dispatched_t3" {
                        self.toast = "✅ #\(item.id) 已派单给 T3（完成后自动回调通知）"
                    } else if effectiveStatus == "duplicate_blocked" {
                        self.toast = "ℹ️ #\(item.id) 已在执行账本中，避免重复派发"
                    } else if effectiveStatus == "reviewed" || parsed?["decision_id"] != nil {
                        self.toast = "✓ 已处理 #\(item.id)"
                    } else {
                        self.toast = "⚠️ 未确认执行状态，请刷新核对 #\(item.id)"
                    }
                    self.refresh(silent: true)
                }
            }
        }

        // Strict P0-1 fix: save draft first; if save fails, ABORT confirm! Saving resets status to pending (requires fresh Step 1 preview).
        if needsSave {
            toast = "正在保存 #\(item.id) 新草稿…"
            runPython([
                "action", "update-draft",
                "--id", "\(item.id)",
                "--revision", "\(item.revision)",
                "--text", edited,
            ]) { code, stdout, stderr in
                DispatchQueue.main.async {
                    guard code == 0,
                          let data = stdout.data(using: .utf8),
                          let resp = try? JSONDecoder().decode(UpdateDraftResp.self, from: data),
                          resp.ok,
                          let newRev = resp.revision else {
                        self.busy = false
                        self.toast = "⚠️ 保存草稿失败，已中止发送：\(stderr.isEmpty ? stdout.prefix(60) : stderr.prefix(60))"
                        self.refresh(silent: true)
                        return
                    }
                    executeConfirm(newRev, resp.status ?? "pending")
                }
            }
        } else {
            executeConfirm(item.revision, item.status)
        }
    }

    func cancelFocused() {
        guard !busy, let item = focusedItem else { return }
        busy = true
        toast = "正在跳过取消 #\(item.id)…"
        runPython([
            "action", "cancel",
            "--id", "\(item.id)",
            "--revision", "\(item.revision)",
            "--expected-status", item.status,
            "--channel", "mac_hud",
        ]) { [weak self] code, stdout, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                if code == 0,
                   let data = stdout.data(using: .utf8),
                   let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                   obj["status"] == nil,
                   obj["decision_id"] != nil {
                    self.toast = "🚫 已跳过 #\(item.id)"
                } else {
                    let msg = stderr.isEmpty ? stdout : stderr
                    self.toast = "⚠️ 跳过冲突或已失效：\(msg.prefix(60))"
                }
                self.refresh(silent: true)
            }
        }
    }

    func runRhythm(_ mode: String) {
        guard !busy else { return }
        busy = true
        let labels = ["morning": "晨间 L2 同步", "noon": "午间 L1 批处理", "evening": "晚间复盘"]
        toast = "正在执行\(labels[mode] ?? mode)…"
        runShell("\(HUB_ROOT)/run-rhythm.sh \(mode)") { [weak self] code, _ in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                self.toast = code == 0 ? "✓ \(labels[mode] ?? mode)已完成" : "⚠️ 执行异常，请查看日志"
                self.refresh(silent: true)
                if mode == "evening" {
                    let report = NSHomeDirectory() + "/.local/share/rayneo-hub/reports/latest-evening.md"
                    NSWorkspace.shared.open(URL(fileURLWithPath: report))
                }
            }
        }
    }

    func syncRecords() {
        guard !busy else { return }
        busy = true
        toast = "正在拉取 OpenRayneo 手机同步记录…"
        runPython(["sync-records"]) { [weak self] code, stdout, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                if code == 0 {
                    self.toast = "✓ 记录同步完成：\(stdout.replacingOccurrences(of: "\n", with: " ").prefix(52))"
                } else {
                    self.toast = "ℹ️ 手机同步未就绪（OpenRayneo 本地服务未运行）"
                    let _ = stderr
                }
                self.refresh(silent: true)
            }
        }
    }

    func reconcileJobs() {
        guard !busy else { return }
        busy = true
        toast = "正在刷新 T3 执行进度与回调…"
        runPython(["reconcile-jobs"]) { [weak self] code, stdout, stderr in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                self.toast = code == 0 ? "✓ T3 进度已核对：\(stdout.replacingOccurrences(of: "\n", with: " ").prefix(50))" : "⚠️ 核对失败：\(stderr.prefix(60))"
                self.refresh(silent: true)
            }
        }
    }

    func testPush() {
        guard !busy else { return }
        busy = true
        toast = "正在测试推送通道（ntfy / 眼镜）…"
        runPython(["test-push"]) { [weak self] code, _, _ in
            DispatchQueue.main.async {
                guard let self else { return }
                self.busy = false
                if code == 0 {
                    self.toast = "✓ 推送已受理，请看手机通知栏 / 雷鸟镜片"
                } else {
                    self.toast = "⚠️ 未配 NTFY_URL 且眼镜未直连（请在 env 填入 NTFY_URL）"
                }
            }
        }
    }

    func openConfigFile(_ filename: String, defaultContent: String = "") {
        let dir = NSHomeDirectory() + "/.config/rayneo-hub"
        let path = "\(dir)/\(filename)"
        if !FileManager.default.fileExists(atPath: path) {
            try? FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
            try? defaultContent.write(toFile: path, atomically: true, encoding: .utf8)
        }
        NSWorkspace.shared.open(URL(fileURLWithPath: path))
    }

    func openAuditFolder() {
        let path = NSHomeDirectory() + "/.local/share/rayneo-hub/audit"
        try? FileManager.default.createDirectory(atPath: path, withIntermediateDirectories: true)
        NSWorkspace.shared.open(URL(fileURLWithPath: path))
    }

    private func runPython(_ args: [String], completion: @escaping (Int32, String, String) -> Void) {
        DispatchQueue.global(qos: .userInitiated).async {
            let proc = Process()
            proc.executableURL = URL(fileURLWithPath: PYTHON_BIN)
            proc.arguments = [HUB_PY] + args
            proc.currentDirectoryURL = URL(fileURLWithPath: HUB_ROOT)
            let outPipe = Pipe()
            let errPipe = Pipe()
            proc.standardOutput = outPipe
            proc.standardError = errPipe
            do {
                try proc.run()
                let outData = outPipe.fileHandleForReading.readDataToEndOfFile()
                let errData = errPipe.fileHandleForReading.readDataToEndOfFile()
                proc.waitUntilExit()
                completion(
                    proc.terminationStatus,
                    String(data: outData, encoding: .utf8) ?? "",
                    String(data: errData, encoding: .utf8) ?? ""
                )
            } catch {
                completion(-1, "", error.localizedDescription)
            }
        }
    }

    private func runShell(_ cmd: String, completion: @escaping (Int32, String) -> Void) {
        DispatchQueue.global(qos: .userInitiated).async {
            let proc = Process()
            proc.executableURL = URL(fileURLWithPath: "/bin/sh")
            proc.arguments = ["-c", cmd]
            proc.currentDirectoryURL = URL(fileURLWithPath: HUB_ROOT)
            let pipe = Pipe()
            proc.standardOutput = pipe
            proc.standardError = pipe
            do {
                try proc.run()
                let data = pipe.fileHandleForReading.readDataToEndOfFile()
                proc.waitUntilExit()
                completion(proc.terminationStatus, String(data: data, encoding: .utf8) ?? "")
            } catch {
                completion(-1, error.localizedDescription)
            }
        }
    }
}

struct VisualEffectBackground: NSViewRepresentable {
    func makeNSView(context: Context) -> NSVisualEffectView {
        let v = NSVisualEffectView()
        v.material = .hudWindow
        v.blendingMode = .behindWindow
        v.state = .active
        return v
    }
    func updateNSView(_ nsView: NSVisualEffectView, context: Context) {}
}

struct FloatingBoardView: View {
    @ObservedObject var model: HubModel
    var onHide: () -> Void

    var body: some View {
        ZStack {
            VisualEffectBackground()
                .ignoresSafeArea()

            VStack(alignment: .leading, spacing: 10) {
                headerBar
                statusStrip
                queueStrip
                mainCard
                actionButtons
                recentJobsStrip
                footerTools
                toastBar
            }
            .padding(14)
        }
        .frame(width: 382, height: 548)
        .preferredColorScheme(.dark)
    }

    private var headerBar: some View {
        HStack(spacing: 8) {
            Image(systemName: "eyeglasses")
                .font(.system(size: 15, weight: .semibold))
                .foregroundStyle(Color(red: 0.2, green: 0.85, blue: 0.45))
            Text("RayNeo Hub")
                .font(.system(size: 14, weight: .bold))
            Spacer()
            Button {
                model.isPinnedOnTop.toggle()
            } label: {
                Image(systemName: model.isPinnedOnTop ? "pin.fill" : "pin")
                    .font(.system(size: 11))
                    .foregroundStyle(model.isPinnedOnTop ? .green : .secondary)
            }
            .buttonStyle(.plain)
            .help(model.isPinnedOnTop ? "已置顶悬浮" : "取消置顶")

            Button {
                model.refresh()
            } label: {
                Image(systemName: "arrow.clockwise")
                    .font(.system(size: 11))
            }
            .buttonStyle(.plain)
            .disabled(model.busy)
            .help("刷新状态")

            Button(action: onHide) {
                Image(systemName: "minus.circle")
                    .font(.system(size: 12))
                    .foregroundStyle(.secondary)
            }
            .buttonStyle(.plain)
            .help("收起到菜单栏 (⌃⌥Space)")
        }
    }

    private var statusStrip: some View {
        let ntfy = model.snapshot?.ntfy_configured ?? false
        let webhook = model.snapshot?.webhook_configured ?? false
        let direct = model.snapshot?.glasses_online ?? false
        let pushLabel = ntfy ? "ntfy" : (webhook ? "Hook" : (direct ? "直连" : "未配"))
        let pushOk = ntfy || webhook || direct
        return HStack(spacing: 6) {
            statusPill("推镜:\(pushLabel)", ok: pushOk)
            statusPill("安全代发", ok: model.snapshot?.poki_running ?? false)
            statusPill("HTTP", ok: model.snapshot?.hub_server_running ?? false)
            Spacer()
            let used = model.snapshot?.daily_push_count ?? 0
            let cap = model.snapshot?.daily_cap ?? 8
            Text("推 \(used)/\(cap)")
                .font(.system(size: 10.5, weight: .medium, design: .monospaced))
                .foregroundStyle(used >= cap ? .orange : .secondary)
            Button(model.stackRunning ? "停后台" : "启后台") {
                model.toggleStack()
            }
            .font(.system(size: 10, weight: .medium))
            .buttonStyle(.bordered)
            .controlSize(.mini)
        }
    }

    private func statusPill(_ label: String, ok: Bool) -> some View {
        HStack(spacing: 4) {
            Circle()
                .fill(ok ? Color.green : Color.gray.opacity(0.6))
                .frame(width: 6, height: 6)
            Text(label)
                .font(.system(size: 10, weight: .medium))
                .foregroundStyle(ok ? .primary : .secondary)
        }
        .padding(.horizontal, 6)
        .padding(.vertical, 3)
        .background(Color.white.opacity(0.07), in: Capsule())
    }

    private var queueStrip: some View {
        let items = model.snapshot?.queue ?? []
        return Group {
            if items.isEmpty {
                EmptyView()
            } else {
                ScrollView(.horizontal, showsIndicators: false) {
                    HStack(spacing: 6) {
                        ForEach(items) { item in
                            let selected = item.id == model.focusedItem?.id
                            Button {
                                model.focusItem(item.id)
                            } label: {
                                HStack(spacing: 4) {
                                    if item.status == "awaiting_second_confirm" {
                                        Circle().fill(Color.orange).frame(width: 6, height: 6)
                                    } else if item.tier == "L2" {
                                        Circle().fill(Color.red).frame(width: 6, height: 6)
                                    }
                                    Text("#\(item.id) \(item.target_chat.prefix(6))")
                                        .font(.system(size: 11, weight: selected ? .semibold : .regular))
                                }
                                .padding(.horizontal, 8)
                                .padding(.vertical, 4)
                                .background(
                                    selected ? Color.green.opacity(0.22) : Color.white.opacity(0.07),
                                    in: RoundedRectangle(cornerRadius: 7)
                                )
                                .overlay(
                                    RoundedRectangle(cornerRadius: 7)
                                        .stroke(selected ? Color.green.opacity(0.8) : Color.clear, lineWidth: 1)
                                )
                            }
                            .buttonStyle(.plain)
                        }
                    }
                }
            }
        }
    }

    private var mainCard: some View {
        VStack(alignment: .leading, spacing: 7) {
            if let item = model.focusedItem {
                HStack(spacing: 6) {
                    Text(item.status == "awaiting_second_confirm" ? "⚠️ 待二次确认" : item.tier)
                        .font(.system(size: 10, weight: .bold))
                        .padding(.horizontal, 6)
                        .padding(.vertical, 2)
                        .background(
                            item.status == "awaiting_second_confirm" ? Color.orange.opacity(0.28) :
                            (item.tier == "L2" ? Color.red.opacity(0.25) : Color.blue.opacity(0.25)),
                            in: Capsule()
                        )
                        .foregroundStyle(
                            item.status == "awaiting_second_confirm" ? .orange :
                            (item.tier == "L2" ? .red : .cyan)
                        )
                    Text("#\(item.id) · \(item.target_chat)")
                        .font(.system(size: 13, weight: .semibold))
                        .lineLimit(1)
                    Spacer()
                    Text("r\(item.revision) · \(item.action_type == "wechat_reply" ? "微信" : (item.action_type == "t3_task" ? "T3" : "仅看"))")
                        .font(.system(size: 10, design: .monospaced))
                        .foregroundStyle(.secondary)
                }

                if item.action_type == "t3_task" {
                    HStack(spacing: 6) {
                        Text("目标项目:")
                            .font(.system(size: 10))
                            .foregroundStyle(item.project == "general" ? .orange : .secondary)
                        Menu {
                            ForEach(KNOWN_PROJECTS, id: \.self) { proj in
                                Button(proj) {
                                    model.setProject(for: item, project: proj)
                                }
                            }
                        } label: {
                            Text(item.project == "general" ? "⚠️ 请选择项目" : item.project)
                                .font(.system(size: 10.5, weight: .semibold))
                        }
                        .menuStyle(.borderlessButton)
                        .fixedSize()
                        Spacer()
                    }
                }

                Text(item.summary)
                    .font(.system(size: 12))
                    .foregroundStyle(.secondary)
                    .lineLimit(2)

                Text(item.action_type == "t3_task" ? "派单指令（修改后自动升版本并重新预览）：" : "拟发内容（修改后自动升版本并重新预览）：")
                    .font(.system(size: 10))
                    .foregroundStyle(.secondary)

                TextEditor(text: $model.draftText)
                    .font(.system(size: 12.5))
                    .scrollContentBackground(.hidden)
                    .padding(6)
                    .frame(height: 104)
                    .background(Color.black.opacity(0.28), in: RoundedRectangle(cornerRadius: 8))
                    .overlay(
                        RoundedRectangle(cornerRadius: 8)
                            .stroke(Color.white.opacity(0.12), lineWidth: 1)
                    )
            } else {
                VStack(spacing: 8) {
                    Image(systemName: "checkmark.seal.fill")
                        .font(.system(size: 28))
                        .foregroundStyle(.green.opacity(0.85))
                    Text("当前无待拍板事项")
                        .font(.system(size: 13, weight: .semibold))
                    Text("按「晨间L2」同步消息，或从手机分享全天智记")
                        .font(.system(size: 11))
                        .foregroundStyle(.secondary)
                }
                .frame(maxWidth: .infinity, minHeight: 165)
            }
        }
        .padding(11)
        .background(Color.white.opacity(0.06), in: RoundedRectangle(cornerRadius: 12))
        .overlay(
            RoundedRectangle(cornerRadius: 12)
                .stroke(Color.white.opacity(0.10), lineWidth: 1)
        )
    }

    private var actionButtons: some View {
        let armed = model.focusedItem?.status == "awaiting_second_confirm"
        let hasItem = model.focusedItem != nil
        return HStack(spacing: 8) {
            Button {
                model.cancelFocused()
            } label: {
                VStack(spacing: 2) {
                    Text("✕ 跳过").font(.system(size: 12, weight: .semibold))
                    Text("⌃⌥⌫").font(.system(size: 9, design: .monospaced)).opacity(0.75)
                }
                .frame(maxWidth: .infinity)
                .padding(.vertical, 6)
            }
            .buttonStyle(.bordered)
            .tint(.red)
            .disabled(model.busy || !hasItem)

            Button {
                model.nextItem()
            } label: {
                VStack(spacing: 2) {
                    Text("→ 下一条").font(.system(size: 12, weight: .semibold))
                    Text("⌃⌥→").font(.system(size: 9, design: .monospaced)).opacity(0.75)
                }
                .frame(maxWidth: .infinity)
                .padding(.vertical, 6)
            }
            .buttonStyle(.bordered)
            .disabled(model.busy || !hasItem)

            Button {
                model.confirmFocused()
            } label: {
                VStack(spacing: 2) {
                    Text(armed ? "✓ 二次执行" : "✓ 预览确认").font(.system(size: 12, weight: .bold))
                    Text("⌃⌥↵").font(.system(size: 9, design: .monospaced)).opacity(0.85)
                }
                .frame(maxWidth: .infinity)
                .padding(.vertical, 6)
            }
            .buttonStyle(.borderedProminent)
            .tint(armed ? .orange : .green)
            .disabled(model.busy || !hasItem)
        }
    }

    private var recentJobsStrip: some View {
        let jobs = Array((model.snapshot?.recent_jobs ?? []).prefix(2))
        return Group {
            if !jobs.isEmpty {
                VStack(alignment: .leading, spacing: 4) {
                    ForEach(jobs) { j in
                        HStack(spacing: 6) {
                            Text(j.state == "done" ? "✓" : (j.state == "running" ? "⏳" : (j.state == "waiting_input" ? "⚠️" : "✗")))
                                .font(.system(size: 10))
                            Text("#\(j.decision_id) [\(j.project.isEmpty ? j.executor : j.project)] \(j.result_summary.isEmpty ? j.summary : j.result_summary)")
                                .font(.system(size: 10))
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                            Spacer()
                            if let url = URL(string: j.external_url), !j.external_url.isEmpty {
                                Button("打开") {
                                    NSWorkspace.shared.open(url)
                                }
                                .font(.system(size: 9.5))
                                .buttonStyle(.plain)
                                .foregroundStyle(.cyan)
                            }
                        }
                    }
                }
                .padding(.horizontal, 8)
                .padding(.vertical, 5)
                .background(Color.white.opacity(0.04), in: RoundedRectangle(cornerRadius: 8))
            }
        }
    }

    private var footerTools: some View {
        VStack(spacing: 6) {
            HStack(spacing: 6) {
                miniButton("晨间L2") { model.runRhythm("morning") }
                miniButton("午间L1") { model.runRhythm("noon") }
                miniButton("晚间复盘") { model.runRhythm("evening") }
                miniButton("查T3进度") { model.reconcileJobs() }
                Spacer()
                miniButton("测推送") { model.testPush() }
            }
            HStack(spacing: 6) {
                miniButton("同步记录") { model.syncRecords() }
                miniButton("白名单") {
                    model.openConfigFile("wechat-allowlist.txt", defaultContent: "# 每行一个允许代发的精确微信会话名\n文件传输助手\n")
                }
                miniButton("留底截图") { model.openAuditFolder() }
                Spacer()
                Text("RayNeoHub · HITL 审批闭环")
                    .font(.system(size: 9.5))
                    .foregroundStyle(.secondary.opacity(0.8))
            }
        }
    }

    private func miniButton(_ title: String, action: @escaping () -> Void) -> some View {
        Button(title, action: action)
            .font(.system(size: 10.5))
            .buttonStyle(.bordered)
            .controlSize(.small)
            .disabled(model.busy)
    }

    private var toastBar: some View {
        HStack(spacing: 6) {
            if model.busy {
                ProgressView().controlSize(.mini)
            }
            Text(model.toast)
                .font(.system(size: 10.5))
                .foregroundStyle(.secondary)
                .lineLimit(1)
                .truncationMode(.tail)
            Spacer()
            if let mode = model.snapshot?.llm_mode {
                Text(mode == "cloud" ? "云端LLM" : (mode == "lan_4090" ? "4090" : "规则"))
                    .font(.system(size: 9.5, design: .monospaced))
                    .foregroundStyle(.secondary.opacity(0.8))
            }
        }
    }
}

final class HotKeyManager {
    static let shared = HotKeyManager()
    private var refs: [EventHotKeyRef?] = []
    private var handler: EventHandlerRef?
    var onAction: ((UInt32) -> Void)?

    func registerAll() {
        var eventSpec = EventTypeSpec(eventClass: OSType(kEventClassKeyboard), eventKind: UInt32(kEventHotKeyPressed))
        let callback: EventHandlerUPP = { _, event, _ -> OSStatus in
            var hkID = EventHotKeyID()
            let err = GetEventParameter(
                event,
                EventParamName(kEventParamDirectObject),
                EventParamType(typeEventHotKeyID),
                nil,
                MemoryLayout<EventHotKeyID>.size,
                nil,
                &hkID
            )
            if err == noErr {
                DispatchQueue.main.async {
                    HotKeyManager.shared.onAction?(hkID.id)
                }
            }
            return noErr
        }
        InstallEventHandler(GetApplicationEventTarget(), callback, 1, &eventSpec, nil, &handler)

        let mods = UInt32(controlKey | optionKey)
        register(id: 1, keyCode: UInt32(kVK_RightArrow), modifiers: mods) // ⌃⌥→ Next
        register(id: 2, keyCode: UInt32(kVK_Return), modifiers: mods)     // ⌃⌥↵ Confirm
        register(id: 3, keyCode: UInt32(kVK_Delete), modifiers: mods)     // ⌃⌥⌫ Cancel
        register(id: 4, keyCode: UInt32(kVK_Space), modifiers: mods)      // ⌃⌥Space Toggle board
    }

    private func register(id: UInt32, keyCode: UInt32, modifiers: UInt32) {
        var ref: EventHotKeyRef?
        let sig: OSType = 0x524E4842 // 'RNHB'
        let hkID = EventHotKeyID(signature: sig, id: id)
        if RegisterEventHotKey(keyCode, modifiers, hkID, GetApplicationEventTarget(), 0, &ref) == noErr {
            refs.append(ref)
        }
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    private var statusItem: NSStatusItem!
    private var panel: NSPanel!
    private let model = HubModel()

    func applicationDidFinishLaunching(_ notification: Notification) {
        NSApp.setActivationPolicy(.regular)
        setupMenuBar()
        setupFloatingPanel()
        setupHotKeys()

        model.onBadgeUpdated = { [weak self] count, healthy in
            let dot = healthy ? "●" : "○"
            let label = count > 0 ? " \(dot) \(count)" : " \(dot)"
            self?.statusItem.button?.title = label
        }
        model.onPinChanged = { [weak self] pinned in
            self?.panel.level = pinned ? .floating : .normal
        }

        model.ensureStackRunning()
        model.startAutoRefresh()
        showPanel(activate: true)
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        showPanel(activate: true)
        return true
    }

    private func setupMenuBar() {
        statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        if let btn = statusItem.button {
            btn.image = NSImage(systemSymbolName: "eyeglasses", accessibilityDescription: "RayNeo Hub")
            btn.imagePosition = .imageLeading
            btn.title = " ○"
            btn.target = self
            btn.action = #selector(statusBarClicked(_:))
            btn.sendAction(on: [.leftMouseUp, .rightMouseUp])
        }
    }

    private func setupFloatingPanel() {
        let view = FloatingBoardView(model: model, onHide: { [weak self] in
            self?.panel.orderOut(nil)
        })
        let hosting = NSHostingController(rootView: view)
        let p = NSPanel(
            contentRect: NSRect(x: 0, y: 0, width: 382, height: 548),
            styleMask: [.titled, .closable, .fullSizeContentView, .utilityWindow],
            backing: .buffered,
            defer: false
        )
        p.contentViewController = hosting
        p.titleVisibility = .hidden
        p.titlebarAppearsTransparent = true
        p.isOpaque = false
        p.backgroundColor = .clear
        p.isMovableByWindowBackground = true
        p.level = .floating
        p.collectionBehavior = [.canJoinAllSpaces, .fullScreenAuxiliary]
        p.isReleasedWhenClosed = false
        p.setFrameAutosaveName("RayNeoHubFloatingBoard")
        if !p.setFrameUsingName("RayNeoHubFloatingBoard"), let screen = NSScreen.main?.visibleFrame {
            let x = screen.maxX - 402
            let y = screen.maxY - 568
            p.setFrameOrigin(NSPoint(x: x, y: y))
        }
        panel = p
    }

    private func setupHotKeys() {
        HotKeyManager.shared.onAction = { [weak self] id in
            guard let self else { return }
            switch id {
            case 1: self.model.nextItem()
            case 2: self.model.confirmFocused()
            case 3: self.model.cancelFocused()
            case 4: self.togglePanel()
            default: break
            }
        }
        HotKeyManager.shared.registerAll()
    }

    @objc private func statusBarClicked(_ sender: NSStatusBarButton) {
        if NSApp.currentEvent?.type == .rightMouseUp {
            let menu = NSMenu()
            menu.addItem(NSMenuItem(title: panel.isVisible ? "收起悬浮看板 (⌃⌥Space)" : "打开悬浮看板 (⌃⌥Space)", action: #selector(togglePanelObjc), keyEquivalent: ""))
            menu.addItem(NSMenuItem(title: "同步晨间 L2", action: #selector(syncMorning), keyEquivalent: ""))
            menu.addItem(NSMenuItem(title: "刷新 T3 回调进度", action: #selector(reconcileJobsObjc), keyEquivalent: ""))
            menu.addItem(.separator())
            menu.addItem(NSMenuItem(title: "退出 RayNeoHubBar", action: #selector(quitApp), keyEquivalent: "q"))
            statusItem.menu = menu
            statusItem.button?.performClick(nil)
            statusItem.menu = nil
        } else {
            togglePanel()
        }
    }

    @objc private func togglePanelObjc() { togglePanel() }
    @objc private func syncMorning() { model.runRhythm("morning") }
    @objc private func reconcileJobsObjc() { model.reconcileJobs() }
    @objc private func quitApp() { NSApp.terminate(nil) }

    private func togglePanel() {
        if panel.isVisible {
            panel.orderOut(nil)
        } else {
            showPanel(activate: true)
        }
    }

    private func showPanel(activate: Bool) {
        model.refresh(silent: true)
        panel.makeKeyAndOrderFront(nil)
        if activate {
            NSApp.activate(ignoringOtherApps: true)
        }
    }
}

let app = NSApplication.shared
let delegate = AppDelegate()
app.delegate = delegate
app.run()
