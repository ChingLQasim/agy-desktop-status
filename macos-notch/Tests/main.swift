import AppKit
import Foundation

func mockBackend(at directory: URL, snapshot: [String: Any], requestLog: URL? = nil) throws -> String {
    let path = directory.appendingPathComponent(UUID().uuidString)
    let json = String(data: try JSONSerialization.data(withJSONObject: snapshot), encoding: .utf8)!
    let quoted = json.replacingOccurrences(of: "'", with: "'\\''")
    let logRequest = requestLog.map { "printf '%s\\n' \"$line\" >> '\($0.path.replacingOccurrences(of: "'", with: "'\\''"))'" } ?? ":"
    let script = """
    #!/bin/sh
    if [ "$1" = "status-brief" ]; then
      printf '%s\\n' '\(quoted)'
      exit 0
    fi
    while IFS= read -r line; do
      \(logRequest)
      printf '%s\\n' '\(quoted)'
    done
    """
    try script.write(to: path, atomically: true, encoding: .utf8)
    try FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: path.path)
    return path.path
}

MainActor.assumeIsolated {
    let tmp = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    try! FileManager.default.createDirectory(at: tmp, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: tmp) }

    for terminal in ["idle", "error"] {
        let parsed = NotchStore.parseStateAndSpeed(from: [
            "live": ["active": true],
            "session": ["state": terminal, "label": "已取消", "code": "user_cancelled"]
        ])
        assert(!parsed.isActive)
        assert(parsed.state == (terminal == "idle" ? .idle : .error))
    }
    assert(NotchStore.formatQuota(["windows": [["pool": "gemini", "window": "5h", "remainingPct": 82.0]]]) == "gemini 5h 82%")

    let log = tmp.appendingPathComponent("custom-transcript.jsonl")
    try! """
    {"type":"USER_INPUT","content":"custom title"}
    {"type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","arguments":{"CommandLine":"echo hello"}}]}

    """.write(to: log, atomically: true, encoding: .utf8)
    let tail = NotchStore.parseTranscriptTail(path: log.path)
    assert(tail.title == "custom title" && tail.command == "$ echo hello")

    let utf8BoundaryLog = tmp.appendingPathComponent("utf8-boundary.jsonl")
    let padding = String(repeating: "中", count: 12000)
    try! """
    {"type":"USER_INPUT","content":"边界标题"}
    {"type":"PLANNER_RESPONSE","content":"\(padding)"}
    {"type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","arguments":{"CommandLine":"git status"}}]}

    """.write(to: utf8BoundaryLog, atomically: true, encoding: .utf8)
    let boundaryTail = NotchStore.parseTranscriptTail(path: utf8BoundaryLog.path)
    assert(boundaryTail.title == "边界标题" && boundaryTail.command == "$ git status")
    // Appending keeps the title and refreshes the command, including on cache hits.
    let appendHandle = try! FileHandle(forWritingTo: utf8BoundaryLog)
    try! appendHandle.seekToEnd()
    try! appendHandle.write(contentsOf: Data("{\"type\":\"PLANNER_RESPONSE\",\"tool_calls\":[{\"name\":\"run_command\",\"arguments\":{\"CommandLine\":\"echo updated\"}}]}\n".utf8))
    try! appendHandle.close()
    for _ in 0..<2 {
        let updated = NotchStore.parseTranscriptTail(path: utf8BoundaryLog.path)
        assert(updated.title == "边界标题" && updated.command == "$ echo updated")
    }
    // An in-place rewrite may grow too; growth must not preserve a stale title.
    let rewriteHandle = try! FileHandle(forWritingTo: utf8BoundaryLog)
    let rewritten = "{\"type\":\"USER_INPUT\",\"content\":\"改写标题\"}\n" + String(repeating: " ", count: 40000)
    try! rewriteHandle.write(contentsOf: Data(rewritten.utf8))
    try! rewriteHandle.truncate(atOffset: UInt64(rewritten.utf8.count))
    try! rewriteHandle.close()
    assert(NotchStore.parseTranscriptTail(path: utf8BoundaryLog.path).title == "改写标题")
    try! "{\"type\":\"USER_INPUT\",\"content\":\"替换\"}\n".write(to: utf8BoundaryLog, atomically: true, encoding: .utf8)
    assert(NotchStore.parseTranscriptTail(path: utf8BoundaryLog.path).title == "替换")
    let truncateHandle = try! FileHandle(forWritingTo: utf8BoundaryLog)
    try! truncateHandle.truncate(atOffset: 0)
    try! truncateHandle.close()
    assert(NotchStore.parseTranscriptTail(path: utf8BoundaryLog.path).title.isEmpty)

    let badPath = try! mockBackend(at: tmp, snapshot: ["error": "telemetry unavailable"])
    let badClient = BackendLinesClient(backendPath: badPath, dataDir: tmp.path)
    if case .success = badClient.request(conversationId: "auto") {
        assertionFailure("expected bad backend request to fail")
    }
    if case .backingOff = badClient.request(conversationId: "auto") {
        // Error responses must back off just like timeouts and broken pipes.
    } else {
        assertionFailure("expected .backingOff after error response")
    }
    assert(NotchStore.fetchSnapshot(client: badClient, backendPath: badPath, previouslyActiveIds: []) == nil)
    badClient.close()

    // Hung backend must time out and close() must return immediately without deadlocking.
    let hungPath = tmp.appendingPathComponent("hung-backend")
    try! """
    #!/bin/sh
    sleep 30
    """.write(to: hungPath, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: hungPath.path)
    let hungClient = BackendLinesClient(backendPath: hungPath.path, dataDir: tmp.path)
    let t0 = Date()
    if case .success = hungClient.request(conversationId: "auto", timeout: 0.25) {
        assertionFailure("expected hung backend request to time out")
    }
    assert(Date().timeIntervalSince(t0) < 1.5)
    // Immediate retry while backing off must return .backingOff without spawning a new process.
    if case .backingOff = hungClient.request(conversationId: "auto", timeout: 0.25) {
        // expected
    } else {
        assertionFailure("expected .backingOff after timeout failure")
    }
    hungClient.close()

    // close() while a request is blocked in flight must unblock immediately.
    let cancelClient = BackendLinesClient(backendPath: hungPath.path, dataDir: tmp.path)
    let cancelGroup = DispatchGroup()
    cancelGroup.enter()
    let cancelStart = Date()
    DispatchQueue.global().async {
        _ = cancelClient.request(conversationId: "auto", timeout: 5.0)
        cancelGroup.leave()
    }
    Thread.sleep(forTimeInterval: 0.08)
    let closeStart = Date()
    cancelClient.close()
    assert(Date().timeIntervalSince(closeStart) < 0.5)
    assert(cancelGroup.wait(timeout: .now() + 1.5) == .success)
    assert(Date().timeIntervalSince(cancelStart) < 1.5)

    // A client launched on the fetch queue must also close on the main thread
    // without waiting on Foundation's launching run loop.
    let closePath = try! mockBackend(at: tmp, snapshot: ["found": true])
    for _ in 0..<12 {
        let client = BackendLinesClient(backendPath: closePath, dataDir: tmp.path)
        let ready = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            _ = client.request(conversationId: "auto")
            ready.signal()
        }
        assert(ready.wait(timeout: .now() + 2) == .success)
        let start = Date()
        client.close()
        assert(Date().timeIntervalSince(start) < 0.5)
    }

    let failedPath = try! mockBackend(at: tmp, snapshot: [
        "found": true, "conversationId": "task", "transcriptPath": log.path,
        "session": ["state": "error", "label": "执行异常", "code": "terminated_error"],
        "config": ["lowSpeedWarnTokS": 80.0]
    ])
    let failedClient = BackendLinesClient(backendPath: failedPath, dataDir: tmp.path)
    let failed = NotchStore.fetchSnapshot(client: failedClient, backendPath: failedPath, previouslyActiveIds: [])!
    assert(failed.recentTasks[0].stateLabel == "执行异常")
    assert(failed.recentTasks[0].code == "terminated_error")
    assert(failed.title == "custom title" && failed.lowSpeedThreshold == 80)
    failedClient.close()

    // One primary + eight probes must count all nine tasks, while rendering four.
    let multiRequestLog = tmp.appendingPathComponent("multi-requests.jsonl")
    let multiRecent: [[String: Any]] = (0..<9).map {
        ["conversationId": "candidate-\($0)", "lastEvent": "PreInvocation", "terminalEnv": ["TERM_PROGRAM": "iTerm.app"]]
    }
    let multiPath = try! mockBackend(at: tmp, snapshot: [
        "found": true, "conversationId": "primary",
        "session": ["state": "running", "label": "生成中", "code": "streaming"],
        "terminalEnv": ["TERM_PROGRAM": "ghostty"],
        "recentConversations": multiRecent
    ], requestLog: multiRequestLog)
    let multiClient = BackendLinesClient(backendPath: multiPath, dataDir: tmp.path)
    let multi = NotchStore.fetchSnapshot(client: multiClient, backendPath: multiPath, previouslyActiveIds: [])!
    assert(multi.activeCount == 9 && multi.activeCountTruncated)
    assert(multi.activeTasks.count == 4 && multi.recentTasks.count == 4)
    assert(multi.activeTasks[0].terminalEnvironment["TERM_PROGRAM"] == "ghostty")
    assert(multi.activeTasks[1].terminalEnvironment["TERM_PROGRAM"] == "iTerm.app")
    let multiRequests = try! String(contentsOf: multiRequestLog, encoding: .utf8).split(separator: "\n")
    assert(multiRequests.count == 9)
    for (index, line) in multiRequests.enumerated() {
        let request = try! JSONSerialization.jsonObject(with: Data(line.utf8)) as! [String: Any]
        assert(request["includeShared"] as? Bool == (index == 0))
    }
    multiClient.close()

    // File events and timer callbacks share the hidden refresh limit;
    // manual refresh and showing the notch must still query immediately.
    let defaults = UserDefaults.standard
    let hiddenKey = "agy.notch.isHiddenByUser"
    let previousHidden = defaults.object(forKey: hiddenKey)
    defer {
        if let previousHidden { defaults.set(previousHidden, forKey: hiddenKey) }
        else { defaults.removeObject(forKey: hiddenKey) }
    }
    defaults.set(true, forKey: hiddenKey)
    let requestLog = tmp.appendingPathComponent("requests.jsonl")
    let refreshBackend = try! mockBackend(at: tmp, snapshot: ["found": true], requestLog: requestLog)
    let refreshingStore = NotchStore(backendPath: refreshBackend, dataDir: tmp.appendingPathComponent("data").path)
    func requestCount() -> Int {
        ((try? String(contentsOf: requestLog, encoding: .utf8)) ?? "").split(separator: "\n").count
    }
    func pumpUntil(_ condition: () -> Bool) {
        let deadline = Date().addingTimeInterval(3)
        while !condition() && Date() < deadline {
            RunLoop.main.run(until: Date().addingTimeInterval(0.01))
        }
        assert(condition())
    }
    pumpUntil { refreshingStore.snapshot.found }
    for _ in 0..<20 { refreshingStore.refreshNow(force: false) }
    RunLoop.main.run(until: Date().addingTimeInterval(0.1))
    assert(requestCount() == 1)
    refreshingStore.refreshNow(force: true)
    pumpUntil { requestCount() == 2 }
    RunLoop.main.run(until: Date().addingTimeInterval(0.1))
    refreshingStore.isHiddenByUser = false
    pumpUntil { requestCount() == 3 }
    RunLoop.main.run(until: Date().addingTimeInterval(0.1))
    refreshingStore.shutdown()

    let store = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    var task = ActiveTaskItem(id: "task", title: "test", commandText: "", modelName: "model-b",
                              workspaceName: "", state: .running, stateLabel: "生成中",
                              tokPerSec: nil, contextPct: nil, code: "streaming")
    @MainActor func applyTask() {
        var next = NotchSnapshot()
        next.conversationId = task.id
        next.activeTasks = task.isRunning ? [task] : []
        next.recentTasks = [task]
        next.isActive = task.isRunning
        store.applyFetchedSnapshot(next)
    }
    applyTask()
    task.state = .waiting; task.stateLabel = "输出停滞"; task.code = "stalled"
    applyTask()
    assert(store.activePeek?.statusText == "输出停滞")
    store.activePeek = nil
    task.state = .idle; task.stateLabel = "已取消"; task.code = "user_cancelled"; task.isRunning = false
    applyTask()
    assert(store.activePeek == nil)
    task.state = .running; task.isRunning = true; task.code = "streaming"
    applyTask()
    task.state = .idle; task.isRunning = false; task.code = "idle"
    applyTask()
    assert(store.activePeek?.statusText == "✓ 已完成")
    store.shutdown()

    // Selecting a completed/failed task in recentTasks must persist even while another task is running.
    let selStore = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    let runningTask = ActiveTaskItem(id: "run-1", title: "running", commandText: "", modelName: "m", workspaceName: "w1", state: .running, stateLabel: "生成中", tokPerSec: 60, contextPct: 20, isRunning: true, code: "streaming")
    let doneTask = ActiveTaskItem(id: "done-1", title: "done", commandText: "", modelName: "m", workspaceName: "w2", state: .idle, stateLabel: "已完成", tokPerSec: nil, contextPct: 10, isRunning: false, code: "idle")
    var selSnap = NotchSnapshot()
    selSnap.conversationId = runningTask.id
    selSnap.activeTasks = [runningTask]
    selSnap.recentTasks = [runningTask, doneTask]
    selSnap.activeCount = 1
    selSnap.isActive = true
    selStore.applyFetchedSnapshot(selSnap)
    selStore.selectTask(doneTask)
    assert(selStore.displayedTask?.id == "done-1")
    selStore.applyFetchedSnapshot(selSnap)
    assert(selStore.displayedTask?.id == "done-1")

    // Starting a brand-new active task must override a stale manual idle selection.
    let secondRunningTask = ActiveTaskItem(id: "run-2", title: "running-2", commandText: "", modelName: "m", workspaceName: "w3", state: .running, stateLabel: "生成中", tokPerSec: 70, contextPct: 25, isRunning: true, code: "streaming")
    var newActiveSnap = NotchSnapshot()
    newActiveSnap.conversationId = secondRunningTask.id
    newActiveSnap.activeTasks = [secondRunningTask, runningTask]
    newActiveSnap.recentTasks = [secondRunningTask, runningTask, doneTask]
    newActiveSnap.activeCount = 2
    newActiveSnap.isActive = true
    selStore.applyFetchedSnapshot(newActiveSnap)
    assert(selStore.displayedTask?.id == "run-2")

    // When the currently selected running task finishes while another task is still running,
    // selection must auto-switch to the remaining running task.
    var finishedSecondTask = secondRunningTask
    finishedSecondTask.state = .idle
    finishedSecondTask.stateLabel = "已完成"
    finishedSecondTask.isRunning = false
    finishedSecondTask.code = "idle"
    var switchToRemainingSnap = NotchSnapshot()
    switchToRemainingSnap.conversationId = runningTask.id
    switchToRemainingSnap.activeTasks = [runningTask]
    switchToRemainingSnap.recentTasks = [runningTask, finishedSecondTask, doneTask]
    switchToRemainingSnap.activeCount = 1
    switchToRemainingSnap.isActive = true
    selStore.applyFetchedSnapshot(switchToRemainingSnap)
    assert(selStore.displayedTask?.id == "run-1")

    // When all tasks are idle (auto-selected) and a task later starts running, it must auto-switch to the running task.
    let idleStore = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    var allIdleSnap = NotchSnapshot()
    allIdleSnap.conversationId = doneTask.id
    allIdleSnap.activeTasks = []
    allIdleSnap.recentTasks = [doneTask]
    allIdleSnap.isActive = false
    idleStore.applyFetchedSnapshot(allIdleSnap)
    assert(idleStore.displayedTask?.id == "done-1")
    idleStore.applyFetchedSnapshot(selSnap)
    assert(idleStore.displayedTask?.id == "run-1")
    idleStore.shutdown()
    // Temporary hide must not persist isHiddenByUser.
    selStore.isTemporarilyHidden = true
    assert(selStore.isHidden && !selStore.isHiddenByUser)
    selStore.isTemporarilyHidden = false
    assert(!selStore.isHidden)
    // Badge formatting for truncated counts.
    selSnap.activeCount = 5
    selSnap.activeCountTruncated = true
    assert(selSnap.activeCountBadge == "5+")
    selSnap.activeCountTruncated = false
    assert(selSnap.activeCountBadge == "5")
    selStore.shutdown()

    let screenFrame = CGRect(x: 0, y: 0, width: 1512, height: 982)
    var occupancy = OccupancyState()
    assert(!occupancy.update(0, immediate: true))
    assert(occupancy.update(44, immediate: false) && occupancy.offset == 0)
    assert(!occupancy.update(0, immediate: false) && occupancy.offset == 0) // Transient occupant.
    assert(occupancy.update(44, immediate: false))
    assert(!occupancy.update(44, immediate: false) && occupancy.offset == 44)
    assert(occupancy.update(0, immediate: false) && occupancy.offset == 44)
    assert(!occupancy.update(0, immediate: false) && occupancy.offset == 0)
    // Fullscreen app toolbar / menu bar strip spanning the screen must not trigger notch avoidance.
    assert(NotchPanelController.occupiedBottomOffset(
        for: CGRect(x: 0, y: 0, width: 1512, height: 38),
        screenFrame: screenFrame,
        screenTopCG: 0,
        notchWidth: 180
    ) == nil)
    // A real third-party notch app centered over the notch should still trigger avoidance.
    assert(NotchPanelController.occupiedBottomOffset(
        for: CGRect(x: 576, y: 0, width: 360, height: 38),
        screenFrame: screenFrame,
        screenTopCG: 0,
        notchWidth: 180
    ) == 44)
    let ghostty = NotchStore.resolveCliTerminalTarget(env: ["__CFBundleIdentifier": "com.mitchellh.ghostty", "TERM_PROGRAM": "ghostty"])
    assert(ghostty.bundleId == "com.mitchellh.ghostty" && ghostty.appName == "Ghostty")
    let iterm = NotchStore.resolveCliTerminalTarget(env: ["TERM_PROGRAM": "iTerm.app"])
    assert(iterm.bundleId == "com.googlecode.iterm2" && iterm.appName == "iTerm2")
    let integrated = NotchStore.resolveCliTerminalTarget(env: ["TERM_PROGRAM": "vscode", "__CFBundleIdentifier": "com.apple.Terminal"])
    assert(integrated.bundleId == "com.microsoft.VSCode")
    let unknown = NotchStore.resolveCliTerminalTarget(env: [:])
    assert(unknown.bundleId == nil && unknown.appName == nil)
    assert(NotchPaths.dataRoot(for: "/tmp/custom-cli/plugin_data/agy-desktop-status") == "/tmp/custom-cli")
    assert(NotchPaths.dataRoot(for: "/tmp/arbitrary-data") == nil)
    assert(NotchPaths.peerDataDir(for: "/Users/test/.gemini/antigravity/plugin_data/agy-desktop-status") == "/Users/test/.gemini/antigravity-cli/plugin_data/agy-desktop-status")
    assert(NotchPaths.peerDataDir(for: "/Users/test/.gemini/antigravity-cli/plugin_data/agy-desktop-status") == "/Users/test/.gemini/antigravity/plugin_data/agy-desktop-status")
    assert(NotchPaths.peerDataDir(for: "/tmp/custom-cli/plugin_data/agy-desktop-status") == nil)
    let cliStore = NotchStore(backendPath: "/nonexistent", dataDir: "/tmp/custom-cli/plugin_data/agy-desktop-status", demoMode: true, isCLI: true)
    assert(cliStore.isCLI)
    var firstTerminalTask = runningTask
    firstTerminalTask.terminalEnvironment = ["TERM_PROGRAM": "ghostty"]
    var secondTerminalTask = doneTask
    secondTerminalTask.terminalEnvironment = ["TERM_PROGRAM": "iTerm.app"]
    var terminals = NotchSnapshot()
    terminals.activeTasks = [firstTerminalTask]
    terminals.recentTasks = [firstTerminalTask, secondTerminalTask]
    cliStore.applyFetchedSnapshot(terminals)
    cliStore.selectTask(firstTerminalTask)
    assert(NotchStore.resolveCliTerminalTarget(env: cliStore.displayedTask!.terminalEnvironment).appName == "Ghostty")
    cliStore.selectTask(secondTerminalTask)
    assert(NotchStore.resolveCliTerminalTarget(env: cliStore.displayedTask!.terminalEnvironment).appName == "iTerm2")
    cliStore.shutdown()

    // Multi-task waiting_approval regressions: priority ordering, aggregated peek, and transition from other waiting state.
    let approvalStore = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    let runA = ActiveTaskItem(id: "run-a", title: "running A", commandText: "", modelName: "m", workspaceName: "standard", state: .running, stateLabel: "生成中", tokPerSec: 55, contextPct: 30, isRunning: true, code: "streaming")
    let slowB = ActiveTaskItem(id: "slow-b", title: "slow B", commandText: "", modelName: "m", workspaceName: "standard", state: .waiting, stateLabel: "首字等待", tokPerSec: nil, contextPct: 40, isRunning: true, code: "first_token_wait")
    let runC = ActiveTaskItem(id: "run-c", title: "running C", commandText: "", modelName: "m", workspaceName: "standard", state: .running, stateLabel: "生成中", tokPerSec: 60, contextPct: 20, isRunning: true, code: "streaming")
    var initSnap = NotchSnapshot()
    initSnap.conversationId = runA.id
    initSnap.activeTasks = [runA, slowB, runC]
    initSnap.recentTasks = [runA, slowB, runC]
    initSnap.activeCount = 3
    initSnap.isActive = true
    approvalStore.applyFetchedSnapshot(initSnap)
    assert(approvalStore.displayedTask?.id == "run-a")

    // Both slowB (already .waiting via first_token_wait) and runC enter waiting_approval simultaneously.
    var waitB = slowB; waitB.state = .waiting; waitB.stateLabel = "等待确认"; waitB.code = "waiting_approval"
    var waitC = runC; waitC.state = .waiting; waitC.stateLabel = "等待确认"; waitC.code = "waiting_approval"
    var multiWaitSnap = NotchSnapshot()
    multiWaitSnap.conversationId = runA.id
    multiWaitSnap.activeTasks = [waitB, waitC, runA]
    multiWaitSnap.recentTasks = [waitB, waitC, runA]
    multiWaitSnap.activeCount = 3
    multiWaitSnap.waitingApprovalCount = 2
    multiWaitSnap.isActive = true
    approvalStore.applyFetchedSnapshot(multiWaitSnap)
    assert(approvalStore.activePeek?.statusText == "2 个任务等待确认")
    assert(approvalStore.displayedTask?.id == "slow-b")

    // Single task transitioning from first_token_wait -> waiting_approval must still trigger a peek.
    approvalStore.activePeek = nil
    var runASlow = runA; runASlow.state = .waiting; runASlow.stateLabel = "首字等待"; runASlow.code = "first_token_wait"
    var step1Snap = multiWaitSnap
    step1Snap.activeTasks = [waitB, runASlow]
    step1Snap.recentTasks = [waitB, runASlow]
    step1Snap.activeCount = 2
    step1Snap.waitingApprovalCount = 1
    approvalStore.applyFetchedSnapshot(step1Snap)
    approvalStore.activePeek = nil
    var runAApproval = runASlow; runAApproval.stateLabel = "等待确认"; runAApproval.code = "waiting_approval"
    var step2Snap = step1Snap
    step2Snap.activeTasks = [waitB, runAApproval]
    step2Snap.recentTasks = [waitB, runAApproval]
    step2Snap.waitingApprovalCount = 2
    approvalStore.applyFetchedSnapshot(step2Snap)
    assert(approvalStore.activePeek?.statusText == "等待确认")
    approvalStore.shutdown()

    // Fallback primary task absent from recentTasks must carry next.code into peek transitions.
    let fallbackStore = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    var fallbackInit = NotchSnapshot()
    fallbackInit.conversationId = "fallback-1"
    fallbackInit.title = "Fallback Task"
    fallbackInit.state = .running
    fallbackInit.stateLabel = "生成中"
    fallbackInit.code = "streaming"
    fallbackInit.isActive = true
    fallbackStore.applyFetchedSnapshot(fallbackInit)
    var fallbackWait = fallbackInit
    fallbackWait.state = .waiting
    fallbackWait.stateLabel = "等待确认"
    fallbackWait.code = "waiting_approval"
    fallbackStore.applyFetchedSnapshot(fallbackWait)
    assert(fallbackStore.activePeek?.statusText == "等待确认")
    fallbackStore.shutdown()

    // Tool call formatting: real transcript.jsonl "args" (JSON-encoded strings) and legacy "arguments".
    assert(NotchStore.formatToolCall([
        "name": "run_command",
        "args": ["CommandLine": "\"git status\"", "toolSummary": "\"Check git status\""]
    ]) == "$ git status")
    assert(NotchStore.formatToolCall([
        "name": "read_file",
        "args": ["Path": "\"/tmp/example/telemetry.zig\""]
    ]) == "read_file telemetry.zig")
    assert(NotchStore.formatToolCall([
        "name": "run_command",
        "arguments": ["CommandLine": "ls -la"]
    ]) == "$ ls -la")
    assert(NotchStore.formatToolCall([
        "name": "invoke_subagent",
        "args": ["Role": "\"Codebase Researcher\"", "TypeName": "\"research\""]
    ]) == "subagent · Codebase Researcher")
    assert(NotchStore.formatToolCall([
        "name": "custom_tool",
        "args": ["toolSummary": "\"Sync remote state\""]
    ]) == "custom_tool · Sync remote state")

    // Live vs historical average speed distinction.
    let liveParsed = NotchStore.parseStateAndSpeed(from: [
        "live": ["active": true, "estTokPerSec": 88.5],
        "session": ["state": "running", "label": "生成中", "code": "streaming"]
    ])
    assert(liveParsed.isLiveSpeed && liveParsed.tokPerSec == 88.5)
    let idleParsed = NotchStore.parseStateAndSpeed(from: [
        "live": ["active": false],
        "lastAvgSpeed": 121.8,
        "session": ["state": "idle", "label": "就绪", "code": "idle"]
    ])
    assert(!idleParsed.isLiveSpeed && idleParsed.tokPerSec == 121.8)
    let waitParsed = NotchStore.parseStateAndSpeed(from: [
        "live": ["active": false],
        "lastAvgSpeed": 95.0,
        "session": ["state": "waiting", "label": "等待确认", "code": "waiting_approval"]
    ])
    assert(!waitParsed.isLiveSpeed && waitParsed.tokPerSec == 95.0)

    // Summary title preference and subagent labeling.
    assert(NotchStore.resolveTaskTitle(
        summaryTitle: "Official Title",
        transcriptTitle: "Raw prompt text",
        workspace: "standard",
        isSubagent: false,
        agentName: "",
        fallback: "12345678"
    ) == "Official Title")
    assert(NotchStore.resolveTaskTitle(
        summaryTitle: "",
        transcriptTitle: "",
        workspace: "standard",
        isSubagent: true,
        agentName: "research",
        fallback: "82388d60"
    ) == "[子代理:research] 82388d60")
    assert(NotchStore.resolveTaskTitle(
        summaryTitle: "Check logs",
        transcriptTitle: "",
        workspace: "standard",
        isSubagent: true,
        agentName: "",
        fallback: "82388d60"
    ) == "[子代理] Check logs")

    // Peek auto-dismiss pause/resume sanity.
    let peekStore = NotchStore(backendPath: "/nonexistent", dataDir: tmp.path, demoMode: true)
    peekStore.triggerPeek(NotchPeekEvent(state: .waiting, title: "ws", statusText: "等待确认", iconName: "hand.raised.fill"))
    assert(peekStore.activePeek != nil)
    peekStore.pausePeekAutoDismiss()
    peekStore.resumePeekAutoDismiss(delay: 0.05)
    let peekDeadline = Date().addingTimeInterval(0.5)
    while peekStore.activePeek != nil && Date() < peekDeadline {
        RunLoop.main.run(until: Date().addingTimeInterval(0.01))
    }
    assert(peekStore.activePeek == nil)
    peekStore.shutdown()

    // Historical idle session (>180s old) must be probed once for contextPct, cached by updatedAt, and invalidated when updatedAt changes.
    NotchStore.clearIdleSummaryCache()
    let histLog = tmp.appendingPathComponent("hist-requests.jsonl")
    let histScript = tmp.appendingPathComponent("hist-backend")
    let oldIso1 = ISO8601DateFormatter().string(from: Date().addingTimeInterval(-3600))
    let oldIso2 = ISO8601DateFormatter().string(from: Date().addingTimeInterval(-1800))
    let histUpdatedFile = tmp.appendingPathComponent("hist-updated.txt")
    try! oldIso1.write(to: histUpdatedFile, atomically: true, encoding: .utf8)
    let histCtxFile = tmp.appendingPathComponent("hist-ctx.txt")
    try! "50.1".write(to: histCtxFile, atomically: true, encoding: .utf8)
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> '\(histLog.path)'
      updated=$(cat '\(histUpdatedFile.path)')
      ctx=$(cat '\(histCtxFile.path)')
      case "$line" in
        *'"conversationId":"hist-1"'*)
          printf '{"found":true,"conversationId":"hist-1","contextPct":%s,"lastAvgSpeed":121.8,"modelName":"gemini-4-neon","workspaceName":"standard","title":"Old Chat","session":{"state":"idle","label":"就绪","code":"idle"}}\\n' "$ctx"
          ;;
        *)
          printf '{"found":true,"conversationId":"primary-idle","contextPct":25.7,"modelName":"gemini-4-helium","workspaceName":"standard","title":"Primary","session":{"state":"idle","label":"就绪","code":"idle"},"recentConversations":[{"conversationId":"hist-1","lastEvent":"Stop","updatedAt":"%s","workspace":"standard","title":"Old Chat"}]}\\n' "$updated"
          ;;
      esac
    done
    """.write(to: histScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: histScript.path)
    let histClient = BackendLinesClient(backendPath: histScript.path, dataDir: tmp.path)
    let snap1 = NotchStore.fetchSnapshot(client: histClient, backendPath: histScript.path, previouslyActiveIds: [])!
    assert(snap1.recentTasks.count == 2)
    assert(snap1.recentTasks[1].id == "hist-1")
    assert(snap1.recentTasks[1].contextPct == 50.1)
    assert(snap1.recentTasks[1].tokPerSec == 121.8)
    assert(!snap1.recentTasks[1].isLiveSpeed)
    let reqsAfter1 = try! String(contentsOf: histLog, encoding: .utf8).split(separator: "\n")
    assert(reqsAfter1.count == 2)

    // Same updatedAt must hit cache (only 1 primary request).
    let snap2 = NotchStore.fetchSnapshot(client: histClient, backendPath: histScript.path, previouslyActiveIds: [])!
    assert(snap2.recentTasks[1].contextPct == 50.1)
    let reqsAfter2 = try! String(contentsOf: histLog, encoding: .utf8).split(separator: "\n")
    assert(reqsAfter2.count == 3)

    // Changed updatedAt must invalidate cache and re-probe.
    try! oldIso2.write(to: histUpdatedFile, atomically: true, encoding: .utf8)
    try! "62.5".write(to: histCtxFile, atomically: true, encoding: .utf8)
    let snap3 = NotchStore.fetchSnapshot(client: histClient, backendPath: histScript.path, previouslyActiveIds: [])!
    assert(snap3.recentTasks[1].contextPct == 62.5)
    let reqsAfter3 = try! String(contentsOf: histLog, encoding: .utf8).split(separator: "\n")
    assert(reqsAfter3.count == 5)
    histClient.close()
    NotchStore.clearIdleSummaryCache()

    // M2: NotchSingleInstanceLock acquires exclusively with FD_CLOEXEC and fails closed on open error.
    let singleLockPath = tmp.appendingPathComponent("single-instance.lock").path
    let fd1 = NotchSingleInstanceLock.acquire(lockPath: singleLockPath)
    assert(fd1 >= 0)
    assert((fcntl(fd1, F_GETFD) & FD_CLOEXEC) != 0)
    assert(NotchSingleInstanceLock.acquire(lockPath: singleLockPath) < 0)
    // Directory path and child-under-regular-file path must fail-closed (< 0).
    assert(NotchSingleInstanceLock.acquire(lockPath: tmp.path, maxOpenAttempts: 1, retryDelaySeconds: 0) < 0)
    assert(NotchSingleInstanceLock.acquire(lockPath: "\(singleLockPath)/nested.lock", maxOpenAttempts: 1, retryDelaySeconds: 0) < 0)
    close(fd1)
    let fd2 = NotchSingleInstanceLock.acquire(lockPath: singleLockPath)
    assert(fd2 >= 0)
    close(fd2)

    // M3: Shared probe deadline bounds slow sub-probes and marks unprobed candidates unknown.
    let slowLog = tmp.appendingPathComponent("slow-requests.jsonl")
    let slowScript = tmp.appendingPathComponent("slow-backend")
    let slowRecent: [[String: Any]] = (0..<6).map {
        ["conversationId": "slow-\($0)", "lastEvent": "PreInvocation"]
    }
    let slowPrimaryData = try! JSONSerialization.data(withJSONObject: [
        "found": true,
        "conversationId": "slow-primary",
        "session": ["state": "idle", "label": "就绪", "code": "idle"],
        "recentConversations": slowRecent
    ])
    let slowPrimaryQuoted = String(data: slowPrimaryData, encoding: .utf8)!.replacingOccurrences(of: "'", with: "'\\''")
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> '\(slowLog.path)'
      case "$line" in
        *'"conversationId":"auto"'*)
          printf '%s\\n' '\(slowPrimaryQuoted)'
          ;;
        *)
          sleep 0.4
          printf '{"found":true,"conversationId":"slow-sub","session":{"state":"running","label":"生成中","code":"streaming"}}\\n'
          ;;
      esac
    done
    """.write(to: slowScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: slowScript.path)
    let slowClient = BackendLinesClient(backendPath: slowScript.path, dataDir: tmp.path)
    let slowStart = Date()
    let slowSnap = NotchStore.fetchSnapshot(
        client: slowClient,
        backendPath: slowScript.path,
        previouslyActiveIds: [],
        probeBudgetSeconds: 0.55
    )!
    let slowElapsed = Date().timeIntervalSince(slowStart)
    assert(slowElapsed < 1.8)
    assert(slowSnap.activeCountTruncated)
    assert(slowSnap.recentTasks.contains { $0.stateLabel == "状态未知" && $0.code == "unknown" })
    slowClient.close()

    // M3: Historical idle probe budget is separated from active probes.
    NotchStore.clearIdleSummaryCache()
    let histBudgetLog = tmp.appendingPathComponent("hist-budget.jsonl")
    let histBudgetScript = tmp.appendingPathComponent("hist-budget-backend")
    let histBudgetRecent: [[String: Any]] = (0..<4).map {
        ["conversationId": "hbud-\($0)", "lastEvent": "Stop", "updatedAt": oldIso1]
    }
    let histBudgetPrimary = String(data: try! JSONSerialization.data(withJSONObject: [
        "found": true,
        "conversationId": "hbud-primary",
        "session": ["state": "idle", "label": "就绪", "code": "idle"],
        "recentConversations": histBudgetRecent
    ]), encoding: .utf8)!.replacingOccurrences(of: "'", with: "'\\''")
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> '\(histBudgetLog.path)'
      case "$line" in
        *'"conversationId":"auto"'*)
          printf '%s\\n' '\(histBudgetPrimary)'
          ;;
        *)
          printf '{"found":true,"conversationId":"hbud","contextPct":30.0,"dbUpdatedAt":"%s","session":{"state":"idle","label":"就绪","code":"idle"}}\\n' '\(oldIso1)'
          ;;
      esac
    done
    """.write(to: histBudgetScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: histBudgetScript.path)
    let histBudgetClient = BackendLinesClient(backendPath: histBudgetScript.path, dataDir: tmp.path)
    let hbudSnap = NotchStore.fetchSnapshot(
        client: histBudgetClient,
        backendPath: histBudgetScript.path,
        previouslyActiveIds: [],
        maxHistoricalProbes: 2
    )!
    let hbudReqs = try! String(contentsOf: histBudgetLog, encoding: .utf8).split(separator: "\n")
    assert(hbudReqs.count == 3)
    assert(!hbudSnap.activeCountTruncated)
    let hbud0 = hbudSnap.recentTasks.first { $0.id == "hbud-0" }!
    let hbud1 = hbudSnap.recentTasks.first { $0.id == "hbud-1" }!
    let hbud2 = hbudSnap.recentTasks.first { $0.id == "hbud-2" }!
    assert(hbud0.stateLabel == "就绪" && hbud0.code == "idle")
    assert(hbud1.stateLabel == "就绪" && hbud1.code == "idle")
    assert(hbud2.stateLabel == "状态未知" && hbud2.code == "unknown")

    let hbudSnap2 = NotchStore.fetchSnapshot(
        client: histBudgetClient,
        backendPath: histBudgetScript.path,
        previouslyActiveIds: [],
        maxHistoricalProbes: 2
    )!
    let hbud2Second = hbudSnap2.recentTasks.first { $0.id == "hbud-2" }!
    assert(hbud2Second.stateLabel == "就绪" && hbud2Second.code == "idle")
    histBudgetClient.close()
    NotchStore.clearIdleSummaryCache()

    // M5: Historical idle probe failure must mark unknown (not 已完成) and must not cache.
    let hfailLog = tmp.appendingPathComponent("hfail.jsonl")
    let hfailScript = tmp.appendingPathComponent("hfail-backend")
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> '\(hfailLog.path)'
      case "$line" in
        *'"conversationId":"hist-fail"'*)
          printf '{"error":"telemetry unavailable"}\\n'
          ;;
        *)
          printf '{"found":true,"conversationId":"hfail-primary","session":{"state":"idle","label":"就绪","code":"idle"},"recentConversations":[{"conversationId":"hist-fail","lastEvent":"Stop","updatedAt":"%s"}]}\\n' '\(oldIso1)'
          ;;
      esac
    done
    """.write(to: hfailScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: hfailScript.path)
    let hfailClient = BackendLinesClient(backendPath: hfailScript.path, dataDir: tmp.path)
    let hfailSnap = NotchStore.fetchSnapshot(client: hfailClient, backendPath: hfailScript.path, previouslyActiveIds: [])!
    assert(hfailSnap.recentTasks.count == 2)
    assert(hfailSnap.recentTasks[1].id == "hist-fail")
    assert(hfailSnap.recentTasks[1].stateLabel == "状态未知")
    assert(hfailSnap.recentTasks[1].code == "unknown")
    hfailClient.close()
    let hfailClient2 = BackendLinesClient(backendPath: hfailScript.path, dataDir: tmp.path)
    let hfailSnap2 = NotchStore.fetchSnapshot(client: hfailClient2, backendPath: hfailScript.path, previouslyActiveIds: [])!
    assert(hfailSnap2.recentTasks[1].stateLabel == "状态未知")
    assert(hfailSnap2.recentTasks[1].code == "unknown")
    hfailClient2.close()
    let hfailReqs = try! String(contentsOf: hfailLog, encoding: .utf8).split(separator: "\n")
    assert(hfailReqs.count == 4)
    NotchStore.clearIdleSummaryCache()

    // M6: Concurrent write guard skips caching when sub-probe dbUpdatedAt mismatches itemUpdatedAt.
    let hraceLog = tmp.appendingPathComponent("hrace.jsonl")
    let hraceDbUpdatedFile = tmp.appendingPathComponent("hrace-db-updated.txt")
    try! oldIso2.write(to: hraceDbUpdatedFile, atomically: true, encoding: .utf8)
    let hraceScript = tmp.appendingPathComponent("hrace-backend")
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> '\(hraceLog.path)'
      db_upd=$(cat '\(hraceDbUpdatedFile.path)')
      case "$line" in
        *'"conversationId":"hist-race"'*)
          printf '{"found":true,"conversationId":"hist-race","contextPct":77.0,"dbUpdatedAt":"%s","session":{"state":"idle","label":"就绪","code":"idle"}}\\n' "$db_upd"
          ;;
        *)
          printf '{"found":true,"conversationId":"hrace-primary","session":{"state":"idle","label":"就绪","code":"idle"},"recentConversations":[{"conversationId":"hist-race","lastEvent":"Stop","updatedAt":"%s"}]}\\n' '\(oldIso1)'
          ;;
      esac
    done
    """.write(to: hraceScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: hraceScript.path)
    let hraceClient = BackendLinesClient(backendPath: hraceScript.path, dataDir: tmp.path)
    _ = NotchStore.fetchSnapshot(client: hraceClient, backendPath: hraceScript.path, previouslyActiveIds: [])!
    // Mismatched dbUpdatedAt must NOT cache; second fetch must re-probe (total 4 requests).
    _ = NotchStore.fetchSnapshot(client: hraceClient, backendPath: hraceScript.path, previouslyActiveIds: [])!
    assert(try! String(contentsOf: hraceLog, encoding: .utf8).split(separator: "\n").count == 4)
    // Once dbUpdatedAt matches itemUpdatedAt, it caches and hits on the next fetch (total 6 -> 7 requests).
    try! oldIso1.write(to: hraceDbUpdatedFile, atomically: true, encoding: .utf8)
    _ = NotchStore.fetchSnapshot(client: hraceClient, backendPath: hraceScript.path, previouslyActiveIds: [])!
    _ = NotchStore.fetchSnapshot(client: hraceClient, backendPath: hraceScript.path, previouslyActiveIds: [])!
    assert(try! String(contentsOf: hraceLog, encoding: .utf8).split(separator: "\n").count == 7)
    hraceClient.close()
    NotchStore.clearIdleSummaryCache()

    // L3: Backend failure teardown clears idleSummaryCache so a restarted backend never hits stale entries.
    let hclearCtxFile = tmp.appendingPathComponent("hclear-ctx.txt")
    try! "40.0".write(to: hclearCtxFile, atomically: true, encoding: .utf8)
    let hclearScript = tmp.appendingPathComponent("hclear-backend")
    try! """
    #!/bin/sh
    while IFS= read -r line; do
      ctx=$(cat '\(hclearCtxFile.path)')
      case "$line" in
        *'"conversationId":"hist-clear"'*)
          printf '{"found":true,"conversationId":"hist-clear","contextPct":%s,"dbUpdatedAt":"%s","session":{"state":"idle","label":"就绪","code":"idle"}}\\n' "$ctx" '\(oldIso1)'
          ;;
        *)
          printf '{"found":true,"conversationId":"hclear-primary","session":{"state":"idle","label":"就绪","code":"idle"},"recentConversations":[{"conversationId":"hist-clear","lastEvent":"Stop","updatedAt":"%s"}]}\\n' '\(oldIso1)'
          ;;
      esac
    done
    """.write(to: hclearScript, atomically: true, encoding: .utf8)
    try! FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: hclearScript.path)
    let hclearClient = BackendLinesClient(backendPath: hclearScript.path, dataDir: tmp.path)
    let clearSnap1 = NotchStore.fetchSnapshot(client: hclearClient, backendPath: hclearScript.path, previouslyActiveIds: [])!
    assert(clearSnap1.recentTasks[1].contextPct == 40.0)
    hclearClient.close()
    // Trigger recordFailureAndTeardownLocked on a failing client.
    let boomClient = BackendLinesClient(backendPath: badPath, dataDir: tmp.path)
    _ = boomClient.request(conversationId: "auto")
    boomClient.close()
    // Same updatedAt must re-probe now that the cache was cleared.
    try! "55.0".write(to: hclearCtxFile, atomically: true, encoding: .utf8)
    let hclearClient2 = BackendLinesClient(backendPath: hclearScript.path, dataDir: tmp.path)
    let clearSnap2 = NotchStore.fetchSnapshot(client: hclearClient2, backendPath: hclearScript.path, previouslyActiveIds: [])!
    assert(clearSnap2.recentTasks[1].contextPct == 55.0)
    hclearClient2.close()
    NotchStore.clearIdleSummaryCache()

    print("macOS notch regressions passed")
}
