const std = @import("std");
const builtin = @import("builtin");
const c = @import("native/common.zig");
const telemetry = @import("native/telemetry.zig");
const settings = @import("native/settings.zig");
const A = c.A;
const V = c.V;
extern "c" fn signal(c_int, usize) usize;
const html_bundle = @embedFile("dist/index.html");
const bridge = @embedFile("ui/src/preload.js");
/// Generated from the repository root VERSION file by build.sh.
const version = std.mem.trim(u8, @embedFile("VERSION"), " \t\r\n");

fn config(a: A, root_override: ?[]const u8, data_override: ?[]const u8) !telemetry.Config {
    const user_home = try c.home(a);
    var root = root_override orelse c.env(a, "AGY_DESKTOP_DATA_DIR") orelse "";
    if (root.len == 0) {
        if (data_override) |data| {
            const parent = std.fs.path.dirname(data) orelse "";
            if (c.eq(std.fs.path.basename(data), "agy-desktop-status") and c.eq(std.fs.path.basename(parent), "plugin_data")) {
                root = std.fs.path.dirname(parent) orelse "";
            }
        }
    }
    if (root.len == 0) {
        if (c.env(a, "ANTIGRAVITY_EXECUTABLE_DATA_DIR")) |raw| {
            var dir = raw;
            while (std.fs.path.dirname(dir)) |parent| {
                if (c.eq(std.fs.path.basename(dir), "sidecar_data")) {
                    root = parent;
                    break;
                }
                dir = parent;
            }
        }
    }
    if (root.len == 0) root = try c.join(a, &.{ user_home, ".gemini", "antigravity" });
    return .{
        .root = root,
        .data = data_override orelse c.env(a, "PLUGIN_DATA") orelse try c.join(a, &.{ root, "plugin_data", "agy-desktop-status" }),
        .quota = c.env(a, "AGY_STATUSLINE_QUOTA_FILE") orelse try c.join(a, &.{ user_home, ".gemini", "agy-statusline", "quota.json" }),
        .settings = c.env(a, "AGY_STATUSLINE_SETTINGS") orelse try settings.defaultPath(a),
    };
}
fn hook(a: A, cfg: telemetry.Config) !void {
    const input = std.io.getStdIn().reader().readAllAlloc(a, 1024 * 1024) catch "";
    const item = c.parse(a, input) catch .null;
    const stop = c.eq(c.str(c.get(item, "hookEventName")), "Stop");
    // Hook errors must never block the agent's lifecycle.
    updateHook(a, cfg, item) catch {};
    try std.io.getStdOut().writeAll(if (stop) "{\"decision\":\"allow\"}" else "{}");
}
fn acquireHookLock(path: []const u8) !std.fs.File {
    var attempts: usize = 0;
    while (true) : (attempts += 1) {
        return std.fs.cwd().createFile(path, .{
            .read = true,
            .truncate = false,
            .lock = .exclusive,
            .lock_nonblocking = true,
        }) catch |err| {
            if ((err == error.WouldBlock or (builtin.os.tag == .windows and err == error.AccessDenied)) and attempts < 100) {
                std.Thread.sleep(5 * std.time.ns_per_ms);
                continue;
            }
            return err;
        };
    }
}
fn updateHook(a: A, cfg: telemetry.Config, item: V) !void {
    const id = std.mem.trim(u8, c.str(c.get(item, "conversationId")), " \t\r\n");
    if (!c.validId(id)) return;
    const path = try c.join(a, &.{ cfg.data, "active_session.json" });
    try std.fs.cwd().makePath(cfg.data);
    const lock_path = try c.join(a, &.{ cfg.data, "active_session.lock" });
    const lock = try acquireHookLock(lock_path);
    defer lock.close();
    const old = c.readJson(a, path);
    var sessions = c.get(old, "sessions");
    if (sessions != .object) sessions = c.object(a);
    const prev = c.get(sessions, id);
    var next = c.object(a);
    const now = c.s(try c.iso(a, std.time.timestamp()));
    try c.put(a, &next, "conversationId", c.s(id));
    try c.put(a, &next, "updatedAt", now);
    inline for (.{ "modelName", "transcriptPath", "workspacePaths", "cwd", "terminalEnv" }) |key| {
        var value = c.get(item, key);
        if (value == .null or (value == .string and value.string.len == 0) or (value == .array and value.array.items.len == 0)) value = c.get(prev, key);
        if (value == .null) value = if (c.eq(key, "workspacePaths")) c.arr(a) else c.s("");
        try c.put(a, &next, key, value);
    }
    const event = c.str(c.get(item, "hookEventName"));
    const termination = if (event.len == 0)
        (blk: {
            const old_term = c.get(prev, "terminationReason");
            break :blk if (old_term == .string) old_term else c.s("");
        })
    else if (c.eq(event, "Stop"))
        c.s(c.str(c.get(item, "terminationReason")))
    else
        c.s("");
    try c.put(a, &next, "terminationReason", termination);
    const stop_error = if (event.len == 0)
        (blk: {
            const old_err = c.get(prev, "stopError");
            break :blk if (old_err == .string) old_err else c.s("");
        })
    else if (c.eq(event, "Stop"))
        c.s(c.str(c.get(item, "error")))
    else
        c.s("");
    try c.put(a, &next, "stopError", stop_error);
    inline for (.{ "invocationNum", "executionNum" }) |key| {
        const value = if (item == .object and item.object.contains(key)) c.get(item, key) else c.get(prev, key);
        try c.put(a, &next, key, value);
    }
    try c.put(a, &next, "lastEvent", if (event.len > 0) c.s(event) else c.get(prev, "lastEvent"));
    const item_kind = c.str(c.get(item, "clientKind"));
    const prev_kind = c.str(c.get(prev, "clientKind"));
    const inferred_kind = if (item_kind.len > 0)
        item_kind
    else if (prev_kind.len > 0)
        prev_kind
    else if (std.mem.indexOf(u8, cfg.data, "antigravity-cli") != null or c.eq(std.fs.path.basename(cfg.root), "antigravity-cli"))
        "cli"
    else
        "desktop";
    try c.put(a, &next, "clientKind", c.s(inferred_kind));
    try c.put(a, &sessions, try a.dupe(u8, id), next);
    while (sessions.object.count() > 30) {
        var oldest: ?[]const u8 = null;
        var oldest_at: []const u8 = "";
        for (sessions.object.keys(), sessions.object.values()) |key, value| {
            if (c.eq(key, id)) continue;
            const at = c.str(c.get(value, "updatedAt"));
            if (oldest == null or std.mem.order(u8, at, oldest_at) == .lt) {
                oldest = key;
                oldest_at = at;
            }
        }
        if (oldest) |key| {
            _ = sessions.object.orderedRemove(key);
        } else break;
    }
    var state = c.object(a);
    try c.put(a, &state, "activeConversationId", c.s(id));
    try c.put(a, &state, "updatedAt", now);
    try c.put(a, &state, "sessions", sessions);
    const client_kind = c.get(item, "clientKind");
    try c.put(a, &state, "clientKind", if (client_kind == .string) client_kind else c.get(old, "clientKind"));
    try c.writeAtomic(path, try c.json(a, state));
}
fn percentDecode(a: A, input: []const u8) ![]const u8 {
    var out = std.ArrayList(u8).init(a);
    var pos: usize = 0;
    while (pos < input.len) : (pos += 1) {
        if (input[pos] == '%') {
            if (pos + 2 >= input.len) return error.InvalidQuery;
            try out.append(try std.fmt.parseInt(u8, input[pos + 1 .. pos + 3], 16));
            pos += 2;
        } else try out.append(if (input[pos] == '+') ' ' else input[pos]);
    }
    return out.items;
}
fn parameter(a: A, target: []const u8, key: []const u8) !?[]const u8 {
    const start = std.mem.indexOfScalar(u8, target, '?') orelse return null;
    var parts = std.mem.splitScalar(u8, target[start + 1 ..], '&');
    while (parts.next()) |part| {
        const split = std.mem.indexOfScalar(u8, part, '=') orelse continue;
        if (c.eq(part[0..split], key)) return try percentDecode(a, part[split + 1 ..]);
    }
    return null;
}
fn respond(req: *std.http.Server.Request, body: []const u8, status: std.http.Status, content_type: []const u8) !void {
    try req.respond(body, .{ .status = status, .keep_alive = false, .extra_headers = &.{
        .{ .name = "Content-Type", .value = content_type }, .{ .name = "Cache-Control", .value = "no-store" }, .{ .name = "X-Content-Type-Options", .value = "nosniff" },
    } });
}
fn constantTimeEql(left: []const u8, right: []const u8) bool {
    if (left.len != right.len) return false;
    var diff: u8 = 0;
    for (left, right) |l, r| diff |= l ^ r;
    return diff == 0;
}
fn authorizeHeader(expected: ?[]const u8, header_token: ?[]const u8) bool {
    const exp = expected orelse return true;
    if (exp.len == 0) return true;
    const supplied = header_token orelse return false;
    return constantTimeEql(exp, supplied);
}
fn authorize(req: *std.http.Server.Request, token: ?[]const u8) bool {
    var supplied: ?[]const u8 = null;
    var headers = req.iterateHeaders();
    while (headers.next()) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "x-sidecar-token")) supplied = h.value;
    }
    return authorizeHeader(token, supplied);
}
fn saveSettings(a: A, cfg: telemetry.Config, body: []const u8) !V {
    const patch = try c.parse(a, body);
    if (patch != .object) return error.InvalidPayload;
    if (std.fs.path.dirname(cfg.settings)) |dir| try std.fs.cwd().makePath(dir);
    const lock_path = try c.fmt(a, "{s}.lock", .{cfg.settings});
    const lock = try acquireHookLock(lock_path);
    defer lock.close();
    var root = c.readJson(a, cfg.settings);
    if (root != .object) root = c.object(a);

    if (patch.object.get("layout")) |v| {
        if (v == .string and (c.eq(v.string, "compact") or c.eq(v.string, "detailed"))) {
            try c.put(a, &root, "layout", v);
        }
    }
    if (patch.object.get("pollSec")) |v| {
        if (c.num(v)) |n| {
            const clamped = if (n <= 0) 0 else std.math.clamp(@round(n), 1, 60);
            try c.put(a, &root, "pollSec", c.n(@as(u32, @intFromFloat(clamped))));
        }
    }
    if (patch.object.get("lowSpeedWarnTokS")) |v| {
        if (c.num(v)) |n| {
            if (std.math.isFinite(n)) try c.put(a, &root, "lowSpeedWarnTokS", c.f(std.math.clamp(n, 1, 10000)));
        }
    }
    if (patch.object.get("thresholds")) |t_patch| {
        if (t_patch == .object) {
            var thresholds = c.get(root, "thresholds");
            if (thresholds != .object) thresholds = c.object(a);
            inline for (.{ "waitSec", "stallSec", "toolGraceSec" }) |key| {
                if (t_patch.object.get(key)) |v| {
                    if (c.num(v)) |n| {
                        if (std.math.isFinite(n)) try c.put(a, &thresholds, key, c.f(std.math.clamp(n, 1, 3600)));
                    }
                }
            }
            try c.put(a, &root, "thresholds", thresholds);
        }
    }
    if (patch.object.get("modules")) |m_patch| {
        if (m_patch == .object) {
            var modules = c.get(root, "modules");
            if (modules != .object) modules = c.object(a);
            inline for (.{ "session", "quota", "history", "models", "context" }) |key| {
                if (m_patch.object.get(key)) |v| {
                    if (v == .bool) try c.put(a, &modules, key, v);
                }
            }
            try c.put(a, &root, "modules", modules);
        }
    }
    if (patch.object.get("notch")) |n_patch| {
        if (n_patch == .object) {
            var notch = c.get(root, "notch");
            if (notch != .object) notch = c.object(a);
            if (n_patch.object.get("enabled")) |v| {
                if (v == .bool) try c.put(a, &notch, "enabled", v);
            }
            if (n_patch.object.get("hideWhenIdle")) |v| {
                if (v == .bool) try c.put(a, &notch, "hideWhenIdle", v);
            }
            if (n_patch.object.get("screenMode")) |v| {
                if (v == .string and (c.eq(v.string, "notchOrMain") or c.eq(v.string, "followActive") or c.eq(v.string, "allScreens"))) {
                    try c.put(a, &notch, "screenMode", v);
                }
            }
            if (n_patch.object.get("avoidanceMode")) |v| {
                if (v == .string and (c.eq(v.string, "autoStackBelow") or c.eq(v.string, "forceNotch") or c.eq(v.string, "topRight"))) {
                    try c.put(a, &notch, "avoidanceMode", v);
                }
            }
            try c.put(a, &root, "notch", notch);
        }
    }

    const encoded = try c.fmt(a, "{s}\n", .{try c.json(a, root)});
    try c.writeAtomic(cfg.settings, encoded);

    const resolved = settings.fromJson(root);
    if (resolved.notch.enabled) {
        ensureMacOsNotchRunning(a, cfg, false);
    }
    return try settings.toValue(a, resolved);
}
fn handle(a: A, req: *std.http.Server.Request, rt: *telemetry.Runtime, cfg: telemetry.Config, token: ?[]const u8, html: []const u8) !void {
    const target = req.head.target;
    const path = target[0 .. std.mem.indexOfScalar(u8, target, '?') orelse target.len];
    if (c.eq(path, "/api/settings")) {
        if (req.head.method != .POST) return respond(req, "{\"error\":\"method not allowed\"}", .method_not_allowed, "application/json");
        if (!authorize(req, token)) return respond(req, "{\"error\":\"unauthorized\"}", .unauthorized, "application/json");
        const reader = req.reader() catch return respond(req, "{\"error\":\"invalid body\"}", .bad_request, "application/json");
        const body = reader.readAllAlloc(a, 16 * 1024) catch return respond(req, "{\"error\":\"invalid body\"}", .bad_request, "application/json");
        const updated = saveSettings(a, cfg, body) catch return respond(req, "{\"error\":\"failed to save settings\"}", .bad_request, "application/json");
        return respond(req, try c.json(a, updated), .ok, "application/json; charset=utf-8");
    }
    if (req.head.method != .GET and req.head.method != .HEAD) return respond(req, "{\"error\":\"method not allowed\"}", .method_not_allowed, "application/json");
    if (c.eq(path, "/")) {
        // The host authenticates and proxies the HTML request. Its token is then
        // carried by the frontend bridge; it is never serialized into our HTML.
        return respond(req, html, .ok, "text/html; charset=utf-8");
    }
    if (c.eq(path, "/preload.js")) return respond(req, bridge, .ok, "application/javascript; charset=utf-8");
    if (!c.eq(path, "/api/status")) return respond(req, "{\"error\":\"not found\"}", .not_found, "application/json");
    if (!authorize(req, token)) return respond(req, "{\"error\":\"unauthorized\"}", .unauthorized, "application/json");
    const id = (parameter(a, target, "conversationId") catch return respond(req, "{\"error\":\"invalid query\"}", .bad_request, "application/json")) orelse "auto";
    const value = telemetry.snapshot(a, rt, cfg, id) catch return respond(req, "{\"error\":\"telemetry unavailable\"}", .internal_server_error, "application/json");
    return respond(req, try c.json(a, value), .ok, "application/json; charset=utf-8");
}
fn socketTimeout(stream: std.net.Stream) void {
    if (builtin.os.tag == .windows) {
        const ms: u32 = 3000;
        std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&ms)) catch {};
        std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&ms)) catch {};
    } else {
        const tv: std.posix.timeval = .{ .sec = 3, .usec = 0 };
        std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
        std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
    }
}
const AcceptAction = union(enum) {
    retry: struct {
        sleep_ns: u64,
        count_failure: bool,
    },
    fatal,
};
fn acceptBackoff(err: anyerror, consecutive_failures: u32) AcceptAction {
    return switch (err) {
        error.ConnectionAborted, error.ConnectionResetByPeer => .{ .retry = .{ .sleep_ns = 1 * std.time.ns_per_ms, .count_failure = false } },
        error.WouldBlock => .{ .retry = .{ .sleep_ns = 5 * std.time.ns_per_ms, .count_failure = false } },
        error.SocketNotListening, error.OperationNotSupported => .fatal,
        else => blk: {
            if (consecutive_failures >= 12) break :blk .fatal;
            const shift: u6 = @intCast(@min(consecutive_failures, 7));
            const ms: u64 = @min(@as(u64, 1000), @as(u64, 10) << shift);
            break :blk .{ .retry = .{ .sleep_ns = ms * std.time.ns_per_ms, .count_failure = true } };
        },
    };
}
fn serve(a: A, cfg: telemetry.Config, port_arg: ?u16) !void {
    if (builtin.os.tag != .windows) {
        // Prevent client disconnects during HTTP writes from killing the sidecar (SIG_IGN = 1).
        _ = signal(std.posix.SIG.PIPE, 1);
    }
    const port = port_arg orelse try std.fmt.parseInt(u16, c.env(a, "ANTIGRAVITY_SIDECAR_WEB_PORT") orelse return error.MissingSidecarPort, 10);
    const token = c.env(a, "ANTIGRAVITY_SIDECAR_UI_TOKEN");
    var html: []const u8 = html_bundle;
    if (c.env(a, "AGY_DESKTOP_STATUS_HTML")) |path| html = try std.fs.cwd().readFileAlloc(a, path, 2 * 1024 * 1024);
    if (std.mem.indexOf(u8, html, "/preload.js") == null) {
        const head = std.mem.indexOf(u8, html, "</head>") orelse 0;
        html = try c.fmt(a, "{s}<script src=\"/preload.js\"></script>{s}", .{ html[0..head], html[head..] });
    }
    var server = try (try std.net.Address.parseIp4("127.0.0.1", port)).listen(.{ .reuse_address = true });
    defer server.deinit();
    var runtime: telemetry.Runtime = .{};
    defer runtime.deinit();
    std.debug.print("AGY Status listening on 127.0.0.1:{d}\n", .{server.listen_address.getPort()});
    var accept_failures: u32 = 0;
    while (true) {
        const conn = server.accept() catch |err| {
            switch (acceptBackoff(err, accept_failures)) {
                .fatal => {
                    std.debug.print("AGY Status accept fatal error: {s}\n", .{@errorName(err)});
                    return err;
                },
                .retry => |r| {
                    if (r.count_failure) accept_failures +|= 1;
                    if (r.sleep_ns > 0) std.Thread.sleep(r.sleep_ns);
                    continue;
                },
            }
        };
        accept_failures = 0;
        defer conn.stream.close();
        socketTimeout(conn.stream);
        var buffer: [16384]u8 = undefined;
        var http = std.http.Server.init(conn, &buffer);
        var req = http.receiveHead() catch continue;
        var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer arena.deinit();
        handle(arena.allocator(), &req, &runtime, cfg, token, html) catch {};
    }
}
fn jsonLines(cfg: telemetry.Config) !void {
    var runtime: telemetry.Runtime = .{};
    defer runtime.deinit();
    var buffered = std.io.bufferedReader(std.io.getStdIn().reader());
    var line = std.ArrayList(u8).init(std.heap.c_allocator);
    defer line.deinit();
    while (true) {
        buffered.reader().readUntilDelimiterArrayList(&line, '\n', 1024 * 1024) catch |err| {
            if (err == error.EndOfStream) break;
            return err;
        };
        if (std.mem.trim(u8, line.items, " \t\r").len == 0) continue;
        var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const req = c.parse(a, line.items) catch .null;
        const op = c.str(c.get(req, "op"));
        if (c.eq(op, "close")) break;
        if (c.eq(op, "config")) {
            const resolved = runtime.settingsFor(cfg.settings, a);
            var cfg_out = c.object(a);
            try c.put(a, &cfg_out, "found", c.b(false));
            try c.put(a, &cfg_out, "configOnly", c.b(true));
            try c.put(a, &cfg_out, "config", try settings.toValue(a, resolved));
            try std.io.getStdOut().writeAll(try c.json(a, cfg_out));
            try std.io.getStdOut().writeAll("\n");
            continue;
        }
        runtime.summary_only = c.eq(op, "brief");
        const shared = c.get(req, "includeShared");
        runtime.include_shared = shared != .bool or shared.bool;
        const snap = telemetry.snapshot(a, &runtime, cfg, c.str(c.get(req, "conversationId"))) catch blk: {
            var failed = c.object(a);
            try c.put(a, &failed, "error", c.s("telemetry unavailable"));
            break :blk failed;
        };
        try std.io.getStdOut().writeAll(try c.json(a, snap));
        try std.io.getStdOut().writeAll("\n");
    }
}
fn tryAcquireNotchSpawnLock(spawn_lock_path: []const u8) ?std.fs.File {
    const file = std.fs.cwd().createFile(spawn_lock_path, .{
        .read = true,
        .truncate = false,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }) catch return null;
    return file;
}
fn isNotchLockHeld(lock_path: []const u8) bool {
    const lf = std.fs.cwd().createFile(lock_path, .{ .read = true, .truncate = false }) catch return true;
    defer lf.close();
    const locked = std.posix.flock(lf.handle, std.posix.LOCK.EX | std.posix.LOCK.NB);
    if (locked) |_| {
        _ = std.posix.flock(lf.handle, std.posix.LOCK.UN) catch {};
        return false;
    } else |_| {
        return true;
    }
}
fn waitForNotchLockOrExit(lock_path: []const u8, child_pid: std.posix.pid_t, max_attempts: usize, step_ns: u64) bool {
    if (comptime builtin.os.tag != .macos) return false;
    var attempt: usize = 0;
    while (attempt < max_attempts) : (attempt += 1) {
        if (isNotchLockHeld(lock_path)) return true;
        // Reap early failures (e.g. Gatekeeper kill / immediate exit) so we
        // neither stall for the full wait window nor leave a zombie process.
        const exited = std.posix.waitpid(child_pid, std.posix.W.NOHANG);
        if (exited.pid == child_pid) return false;
        std.Thread.sleep(step_ns);
    }
    return isNotchLockHeld(lock_path);
}
fn ensureMacOsNotchRunning(a: A, cfg: telemetry.Config, cli: bool) void {
    if (comptime builtin.os.tag != .macos) return;
    if (c.env(a, "AGY_NO_NOTCH") != null) return;
    const resolved = settings.fromJson(c.readJson(a, cfg.settings));
    if (!resolved.notch.enabled) return;
    const self_exe = std.fs.selfExePathAlloc(a) catch return;
    const exe_dir = std.fs.path.dirname(self_exe) orelse return;
    const notch_bin = c.join(a, &.{ exe_dir, "agy-notch" }) catch return;
    std.fs.cwd().access(notch_bin, .{ .mode = .read_only }) catch return;

    const lock_dir = std.fs.path.dirname(cfg.settings) orelse cfg.data;
    std.fs.cwd().makePath(lock_dir) catch {};
    const spawn_lock_path = c.join(a, &.{ lock_dir, "agy-notch.spawn.lock" }) catch return;
    const spawn_lock = tryAcquireNotchSpawnLock(spawn_lock_path) orelse return;
    defer spawn_lock.close();

    const lock_path = c.join(a, &.{ lock_dir, "agy-notch.lock" }) catch return;
    if (isNotchLockHeld(lock_path)) return;

    var args = std.ArrayList([]const u8).init(a);
    args.appendSlice(&.{ notch_bin, "--backend", self_exe, "--data-dir", cfg.data, "--desktop-root", cfg.root, "--lock-file", lock_path }) catch return;
    const tracked = c.readJson(a, c.join(a, &.{ cfg.data, "active_session.json" }) catch return);
    if (cli or c.eq(c.str(c.get(tracked, "clientKind")), "cli")) args.append("--cli") catch return;
    var child = std.process.Child.init(args.items, a);
    var env = std.process.getEnvMap(a) catch return;
    env.put("AGY_DESKTOP_DATA_DIR", cfg.root) catch return;
    child.env_map = &env;
    child.stdin_behavior = .Ignore;
    child.stdout_behavior = .Ignore;
    child.stderr_behavior = .Ignore;
    child.spawn() catch return;

    // Hold spawn.lock briefly until agy-notch acquires agy-notch.lock (or exits / 150ms passes),
    // closing the check-then-act window between concurrent hook callers.
    _ = waitForNotchLockOrExit(lock_path, child.id, 10, 15 * std.time.ns_per_ms);
}

pub fn main() !void {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const args = try std.process.argsAlloc(a);
    // Keep this ahead of everything else: installers probe it to detect a
    // Gatekeeper denial (SIGKILL, no stdout) before trusting the binary.
    for (args[1..]) |arg| {
        if (c.eq(arg, "--version") or c.eq(arg, "-V")) {
            try std.io.getStdOut().writeAll("agy-desktop-backend " ++ version ++ "\n");
            return;
        }
    }
    var mode: enum { http, status, hook, lines, settings_patch, cli_status } = .http;
    var root: ?[]const u8 = null;
    var data: ?[]const u8 = null;
    var id: []const u8 = "auto";
    var port: ?u16 = null;
    var brief = false;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (c.eq(arg, "cli-status")) {
            mode = .cli_status;
            continue;
        }
        if (c.eq(arg, "settings-patch")) {
            mode = .settings_patch;
            continue;
        }
        if (c.eq(arg, "hook")) {
            mode = .hook;
            continue;
        }
        if (c.eq(arg, "status-brief")) {
            mode = .status;
            brief = true;
            continue;
        }
        if (c.eq(arg, "status")) {
            mode = .status;
            continue;
        }
        if (c.eq(arg, "--serve")) {
            mode = .lines;
            continue;
        }
        if (c.eq(arg, "serve")) continue;
        if (i + 1 >= args.len) return error.InvalidArguments;
        i += 1;
        if (c.eq(arg, "--desktop-root")) root = args[i] else if (c.eq(arg, "--data-dir")) data = args[i] else if (c.eq(arg, "--conversation-id")) {
            id = args[i];
            if (mode == .http) mode = .status;
        } else if (c.eq(arg, "--port")) port = try std.fmt.parseInt(u16, args[i], 10) else return error.InvalidArguments;
    }
    if (mode == .cli_status and root == null) root = c.env(a, "AGY_CLI_DIR") orelse try c.join(a, &.{ try c.home(a), ".gemini", "antigravity-cli" });
    const cfg = try config(a, root, data);
    switch (mode) {
        .cli_status => {
            if (!c.validId(id)) return;
            var item = c.object(a);
            try c.put(a, &item, "conversationId", c.s(id));
            try c.put(a, &item, "clientKind", c.s("cli"));
            try c.put(a, &item, "cwd", c.s(try std.process.getCwdAlloc(a)));
            var terminal = c.object(a);
            inline for (.{ "TERM_PROGRAM", "__CFBundleIdentifier" }) |key| {
                if (c.env(a, key)) |value| try c.put(a, &terminal, key, c.s(value));
            }
            try c.put(a, &item, "terminalEnv", terminal);
            updateHook(a, cfg, item) catch {};
            ensureMacOsNotchRunning(a, cfg, true);
        },
        .settings_patch => {
            const body = try std.io.getStdIn().reader().readAllAlloc(a, 16 * 1024);
            try std.io.getStdOut().writeAll(try c.json(a, try saveSettings(a, cfg, body)));
            try std.io.getStdOut().writeAll("\n");
        },
        .hook => {
            ensureMacOsNotchRunning(a, cfg, false);
            try hook(a, cfg);
        },
        .http => {
            ensureMacOsNotchRunning(a, cfg, false);
            try serve(a, cfg, port);
        },
        .lines => {
            ensureMacOsNotchRunning(a, cfg, false);
            try jsonLines(cfg);
        },
        .status => {
            var runtime: telemetry.Runtime = .{ .summary_only = brief };
            defer runtime.deinit();
            try std.io.getStdOut().writeAll(try c.json(a, try telemetry.snapshot(a, &runtime, cfg, id)));
            try std.io.getStdOut().writeAll("\n");
        },
    }
}

test "acceptBackoff handles transient, resource, and fatal errors" {
    const transient = acceptBackoff(error.ConnectionAborted, 3);
    try std.testing.expect(transient == .retry);
    try std.testing.expectEqual(@as(u64, 1 * std.time.ns_per_ms), transient.retry.sleep_ns);
    try std.testing.expect(!transient.retry.count_failure);

    const reset_err = acceptBackoff(error.ConnectionResetByPeer, 2);
    try std.testing.expect(reset_err == .retry);
    try std.testing.expectEqual(@as(u64, 1 * std.time.ns_per_ms), reset_err.retry.sleep_ns);
    try std.testing.expect(!reset_err.retry.count_failure);

    const would_block = acceptBackoff(error.WouldBlock, 1);
    try std.testing.expect(would_block == .retry);
    try std.testing.expectEqual(@as(u64, 5 * std.time.ns_per_ms), would_block.retry.sleep_ns);
    try std.testing.expect(!would_block.retry.count_failure);

    const q0 = acceptBackoff(error.ProcessFdQuotaExceeded, 0);
    try std.testing.expect(q0 == .retry);
    try std.testing.expectEqual(@as(u64, 10 * std.time.ns_per_ms), q0.retry.sleep_ns);
    try std.testing.expect(q0.retry.count_failure);

    const q1 = acceptBackoff(error.ProcessFdQuotaExceeded, 1);
    try std.testing.expect(q1 == .retry);
    try std.testing.expectEqual(@as(u64, 20 * std.time.ns_per_ms), q1.retry.sleep_ns);

    const q2 = acceptBackoff(error.SystemResources, 2);
    try std.testing.expect(q2 == .retry);
    try std.testing.expectEqual(@as(u64, 40 * std.time.ns_per_ms), q2.retry.sleep_ns);

    const capped = acceptBackoff(error.SystemResources, 10);
    try std.testing.expect(capped == .retry);
    try std.testing.expectEqual(@as(u64, 1000 * std.time.ns_per_ms), capped.retry.sleep_ns);

    try std.testing.expect(acceptBackoff(error.ProcessFdQuotaExceeded, 12) == .fatal);
    try std.testing.expect(acceptBackoff(error.SocketNotListening, 0) == .fatal);
    try std.testing.expect(acceptBackoff(error.OperationNotSupported, 0) == .fatal);
}

test "percentDecode and parameter reject malformed escape sequences" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    try std.testing.expectError(error.InvalidCharacter, percentDecode(a, "%zz"));
    try std.testing.expectError(error.InvalidQuery, percentDecode(a, "abc%4"));
    try std.testing.expectError(error.InvalidQuery, percentDecode(a, "%"));
    try std.testing.expectEqualStrings("hello world/1", try percentDecode(a, "hello+world%2F1"));
    try std.testing.expectError(error.InvalidCharacter, parameter(a, "/api/status?conversationId=%zz", "conversationId"));
    try std.testing.expectError(error.InvalidQuery, parameter(a, "/api/status?conversationId=ab%4", "conversationId"));
}

test "constantTimeEql and authorizeHeader enforce header-only constant-time token auth" {
    try std.testing.expect(constantTimeEql("abc", "abc"));
    try std.testing.expect(!constantTimeEql("abc", "abd"));
    try std.testing.expect(!constantTimeEql("abc", "ab"));
    try std.testing.expect(constantTimeEql("", ""));

    try std.testing.expect(authorizeHeader(null, null));
    try std.testing.expect(authorizeHeader("", null));
    try std.testing.expect(!authorizeHeader("secret-token", null));
    try std.testing.expect(!authorizeHeader("secret-token", "wrong-token"));
    try std.testing.expect(authorizeHeader("secret-token", "secret-token"));
}

test "notch spawn lock coordinates concurrent callers and detects held instance lock" {
    if (comptime builtin.os.tag == .windows) return;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const spawn_lock_path = try c.join(a, &.{ root, "agy-notch.spawn.lock" });
    const instance_lock_path = try c.join(a, &.{ root, "agy-notch.lock" });

    // Spawn lock allows only one concurrent holder.
    const sl1 = tryAcquireNotchSpawnLock(spawn_lock_path);
    try std.testing.expect(sl1 != null);
    try std.testing.expect(tryAcquireNotchSpawnLock(spawn_lock_path) == null);
    sl1.?.close();

    // After release, spawn lock can be acquired again.
    const sl2 = tryAcquireNotchSpawnLock(spawn_lock_path);
    try std.testing.expect(sl2 != null);
    sl2.?.close();

    // Instance lock probe detects unlocked vs held state (fail-closed on open failure).
    try std.testing.expect(!isNotchLockHeld(instance_lock_path));
    const inst = try std.fs.cwd().createFile(instance_lock_path, .{ .read = true, .truncate = false });
    defer inst.close();
    try std.posix.flock(inst.handle, std.posix.LOCK.EX | std.posix.LOCK.NB);
    try std.testing.expect(isNotchLockHeld(instance_lock_path));

    // Unopenable path (directory or child under regular file) fails-closed (returns true / skips spawn).
    const bad_spawn = try c.join(a, &.{ instance_lock_path, "nested.spawn.lock" });
    try std.testing.expect(tryAcquireNotchSpawnLock(bad_spawn) == null);
    const bad_instance = try c.join(a, &.{ instance_lock_path, "nested.lock" });
    try std.testing.expect(isNotchLockHeld(bad_instance));
}

test "waitForNotchLockOrExit returns early and reaps exited child" {
    if (comptime builtin.os.tag != .macos) return;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const lock_path = try c.join(a, &.{ root, "agy-notch.lock" });

    var child = std.process.Child.init(&.{"/usr/bin/false"}, a);
    child.stdin_behavior = .Ignore;
    child.stdout_behavior = .Ignore;
    child.stderr_behavior = .Ignore;
    try child.spawn();

    const start_ns = std.time.nanoTimestamp();
    const locked = waitForNotchLockOrExit(lock_path, child.id, 10, 15 * std.time.ns_per_ms);
    const elapsed_ms = @divFloor(std.time.nanoTimestamp() - start_ns, std.time.ns_per_ms);
    try std.testing.expect(!locked);
    try std.testing.expect(elapsed_ms < 100);
}
