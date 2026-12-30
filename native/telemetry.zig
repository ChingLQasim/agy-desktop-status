const std = @import("std");
const builtin = @import("builtin");
const c = @import("common.zig");
const session = @import("session.zig");
const settings_mod = @import("settings.zig");
const A = c.A;
const V = c.V;
extern "c" fn sqlite3_open_v2([*:0]const u8, *?*anyopaque, c_int, ?[*:0]const u8) c_int;
extern "c" fn sqlite3_close(?*anyopaque) c_int;
extern "c" fn sqlite3_busy_timeout(?*anyopaque, c_int) c_int;
extern "c" fn sqlite3_errcode(?*anyopaque) c_int;
extern "c" fn sqlite3_prepare_v2(?*anyopaque, [*:0]const u8, c_int, *?*anyopaque, ?*?[*:0]const u8) c_int;
extern "c" fn sqlite3_step(?*anyopaque) c_int;
extern "c" fn sqlite3_finalize(?*anyopaque) c_int;
extern "c" fn sqlite3_column_blob(?*anyopaque, c_int) ?[*]const u8;
extern "c" fn sqlite3_column_bytes(?*anyopaque, c_int) c_int;
extern "c" fn sqlite3_column_int64(?*anyopaque, c_int) i64;
extern "c" fn sqlite3_column_type(?*anyopaque, c_int) c_int;

const Query = struct {
    stmt: ?*anyopaque,
    fn init(a: A, db: ?*anyopaque, sql: []const u8) !Query {
        var stmt: ?*anyopaque = null;
        const terminated = try a.dupeZ(u8, sql);
        if (sqlite3_prepare_v2(db, terminated, -1, &stmt, null) != 0) {
            if (stmt != null) _ = sqlite3_finalize(stmt);
            return error.SQLiteQuery;
        }
        return .{ .stmt = stmt };
    }
    fn deinit(self: Query) void {
        _ = sqlite3_finalize(self.stmt);
    }
    fn next(self: Query) !bool {
        return switch (sqlite3_step(self.stmt)) {
            100 => true,
            101 => false,
            else => error.SQLiteRead,
        };
    }
    fn blob(self: Query, col: c_int) []const u8 {
        const p = sqlite3_column_blob(self.stmt, col) orelse return "";
        const len = sqlite3_column_bytes(self.stmt, col);
        return if (len > 0) p[0..@intCast(len)] else "";
    }
    fn integer(self: Query, col: c_int) ?i64 {
        return if (sqlite3_column_type(self.stmt, col) == 1) sqlite3_column_int64(self.stmt, col) else null;
    }
};
const Usage = struct {
    requests: i64 = 0,
    recorded: i64 = 0,
    input: i64 = 0,
    cached: i64 = 0,
    output: i64 = 0,
    fn ingest(self: *Usage, vals: [3]?i64) void {
        self.requests += 1;
        const i = vals[0] orelse return;
        const r = vals[1] orelse return;
        const o = vals[2] orelse return;
        self.recorded += 1;
        self.input +|= i;
        self.cached +|= r;
        self.output +|= o;
    }
    fn value(self: Usage, a: A) !V {
        var out = c.object(a);
        try c.put(a, &out, "requestCount", c.n(self.requests));
        try c.put(a, &out, "recordedCount", c.n(self.recorded));
        try c.put(a, &out, "inputTokens", if (self.recorded > 0) c.n(self.input) else .null);
        try c.put(a, &out, "cacheReadTokens", if (self.recorded > 0) c.n(self.cached) else .null);
        try c.put(a, &out, "outputTokens", if (self.recorded > 0) c.n(self.output) else .null);
        try c.put(a, &out, "totalTokens", if (self.recorded > 0) c.n(self.input +| self.cached +| self.output) else .null);
        const denom = @as(f64, @floatFromInt(self.input)) + @as(f64, @floatFromInt(self.cached));
        try c.put(a, &out, "cacheHitPct", if (denom > 0) c.f(100 * @as(f64, @floatFromInt(self.cached)) / denom) else .null);
        return out;
    }
};
const Point = struct {
    request: i64,
    idx: ?i64,
    at: ?f64,
    model: []const u8,
    context: ?i64,
    compact: bool,
    /// Usage reported by the log for this request. Kept inside the bounded
    /// 120-point ring (instead of a per-request map) so completing a partial
    /// SQLite row never grows resident memory with the conversation.
    usage: [3]?i64 = .{ null, null, null },
};
// Ignore message bodies and tool payloads while parsing logs. They are not
// needed for telemetry and can dwarf the actual counters.
const TranscriptRow = struct {
    created_at: V = .null,
    type: V = .null,
    status: V = .null,
    source: V = .null,
    model: V = .null,
    step_index: V = .null,
    input_tokens: V = .null,
    cache_read_tokens: V = .null,
    output_tokens: V = .null,
};
const chunk_size: usize = 64 * 1024;
/// Below this size a suspicious write verifies every chunk: the cost is bounded
/// and it removes any sampling gap for the common short conversation.
const full_verify_limit: u64 = 512 * 1024;
/// 16384 chunks = 1 GiB of tracked history with 8 bytes per chunk.
const max_tracked_chunks: usize = 16384;
/// Bytes re-read per poll while the log is otherwise idle. The rotating scrub
/// walks one chunk per budget slot, so a block edited in place is corrected
/// after at most `tracked_chunks / chunks_per_poll` polls.
const verify_budget_bytes: usize = 128 * 1024;

const Transcript = struct {
    arena: std.heap.ArenaAllocator,
    path: []const u8 = "",
    identity: c.Sig = .{},
    offset: u64 = 0,
    chunk_hashes: std.ArrayList(u64),
    /// File offset of `chunk_hashes[0]`; non-zero only past the 1 GiB cap.
    verified_from: u64 = 0,
    /// Test seam: a small cap exercises the rolling window without 1 GiB files.
    chunk_cap: usize = max_tracked_chunks,
    cur_chunk_hash: std.hash.Wyhash = std.hash.Wyhash.init(0),
    cur_chunk_len: usize = 0,
    scrub_cursor: usize = 0,
    /// Full rescans triggered by verification failures; observable in tests.
    reloads: u64 = 0,
    corrupt_lines: usize = 0,
    first: ?f64 = null,
    last: ?f64 = null,
    user: ?f64 = null,
    steps: i64 = 0,
    /// Completed, non-compaction generations actually present in the log. This
    /// is evidence the log was parsed for real, unlike a lone USER_INPUT row.
    generations: i64 = 0,
    turns: i64 = 0,
    compactions: i64 = 0,
    usage: Usage = .{},
    models: std.StringArrayHashMap(Usage),
    points: [120]Point = undefined,
    point_count: usize = 0,
    latest: ?[3]?i64 = null,
    latest_model: []const u8 = "",
    fn init() Transcript {
        return .{
            .arena = std.heap.ArenaAllocator.init(std.heap.c_allocator),
            .chunk_hashes = std.ArrayList(u64).init(std.heap.c_allocator),
            .models = std.StringArrayHashMap(Usage).init(std.heap.c_allocator),
        };
    }
    fn deinit(self: *Transcript) void {
        self.chunk_hashes.deinit();
        self.models.deinit();
        self.arena.deinit();
    }
    fn reset(self: *Transcript) void {
        const reloads = self.reloads;
        const cap = self.chunk_cap;
        self.deinit();
        self.* = init();
        self.reloads = reloads;
        self.chunk_cap = cap;
    }
    fn ingest(self: *Transcript, item: TranscriptRow) !void {
        self.steps += 1;
        const at = c.timestamp(c.str(item.created_at));
        if (at) |ts| {
            self.first = @min(self.first orelse ts, ts);
            self.last = @max(self.last orelse ts, ts);
        }
        const typ = c.str(item.type);
        if (c.eq(typ, "USER_INPUT") or c.eq(c.str(item.source), "USER_EXPLICIT")) {
            self.turns += 1;
            if (at) |ts| self.user = ts;
        }
        if (!c.eq(c.str(item.status), "DONE") or (!c.eq(typ, "PLANNER_RESPONSE") and !c.eq(typ, "CHECKPOINT"))) return;
        const name = c.modelKey(c.str(item.model));
        const entry = try self.models.getOrPut(name);
        if (!entry.found_existing) {
            entry.key_ptr.* = try self.arena.allocator().dupe(u8, name);
            entry.value_ptr.* = .{};
        }
        const vals = [3]?i64{ c.tokens(item.input_tokens), c.tokens(item.cache_read_tokens), c.tokens(item.output_tokens) };
        self.usage.ingest(vals);
        entry.value_ptr.ingest(vals);
        const compact = c.eq(typ, "CHECKPOINT");
        if (!compact) self.generations += 1;
        if (compact) self.compactions += 1 else {
            self.latest = vals;
            if (c.str(item.model).len > 0) self.latest_model = entry.key_ptr.*;
        }
        if (self.point_count == self.points.len) {
            std.mem.copyForwards(Point, self.points[0 .. self.points.len - 1], self.points[1..]);
            self.point_count -= 1;
        }
        self.points[self.point_count] = .{
            .request = self.usage.requests,
            .idx = c.int(item.step_index),
            .at = at,
            .model = entry.key_ptr.*,
            .context = if (!compact and vals[0] != null and vals[1] != null) vals[0].? +| vals[1].? else null,
            .compact = compact,
            // A real zero and an unknown value are different answers; both
            // survive because the value is an optional integer.
            .usage = vals,
        };
        self.point_count += 1;
    }
    /// Log usage for one step, searched newest-first inside the bounded 120-point
    /// ring. Deliberate limit: a step older than the window is *not* completed —
    /// callers keep whatever SQLite reported instead of borrowing another
    /// request's numbers (null stays unknown, a real zero stays zero).
    fn usageForStep(self: *const Transcript, step_idx: i64) ?[3]?i64 {
        var i = self.point_count;
        while (i > 0) {
            i -= 1;
            const point = self.points[i];
            if (point.compact) continue;
            if (point.idx) |idx| {
                if (idx == step_idx) return point.usage;
            }
        }
        return null;
    }
    fn modelForStep(self: *const Transcript, step_idx: i64) ?[]const u8 {
        var i = self.point_count;
        while (i > 0) {
            i -= 1;
            const point = self.points[i];
            if (point.compact) continue;
            if (point.idx) |idx| {
                if (idx == step_idx) return if (point.model.len > 0) point.model else null;
            }
        }
        return null;
    }
    fn recordPrefixBytes(self: *Transcript, data: []const u8) !void {
        var pos: usize = 0;
        while (pos < data.len) {
            const space = chunk_size - self.cur_chunk_len;
            const take = @min(space, data.len - pos);
            self.cur_chunk_hash.update(data[pos .. pos + take]);
            self.cur_chunk_len += take;
            pos += take;
            if (self.cur_chunk_len == chunk_size) {
                const finalized = self.cur_chunk_hash.final();
                if (self.chunk_hashes.items.len < self.chunk_cap) {
                    try self.chunk_hashes.append(finalized);
                } else {
                    // Past the cap the window rolls: drop the oldest chunk so the
                    // tracked range still ends at the file end. Memory, and the
                    // cost of one verification pass, stay bounded either way.
                    std.mem.copyForwards(u64, self.chunk_hashes.items[0 .. self.chunk_hashes.items.len - 1], self.chunk_hashes.items[1..]);
                    self.chunk_hashes.items[self.chunk_hashes.items.len - 1] = finalized;
                    self.verified_from += chunk_size;
                }
                self.cur_chunk_hash = std.hash.Wyhash.init(0);
                self.cur_chunk_len = 0;
            }
        }
    }
    fn trackedBytes(self: *const Transcript) u64 {
        return self.verified_from + @as(u64, self.chunk_hashes.items.len) * chunk_size + self.cur_chunk_len;
    }
    fn verifyRange(file: std.fs.File, start_pos: u64, len: usize, expected: u64) !bool {
        var buf: [chunk_size]u8 = undefined;
        var h = std.hash.Wyhash.init(0);
        var done: usize = 0;
        while (done < len) {
            const want = @min(len - done, buf.len);
            const got = try file.preadAll(buf[0..want], start_pos + done);
            if (got != want) return false;
            h.update(buf[0..want]);
            done += got;
        }
        return h.final() == expected;
    }
    fn verifyChunk(self: *Transcript, file: std.fs.File, idx: usize) !bool {
        return verifyRange(file, self.verified_from + @as(u64, idx) * chunk_size, chunk_size, self.chunk_hashes.items[idx]);
    }
    /// Re-read part of the tracked prefix. Runs on every poll, not only when the
    /// file grew: an edit that lands while nobody is appending still has to be
    /// corrected, and the rotating scrub is what eventually reaches it.
    fn prefixUnchanged(self: *Transcript, file: std.fs.File, thorough: bool) !bool {
        if (self.offset != self.trackedBytes()) return false;
        if (self.cur_chunk_len > 0) {
            var copy = self.cur_chunk_hash;
            if (!try verifyRange(file, self.offset - self.cur_chunk_len, self.cur_chunk_len, copy.final())) return false;
        }
        const n = self.chunk_hashes.items.len;
        if (n == 0) return true;
        if (thorough and self.offset <= full_verify_limit) {
            for (0..n) |idx| {
                if (!try self.verifyChunk(file, idx)) return false;
            }
            return true;
        }
        var scrub_budget = @max(1, verify_budget_bytes / chunk_size);
        if (thorough) {
            // A concurrent rewrite is most likely to touch the head, the middle
            // or the freshest data, so check those first.
            for ([_]usize{ 0, n / 2, n - 1 }) |idx| {
                if (!try self.verifyChunk(file, idx)) return false;
            }
            // Still advance the rotating scrub once per pass, otherwise a log
            // that keeps appending would never look anywhere else.
            scrub_budget = 1;
        }
        while (scrub_budget > 0) : (scrub_budget -= 1) {
            const idx = self.scrub_cursor % n;
            self.scrub_cursor +%= 1;
            if (!try self.verifyChunk(file, idx)) return false;
        }
        return true;
    }
    fn update(self: *Transcript, path: []const u8) !void {
        const file = try std.fs.cwd().openFile(path, .{});
        defer file.close();
        const st = try file.stat();
        const replaced = !c.eq(self.path, path) or self.identity.inode != st.inode or st.size < self.offset;
        const changed = st.mtime != self.identity.mtime or st.ctime != self.identity.ctime or st.size != self.identity.size;
        // Growth alone does not prove append-only writes: verify prefix chunks
        // (exhaustively up to 512 KiB, and sampled + rotating scrub beyond).
        // The check also runs while the file looks untouched, otherwise a block
        // edited just before the log went quiet would never be re-read.
        var rescan = replaced;
        if (!rescan and (changed or self.identity.exists)) {
            if (!try self.prefixUnchanged(file, changed)) rescan = true;
        }
        if (rescan) {
            self.reloads += 1;
            self.reset();
            self.path = try self.arena.allocator().dupe(u8, path);
        }
        try file.seekTo(self.offset);
        var limited = std.io.limitedReader(file.reader(), st.size - self.offset);
        var buffered = std.io.bufferedReader(limited.reader());
        var line = std.ArrayList(u8).init(std.heap.c_allocator);
        defer line.deinit();
        var line_arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
        defer line_arena.deinit();
        while (true) {
            buffered.reader().readUntilDelimiterArrayList(&line, '\n', 16 * 1024 * 1024) catch |err| {
                if (err == error.EndOfStream) break;
                return err;
            };
            try self.recordPrefixBytes(line.items);
            try self.recordPrefixBytes("\n");
            const item = std.json.parseFromSlice(TranscriptRow, line_arena.allocator(), line.items, .{ .allocate = .alloc_always, .ignore_unknown_fields = true }) catch {
                if (std.mem.trim(u8, line.items, " \t\r").len > 0) {
                    self.corrupt_lines += 1;
                }
                self.offset += line.items.len + 1;
                _ = line_arena.reset(.free_all);
                continue;
            };
            try self.ingest(item.value);
            self.offset += line.items.len + 1;
            _ = line_arena.reset(.free_all);
        }
        self.identity = .{ .inode = st.inode, .size = st.size, .mtime = st.mtime, .ctime = st.ctime, .exists = true };
    }
};
const Gen = struct {
    idx: i64,
    input: ?i64 = null,
    cached: ?i64 = null,
    written: ?i64 = null,
    output: ?i64 = null,
    /// Protobuf `chat` field 11 is TTFT; field 12 (`duration`) is streaming generation duration.
    ttft: ?f64 = null,
    duration: ?f64 = null,
    speed: ?f64 = null,
    model: []const u8 = "",
    /// Protobuf `chat(1) -> chatStartMetadata(9) -> contextWindowMetadata(10)`:
    /// field 4 is `maxContextTokens`, field 1 is `estimatedTokensUsed`.
    max_context: ?i64 = null,
    est_context: ?i64 = null,
};
fn generation(idx: i64, raw: []const u8, parse_context_window: bool) ?Gen {
    const chat = c.bytes(raw, 1) orelse return null;
    if (chat.len == 0) return null;
    var out: Gen = .{ .idx = idx };
    if (c.bytes(chat, 4)) |u| {
        out.input = c.number(u, 2) orelse c.number(u, 1);
        out.cached = c.number(u, 5);
        out.written = c.number(u, 4);
        out.output = c.number(u, 3);
    }
    out.ttft = c.duration(c.bytes(chat, 11));
    out.duration = c.duration(c.bytes(chat, 12));
    if (out.duration) |d| {
        if (d >= 0.1 and (out.output orelse 0) > 0) {
            const speed = @as(f64, @floatFromInt(out.output.?)) / d;
            if (speed > 0 and speed < 1000) {
                out.speed = speed;
            }
        }
    }
    const name = std.mem.trim(u8, c.bytes(chat, 19) orelse "", " \r\n\t");
    var valid = true;
    for (name) |ch| {
        if (ch < 32 or ch >= 127) valid = false;
    }
    if (valid) out.model = name;
    if (parse_context_window) {
        if (c.bytes(chat, 9)) |start_meta| {
            if (c.bytes(start_meta, 10)) |cwm| {
                if (c.number(cwm, 4)) |max_ctx| {
                    if (max_ctx > 0) out.max_context = max_ctx;
                }
                if (c.number(cwm, 1)) |est_ctx| {
                    if (est_ctx > 0) out.est_context = est_ctx;
                }
            }
        }
    }
    return out;
}
const Speed = struct { tokens: f64 = 0, seconds: f64 = 0, samples: i64 = 0 };
/// Why the conversation database did or did not provide numbers. "No data" and
/// "could not read" look identical in the panel unless we say which it was.
pub const DbState = enum { ok, empty, missing, locked, unreadable, corrupt };
pub const TranscriptState = enum { ok, missing, failed };
pub const QuotaState = enum { ok, stale, missing, unreadable, disabled };

const DbResult = struct {
    state: DbState = .ok,
    readable: bool = false,
    latest_mtime_sec: ?f64 = null,
    latest: ?Gen = null,
    history: [12]Gen = undefined,
    count: usize = 0,
    speeds: std.StringArrayHashMap(Speed),
    usage: ?[4]?i64 = null,
    /// Step index the usage above belongs to, so the log can complete the same
    /// request without borrowing numbers from another one.
    usage_idx: ?i64 = null,
    live: bool = false,
    live_idx: ?i64 = null,
    live_type: ?i64 = null,
    /// Newest row in `steps`, whether active or finished.
    newest_idx: ?i64 = null,
    newest_type: ?i64 = null,
    newest_status: ?i64 = null,
    /// The active row is older than a finished step; only keep it live while
    /// its streamed text still grows (see the residue guard in snapshot()).
    live_behind: bool = false,
    status: ?i64 = null,
    chars: ?i64 = null,
    cpt: f64 = 1.4,
    fn init(a: A) DbResult {
        return .{ .speeds = std.StringArrayHashMap(Speed).init(a) };
    }
};
fn stepUsage(raw: []const u8) ?[4]?i64 {
    const u = c.bytes(raw, 9) orelse return null;
    const i = c.number(u, 2);
    const o = c.number(u, 3);
    const w = c.number(u, 4);
    const r = c.number(u, 5);
    if (i == null and o == null and w == null and r == null) return null;
    return .{ i, r, o, w };
}
fn fileUri(a: A, path: []const u8, query: []const u8) ![:0]const u8 {
    var out = std.ArrayList(u8).init(a);
    try out.appendSlice(if (std.mem.startsWith(u8, path, "/")) "file://" else "file:///");
    for (path) |ch| {
        const byte: u8 = if (builtin.os.tag == .windows and ch == '\\') '/' else ch;
        switch (byte) {
            '%' => try out.appendSlice("%25"),
            '?' => try out.appendSlice("%3F"),
            '#' => try out.appendSlice("%23"),
            else => try out.append(byte),
        }
    }
    try out.append('?');
    try out.appendSlice(query);
    return out.toOwnedSliceSentinel(0);
}
fn tryOpenDb(a: A, target: [:0]const u8, flags: c_int, err_out: *c_int) ?*anyopaque {
    err_out.* = 0;
    var db: ?*anyopaque = null;
    if (sqlite3_open_v2(target, &db, flags, null) != 0) {
        if (db != null) {
            err_out.* = sqlite3_errcode(db);
            _ = sqlite3_close(db);
        }
        return null;
    }
    _ = sqlite3_busy_timeout(db, 100);
    var sanity = Query.init(a, db, "PRAGMA query_only=ON") catch {
        err_out.* = sqlite3_errcode(db);
        _ = sqlite3_close(db);
        return null;
    };
    _ = sanity.next() catch {
        err_out.* = sqlite3_errcode(db);
        sanity.deinit();
        _ = sqlite3_close(db);
        return null;
    };
    sanity.deinit();
    var tables = Query.init(a, db, "SELECT name FROM sqlite_master LIMIT 1") catch {
        err_out.* = sqlite3_errcode(db);
        _ = sqlite3_close(db);
        return null;
    };
    _ = tables.next() catch {
        err_out.* = sqlite3_errcode(db);
        tables.deinit();
        _ = sqlite3_close(db);
        return null;
    };
    tables.deinit();
    return db;
}
fn isWalHeader(path: []const u8) bool {
    const file = std.fs.cwd().openFile(path, .{}) catch return false;
    defer file.close();
    var hdr: [20]u8 = undefined;
    const len = file.readAll(&hdr) catch return false;
    return len == hdr.len and (hdr[18] == 2 or hdr[19] == 2);
}
const OpenOutcome = struct { db: ?*anyopaque = null, state: DbState = .ok };
fn openReadOnlyDb(a: A, path: []const u8) !OpenOutcome {
    var err: c_int = 0;
    // Prefer plain mode=ro so in-flight WAL updates remain visible.
    if (tryOpenDb(a, try a.dupeZ(u8, path), 1, &err)) |db| return .{ .db = db };
    // Never bypass an active SQLITE_BUSY (5) / SQLITE_LOCKED (6) lock with immutable=1.
    const primary = err & 0xff;
    if (primary == 5 or primary == 6) return .{ .state = .locked };
    // Closed WAL databases with no active -wal/-shm reject mode=ro because
    // SQLite cannot create -shm read-only; immutable=1 is safe when -wal is absent/empty.
    const wal_sig = c.sig(try c.fmt(a, "{s}-wal", .{path}));
    if ((wal_sig.exists and wal_sig.size > 0) or !isWalHeader(path)) return .{ .state = .unreadable };
    const db = tryOpenDb(a, try fileUri(a, path, "immutable=1"), 0x41, &err);
    return .{ .db = db, .state = if (db != null) .ok else .unreadable };
}
fn classifySqliteErr(db: ?*anyopaque, lock_error: *bool, query_error: *bool) void {
    const primary = sqlite3_errcode(db) & 0xff;
    if (primary == 5 or primary == 6) {
        lock_error.* = true;
    } else {
        query_error.* = true;
    }
}
const max_full_gen_rows: usize = 512;
const max_summary_gen_rows: usize = 40;
/// Max step distance behind `newest_idx` for a `status == 9` approval row
/// to count as live. Covers parallel tool bursts beyond LIMIT 8 while
/// preventing ancient leftover rows from pinning a session forever and
/// bounding PK scans if `idx_steps_status` is absent.
const max_approval_lookback_steps: i64 = 64;
/// Max wall-clock age of the DB/WAL mtime for an approval row to stay live,
/// preventing crashed sessions from remaining pinned indefinitely.
const max_approval_age_sec: f64 = 24.0 * 3600.0;

fn foldGenSpeed(a: A, map: *std.StringArrayHashMap(Speed), rec: Gen) !void {
    if (rec.model.len > 0 and rec.speed != null and (rec.output orelse 0) > 0) {
        const key = c.modelKey(rec.model);
        const entry = try map.getOrPut(key);
        if (!entry.found_existing) {
            entry.key_ptr.* = try a.dupe(u8, key);
            entry.value_ptr.* = .{};
        }
        entry.value_ptr.tokens += @floatFromInt(rec.output.?);
        entry.value_ptr.seconds += @as(f64, @floatFromInt(rec.output.?)) / rec.speed.?;
        entry.value_ptr.samples += 1;
    }
}

const SealedGen = struct {
    gen: Gen,
    model_buf: [128]u8 = undefined,
    model_len: usize = 0,

    fn fromGen(rec: Gen) SealedGen {
        var copy = rec;
        var out: SealedGen = .{ .gen = undefined };
        const len = @min(rec.model.len, out.model_buf.len);
        if (len > 0) @memcpy(out.model_buf[0..len], rec.model[0..len]);
        out.model_len = len;
        copy.model = "";
        out.gen = copy;
        return out;
    }
    fn modelSlice(self: *const SealedGen) []const u8 {
        return self.model_buf[0..self.model_len];
    }
};

const GenCache = struct {
    arena: std.heap.ArenaAllocator = std.heap.ArenaAllocator.init(std.heap.c_allocator),
    sealed_speeds: std.StringArrayHashMap(Speed) = std.StringArrayHashMap(Speed).init(std.heap.c_allocator),
    sealed_history: [11]SealedGen = undefined,
    sealed_history_count: usize = 0,
    head: ?Gen = null,
    head_model_buf: [128]u8 = undefined,
    head_model_len: usize = 0,
    valid: bool = false,
    has_head: bool = false,
    summary_only: bool = false,
    inode: std.fs.File.INode = 0,
    row_count: i64 = 0,
    latest_idx: i64 = 0,
    latest_hash: u64 = 0,
    full_scans: u64 = 0,
    last_rows_scanned: u64 = 0,

    fn init() GenCache {
        return .{};
    }
    fn deinit(self: *GenCache) void {
        self.sealed_speeds.deinit();
        self.arena.deinit();
    }
    fn reset(self: *GenCache) void {
        self.sealed_speeds.clearRetainingCapacity();
        _ = self.arena.reset(.free_all);
        self.sealed_history_count = 0;
        self.head = null;
        self.head_model_len = 0;
        self.valid = false;
        self.has_head = false;
        self.summary_only = false;
        self.inode = 0;
        self.row_count = 0;
        self.latest_idx = 0;
        self.latest_hash = 0;
    }
    fn setHead(self: *GenCache, rec: Gen) void {
        var copy = rec;
        const len = @min(rec.model.len, self.head_model_buf.len);
        if (len > 0) @memcpy(self.head_model_buf[0..len], rec.model[0..len]);
        self.head_model_len = len;
        copy.model = "";
        self.head = copy;
        self.has_head = true;
    }
    fn prependSealedHistory(self: *GenCache, rec: Gen) void {
        const sealed = SealedGen.fromGen(rec);
        if (self.sealed_history_count < self.sealed_history.len) {
            std.mem.copyBackwards(SealedGen, self.sealed_history[1 .. self.sealed_history_count + 1], self.sealed_history[0..self.sealed_history_count]);
            self.sealed_history[0] = sealed;
            self.sealed_history_count += 1;
        } else {
            std.mem.copyBackwards(SealedGen, self.sealed_history[1..self.sealed_history.len], self.sealed_history[0 .. self.sealed_history.len - 1]);
            self.sealed_history[0] = sealed;
        }
    }
    fn appendSealedHistory(self: *GenCache, rec: Gen) void {
        if (self.sealed_history_count < self.sealed_history.len) {
            self.sealed_history[self.sealed_history_count] = SealedGen.fromGen(rec);
            self.sealed_history_count += 1;
        }
    }
    fn materialize(self: *const GenCache, a: A, out: *DbResult) !void {
        out.count = 0;
        out.latest = null;
        out.speeds.clearRetainingCapacity();
        var it = self.sealed_speeds.iterator();
        while (it.next()) |entry| {
            const key = try a.dupe(u8, entry.key_ptr.*);
            try out.speeds.put(key, entry.value_ptr.*);
        }
        if (self.head) |h| {
            var copy = h;
            copy.model = try a.dupe(u8, self.head_model_buf[0..self.head_model_len]);
            out.history[0] = copy;
            out.count = 1;
            out.latest = copy;
            try foldGenSpeed(a, &out.speeds, copy);
        }
        const take = @min(self.sealed_history_count, out.history.len - out.count);
        for (self.sealed_history[0..take]) |*entry| {
            var copy = entry.gen;
            copy.model = try a.dupe(u8, entry.modelSlice());
            out.history[out.count] = copy;
            out.count += 1;
            if (out.latest == null) out.latest = copy;
        }
    }
};

fn readDb(a: A, path: []const u8, summary_only: bool) !DbResult {
    return readDbWithCache(a, path, summary_only, null, 0);
}
fn readDbWithCache(a: A, path: []const u8, summary_only: bool, gen_cache_opt: ?*GenCache, db_inode: std.fs.File.INode) !DbResult {
    var out = DbResult.init(a);
    if (!c.sig(path).exists) {
        out.state = .missing;
        return out;
    }
    const opened = try openReadOnlyDb(a, path);
    const db = opened.db orelse {
        out.state = opened.state;
        return out;
    };
    defer _ = sqlite3_close(db);
    out.readable = true;
    var lock_error = false;
    var query_error = false;
    var corrupt_rows = false;
    var has_gen_table = false;
    var has_steps_table = false;
    var other_table_count: usize = 0;
    if (Query.init(a, db, "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")) |tq| {
        defer tq.deinit();
        while (true) {
            const has_row = tq.next() catch {
                classifySqliteErr(db, &lock_error, &query_error);
                break;
            };
            if (!has_row) break;
            const tname = tq.blob(0);
            if (c.eq(tname, "gen_metadata")) {
                has_gen_table = true;
            } else if (c.eq(tname, "steps")) {
                has_steps_table = true;
            } else {
                other_table_count += 1;
            }
        }
    } else |_| {
        classifySqliteErr(db, &lock_error, &query_error);
    }
    if (has_gen_table) {
        const limit: usize = if (summary_only) max_summary_gen_rows else max_full_gen_rows;
        if (gen_cache_opt) |gc| {
            var probed = false;
            var row_count: i64 = 0;
            var has_latest_row = false;
            var latest_idx: i64 = 0;
            var latest_blob: []const u8 = "";
            var probe_arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
            defer probe_arena.deinit();
            const pa = probe_arena.allocator();

            if (Query.init(a, db, "SELECT COUNT(*) FROM gen_metadata WHERE data IS NOT NULL")) |cq| {
                defer cq.deinit();
                if (cq.next() catch blk: {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break :blk false;
                }) {
                    row_count = cq.integer(0) orelse 0;
                    probed = true;
                }
            } else |_| {
                classifySqliteErr(db, &lock_error, &query_error);
            }

            if (probed and row_count > 0) {
                if (Query.init(a, db, "SELECT idx,data FROM gen_metadata WHERE data IS NOT NULL ORDER BY idx DESC LIMIT 1")) |lq| {
                    defer lq.deinit();
                    if (lq.next() catch blk: {
                        classifySqliteErr(db, &lock_error, &query_error);
                        break :blk false;
                    }) {
                        if (lq.integer(0)) |lidx| {
                            latest_idx = lidx;
                            latest_blob = try pa.dupe(u8, lq.blob(1));
                            has_latest_row = true;
                        }
                    }
                } else |_| {
                    classifySqliteErr(db, &lock_error, &query_error);
                }
            }

            if (probed and !lock_error and !query_error) {
                if (row_count == 0 or !has_latest_row) {
                    gc.reset();
                    gc.valid = true;
                    gc.summary_only = summary_only;
                    gc.inode = db_inode;
                    gc.row_count = 0;
                    gc.last_rows_scanned = 0;
                } else {
                    const latest_hash = std.hash.Wyhash.hash(0, latest_blob);
                    const same_shape = gc.valid and gc.summary_only == summary_only and gc.inode == db_inode;
                    var handled = false;

                    // Case 1: exact hit (no gen_metadata changes).
                    if (same_shape and gc.row_count == row_count and gc.latest_idx == latest_idx and gc.latest_hash == latest_hash) {
                        gc.last_rows_scanned = 0;
                        try gc.materialize(a, &out);
                        handled = true;
                    }
                    // Case 2: in-place update of latest row only.
                    else if (same_shape and gc.has_head and gc.row_count == row_count and gc.latest_idx == latest_idx) {
                        if (generation(latest_idx, latest_blob, true)) |rec| {
                            gc.setHead(rec);
                            gc.latest_hash = latest_hash;
                            gc.last_rows_scanned = 1;
                            try gc.materialize(a, &out);
                            handled = true;
                        }
                    }
                    // Case 3: monotonic append in full mode.
                    else if (same_shape and !summary_only and !gc.summary_only and gc.has_head and row_count > gc.row_count and latest_idx > gc.latest_idx) {
                        const inc_sql = try c.fmt(pa, "SELECT idx,data FROM gen_metadata WHERE data IS NOT NULL AND idx >= {d} ORDER BY idx DESC LIMIT {d}", .{ gc.latest_idx, max_full_gen_rows });
                        if (Query.init(pa, db, inc_sql)) |iq| {
                            defer iq.deinit();
                            var raw_rows: usize = 0;
                            var saw_prev_latest = false;
                            var oldest_idx: i64 = latest_idx;
                            var parsed_rows = std.ArrayList(Gen).init(pa);
                            while (true) {
                                const has_row = iq.next() catch {
                                    classifySqliteErr(db, &lock_error, &query_error);
                                    break;
                                };
                                if (!has_row) break;
                                raw_rows += 1;
                                const ridx = iq.integer(0) orelse continue;
                                oldest_idx = ridx;
                                if (ridx == gc.latest_idx) saw_prev_latest = true;
                                if (generation(ridx, iq.blob(1), parsed_rows.items.len == 0)) |parsed| {
                                    var p = parsed;
                                    p.model = try pa.dupe(u8, parsed.model);
                                    try parsed_rows.append(p);
                                }
                            }
                            if (!lock_error and !query_error and saw_prev_latest and (raw_rows < max_full_gen_rows or oldest_idx == gc.latest_idx) and parsed_rows.items.len > 0) {
                                const new_head = parsed_rows.items[0];
                                const tail = parsed_rows.items[1..];
                                // Fold newly sealed rows (previous head + any intermediate rows) oldest-first.
                                var ti = tail.len;
                                while (ti > 0) : (ti -= 1) {
                                    const sealed_rec = tail[ti - 1];
                                    try foldGenSpeed(gc.arena.allocator(), &gc.sealed_speeds, sealed_rec);
                                    gc.prependSealedHistory(sealed_rec);
                                }
                                gc.setHead(new_head);
                                gc.row_count = row_count;
                                gc.latest_idx = latest_idx;
                                gc.latest_hash = latest_hash;
                                gc.last_rows_scanned = raw_rows;
                                try gc.materialize(a, &out);
                                handled = true;
                            }
                        } else |_| {
                            classifySqliteErr(db, &lock_error, &query_error);
                        }
                    }

                    // Case 4: cold load or fallback bounded reload.
                    if (!handled and !lock_error and !query_error) {
                        gc.reset();
                        gc.full_scans += 1;
                        const cold_sql = try c.fmt(pa, "SELECT idx,data FROM gen_metadata WHERE data IS NOT NULL ORDER BY idx DESC LIMIT {d}", .{limit});
                        if (Query.init(pa, db, cold_sql)) |q| {
                            defer q.deinit();
                            var gen_rows: usize = 0;
                            var gen_parsed: usize = 0;
                            while (true) {
                                const has_row = q.next() catch {
                                    classifySqliteErr(db, &lock_error, &query_error);
                                    break;
                                };
                                if (!has_row) break;
                                gen_rows += 1;
                                const rec = generation(q.integer(0) orelse continue, q.blob(1), !gc.has_head) orelse continue;
                                gen_parsed += 1;
                                if (!gc.has_head) {
                                    gc.setHead(rec);
                                } else {
                                    gc.appendSealedHistory(rec);
                                    try foldGenSpeed(gc.arena.allocator(), &gc.sealed_speeds, rec);
                                }
                            }
                            gc.last_rows_scanned = gen_rows;
                            if (gen_rows > 0 and gen_parsed == 0) {
                                corrupt_rows = true;
                                gc.valid = false;
                            } else if (!lock_error and !query_error) {
                                gc.valid = true;
                                gc.summary_only = summary_only;
                                gc.inode = db_inode;
                                gc.row_count = row_count;
                                gc.latest_idx = latest_idx;
                                gc.latest_hash = latest_hash;
                                try gc.materialize(a, &out);
                            }
                        } else |_| {
                            classifySqliteErr(db, &lock_error, &query_error);
                        }
                    }
                }
            }
        } else {
            const sql = try c.fmt(a, "SELECT idx,data FROM gen_metadata WHERE data IS NOT NULL ORDER BY idx DESC LIMIT {d}", .{limit});
            if (Query.init(a, db, sql)) |q| {
                defer q.deinit();
                var gen_rows: usize = 0;
                var gen_parsed: usize = 0;
                while (true) {
                    const has_row = q.next() catch {
                        classifySqliteErr(db, &lock_error, &query_error);
                        break;
                    };
                    if (!has_row) break;
                    gen_rows += 1;
                    var rec = generation(q.integer(0) orelse continue, q.blob(1), out.latest == null) orelse continue;
                    gen_parsed += 1;
                    if (out.count < 12) {
                        rec.model = try a.dupe(u8, rec.model);
                        out.history[out.count] = rec;
                        out.count += 1;
                        if (out.latest == null) out.latest = rec;
                    }
                    try foldGenSpeed(a, &out.speeds, rec);
                }
                // Rows that exist but cannot be decoded are damage, not an empty
                // conversation: reporting `empty` would hide a broken database.
                // Partially readable history stays usable, only a fully undecodable
                // table is called corrupt.
                if (gen_rows > 0 and gen_parsed == 0) corrupt_rows = true;
            } else |_| {
                classifySqliteErr(db, &lock_error, &query_error);
            }
        }
    }
    var metadata: ?[]const u8 = null;
    var order: []const u8 = "rowid";
    var payload: ?[]const u8 = null;
    var has_data = false;
    var has_idx = false;
    var has_status = false;
    var has_type = false;
    if (has_steps_table) {
        if (Query.init(a, db, "PRAGMA table_info(steps)")) |cols| {
            defer cols.deinit();
            while (true) {
                const has_row = cols.next() catch {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break;
                };
                if (!has_row) break;
                const name = cols.blob(1);
                if (c.eq(name, "metadata")) metadata = "metadata";
                if (c.eq(name, "data")) has_data = true;
                if (c.eq(name, "idx")) {
                    order = "idx";
                    has_idx = true;
                }
                if (c.eq(name, "step_idx") and !has_idx) order = "step_idx";
                if (c.eq(name, "step_payload")) payload = "step_payload";
                if (c.eq(name, "status")) has_status = true;
                if (c.eq(name, "step_type")) has_type = true;
            }
        } else |_| {
            classifySqliteErr(db, &lock_error, &query_error);
        }
        if (metadata == null and has_data) metadata = "data";
        if (payload == null) payload = metadata;
        if (metadata == null and payload == null) query_error = true;
    } else if (!has_gen_table and other_table_count > 0) {
        query_error = true;
    }
    if (metadata) |col| {
        const sql = try c.fmt(a, "SELECT {s},{s} FROM steps WHERE {s} IS NOT NULL ORDER BY {s} DESC LIMIT 40", .{ order, col, col, order });
        if (Query.init(a, db, sql)) |q| {
            defer q.deinit();
            while (true) {
                const has_row = q.next() catch {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break;
                };
                if (!has_row) break;
                if (stepUsage(q.blob(1))) |u| {
                    if (u[0] != null or u[1] != null or u[3] != null) {
                        out.usage = u;
                        out.usage_idx = q.integer(0);
                        break;
                    }
                    if (out.usage == null) {
                        out.usage = u;
                        out.usage_idx = q.integer(0);
                    }
                }
            }
        } else |_| {
            classifySqliteErr(db, &lock_error, &query_error);
        }
    }
    if (payload != null and has_status) {
        const sql = try c.fmt(a, "SELECT {s},status,{s},{s} FROM steps ORDER BY {s} DESC LIMIT 8", .{ order, payload.?, if (has_type) "step_type" else "NULL", order });
        if (Query.init(a, db, sql)) |q| {
            defer q.deinit();
            while (true) {
                const has_row = q.next() catch {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break;
                };
                if (!has_row) break;
                const row_idx = q.integer(0);
                const status = q.integer(1) orelse 0;
                const row_type = q.integer(3);
                if (out.newest_idx == null) {
                    out.newest_idx = row_idx;
                    out.newest_status = status;
                    out.newest_type = row_type;
                }
                if (status != session.step_status_running and status != session.step_status_streaming and status != session.step_status_pending and status != session.step_status_waiting_approval) continue;
                // A finished or parallel running step can sit above a step
                // blocked on approval (status == 9); keep scanning for 9 and
                // let it win immediately.
                if (status == session.step_status_waiting_approval) {
                    out.live = true;
                    out.live_idx = row_idx;
                    out.status = session.step_status_waiting_approval;
                    out.live_type = row_type;
                    out.chars = null;
                    out.live_behind = out.newest_idx != null and row_idx != null and out.newest_idx.? > row_idx.?;
                    break;
                }
                if (!out.live) {
                    out.live = true;
                    out.live_idx = row_idx;
                    out.status = status;
                    out.live_type = row_type;
                    out.chars = c.chars(q.blob(2));
                    out.live_behind = out.newest_idx != null and row_idx != null and out.newest_idx.? > row_idx.?;
                }
            }
        } else |_| {
            classifySqliteErr(db, &lock_error, &query_error);
        }
        if (out.status != session.step_status_waiting_approval and out.newest_idx != null) {
            const min_idx = std.math.sub(i64, out.newest_idx.?, max_approval_lookback_steps) catch std.math.minInt(i64);
            const approve_sql = try c.fmt(a, "SELECT {s},status,{s},{s} FROM steps WHERE status = {d} AND {s} >= {d} ORDER BY {s} DESC LIMIT 1", .{ order, payload.?, if (has_type) "step_type" else "NULL", session.step_status_waiting_approval, order, min_idx, order });
            if (Query.init(a, db, approve_sql)) |q| {
                defer q.deinit();
                const has_row = q.next() catch blk: {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break :blk false;
                };
                if (has_row) {
                    const row_idx = q.integer(0);
                    out.live = true;
                    out.live_idx = row_idx;
                    out.status = session.step_status_waiting_approval;
                    out.live_type = q.integer(3);
                    out.chars = null;
                    out.live_behind = out.newest_idx != null and row_idx != null and out.newest_idx.? > row_idx.?;
                }
            } else |_| {
                classifySqliteErr(db, &lock_error, &query_error);
            }
        }
    }
    if (out.live and metadata != null and payload != null) {
        const sql = try c.fmt(a, "SELECT {s},{s} FROM steps WHERE {s} IS NOT NULL ORDER BY {s} DESC LIMIT 24", .{ payload.?, metadata.?, metadata.?, order });
        if (Query.init(a, db, sql)) |q| {
            defer q.deinit();
            var chars: f64 = 0;
            var tokens: f64 = 0;
            while (true) {
                const has_row = q.next() catch {
                    classifySqliteErr(db, &lock_error, &query_error);
                    break;
                };
                if (!has_row) break;
                const u = stepUsage(q.blob(1)) orelse continue;
                const out_tok = u[2] orelse continue;
                if (out_tok <= 0) continue;
                const count = c.chars(q.blob(0)) orelse continue;
                if (count <= 0) continue;
                chars += @floatFromInt(count);
                tokens += @floatFromInt(out_tok);
            }
            if (chars > 0 and tokens > 0) out.cpt = std.math.clamp(chars / tokens, 0.4, 6);
        } else |_| {
            classifySqliteErr(db, &lock_error, &query_error);
        }
    }
    if (lock_error) {
        out.state = .locked;
    } else if (query_error) {
        out.state = .unreadable;
    } else if (corrupt_rows) {
        out.state = .corrupt;
    } else if (out.count == 0 and out.usage == null and !out.live) {
        // Opened and queried fine, but this conversation has no usable rows yet
        // (e.g. the turn has not produced a finished step). That is not a failure.
        out.state = .empty;
    }
    return out;
}
pub const Config = struct { root: []const u8, data: []const u8, quota: []const u8, settings: []const u8 };
const StopScope = struct {
    /// The Stop still describes the live row on screen, so suppress it.
    covers_live: bool = true,
    /// The Stop still describes the current round, so it may paint a chip.
    current: bool = true,
};
const LiveSlot = struct {
    id: [36]u8 = @splat(0),
    step: ?i64 = null,
    samples: [5]struct { at: f64, chars: i64 } = undefined,
    sample_count: usize = 0,
    growth_at: f64 = 0,
    growth_chars: ?i64 = null,
    growth_seen: bool = false,
    /// Timestamp of the Stop hook last accounted for, the step index that was
    /// live when it arrived, and the streamed length at that moment. A newer
    /// index — or text that grew afterwards — is a new stream, not leftover.
    stop_at: ?f64 = null,
    stop_step: ?i64 = null,
    stop_chars: ?i64 = null,
    /// The active row the baseline belongs to. A different active row cannot be
    /// the one the Stop ended, so it is a new stream even if it is shorter.
    stop_row: ?i64 = null,
    last_used: f64 = 0,
};

const DbCacheSlot = struct {
    arena: std.heap.ArenaAllocator = std.heap.ArenaAllocator.init(std.heap.c_allocator),
    gen_cache: GenCache = GenCache.init(),
    id: [36]u8 = @splat(0),
    db_sig: c.Sig = .{},
    wal_sig: c.Sig = .{},
    db: ?DbResult = null,
    summary_only: bool = false,
    last_used: u64 = 0,
};

const TranscriptCacheSlot = struct {
    transcript: Transcript = Transcript.init(),
    last_used: u64 = 0,
};

// One primary conversation plus the notch's eight additional probes.
const cached_conversations = 9;

const Recent = struct { id: [36]u8, at: i128 };
const SummaryMeta = struct {
    title: []const u8 = "",
    status: []const u8 = "",
    agent_name: []const u8 = "",
    parent_id: []const u8 = "",
    nesting_depth: i64 = 0,
    not_fully_idle: bool = false,
    fn isSubagent(self: SummaryMeta) bool {
        return self.parent_id.len > 0 or self.nesting_depth > 0;
    }
    fn isSummaryActive(self: SummaryMeta) bool {
        return c.eq(self.status, "CASCADE_RUN_STATUS_RUNNING") or self.not_fully_idle;
    }
};
const max_recent_cache = 40;
const max_recent_output = 15;
const max_bg_probes = 8;

pub const Runtime = struct {
    // Brief queries omit transcript statistics and bound database history reads.
    summary_only: bool = false,
    include_shared: bool = true,
    transcripts: [cached_conversations]TranscriptCacheSlot = [_]TranscriptCacheSlot{.{}} ** cached_conversations,
    transcript_clock: u64 = 0,
    // Bounded multi-slot LRU DB cache so probing multiple conversations per poll
    // does not evict unchanged inactive/completed conversations.
    db_cache: [cached_conversations]DbCacheSlot = [_]DbCacheSlot{.{}} ** cached_conversations,
    db_clock: u64 = 0,
    // Cached top candidate conversations from directory scan, refreshed on dir
    // mtime change or low-frequency fallback interval.
    recent_cache: [max_recent_cache]Recent = undefined,
    recent_cache_count: usize = 0,
    recent_dir_sig: c.Sig = .{},
    recent_scan_at: f64 = 0,
    recent_cache_valid: bool = false,
    live_slots: [cached_conversations]LiveSlot = [_]LiveSlot{.{}} ** cached_conversations,
    settings: settings_mod.Settings = .{},
    settings_sig: c.Sig = .{},
    settings_loaded: bool = false,
    summary_arena: std.heap.ArenaAllocator = std.heap.ArenaAllocator.init(std.heap.c_allocator),
    summary_map: std.StringArrayHashMap(SummaryMeta) = std.StringArrayHashMap(SummaryMeta).init(std.heap.c_allocator),
    summary_path: []const u8 = "",
    summary_db_sig: c.Sig = .{},
    summary_wal_sig: c.Sig = .{},
    summary_loaded: bool = false,
    pub fn deinit(self: *Runtime) void {
        for (&self.transcripts) |*slot| {
            slot.transcript.deinit();
        }
        for (&self.db_cache) |*slot| {
            slot.gen_cache.deinit();
            slot.arena.deinit();
        }
        self.summary_map.deinit();
        self.summary_arena.deinit();
    }
    pub fn summariesFor(self: *Runtime, root: []const u8, peer_root: ?[]const u8, a: A) *const std.StringArrayHashMap(SummaryMeta) {
        const primary = c.join(a, &.{ root, "conversation_summaries.db" }) catch return &self.summary_map;
        const path = blk: {
            if (c.sig(primary).exists) break :blk primary;
            if (peer_root) |pr| {
                const peer = c.join(a, &.{ pr, "conversation_summaries.db" }) catch break :blk primary;
                if (c.sig(peer).exists) break :blk peer;
            }
            break :blk primary;
        };
        const db_sig = c.sig(path);
        const wal_path = c.fmt(a, "{s}-wal", .{path}) catch "";
        const wal_sig = if (wal_path.len > 0) c.sig(wal_path) else c.Sig{};
        if (self.summary_loaded and c.eq(self.summary_path, path) and std.meta.eql(db_sig, self.summary_db_sig) and std.meta.eql(wal_sig, self.summary_wal_sig)) {
            return &self.summary_map;
        }
        self.summary_map.clearRetainingCapacity();
        _ = self.summary_arena.reset(.free_all);
        self.summary_loaded = true;
        self.summary_db_sig = db_sig;
        self.summary_wal_sig = wal_sig;
        self.summary_path = self.summary_arena.allocator().dupe(u8, path) catch "";
        if (!db_sig.exists) return &self.summary_map;
        const opened = openReadOnlyDb(a, path) catch return &self.summary_map;
        const db = opened.db orelse return &self.summary_map;
        defer _ = sqlite3_close(db);
        const sql = "SELECT conversation_id, title, status, agent_name, parent_conversation_id, nesting_depth, not_fully_idle FROM conversation_summaries";
        const q = Query.init(a, db, sql) catch return &self.summary_map;
        defer q.deinit();
        const sa = self.summary_arena.allocator();
        while (true) {
            const has_row = q.next() catch break;
            if (!has_row) break;
            const cid = std.mem.trim(u8, q.blob(0), " \t\r\n");
            if (!c.validId(cid)) continue;
            const key = sa.dupe(u8, cid) catch break;
            const sm: SummaryMeta = .{
                .title = sa.dupe(u8, std.mem.trim(u8, q.blob(1), " \t\r\n")) catch "",
                .status = sa.dupe(u8, std.mem.trim(u8, q.blob(2), " \t\r\n")) catch "",
                .agent_name = sa.dupe(u8, std.mem.trim(u8, q.blob(3), " \t\r\n")) catch "",
                .parent_id = sa.dupe(u8, std.mem.trim(u8, q.blob(4), " \t\r\n")) catch "",
                .nesting_depth = q.integer(5) orelse 0,
                .not_fully_idle = (q.integer(6) orelse 0) != 0,
            };
            self.summary_map.put(key, sm) catch break;
        }
        return &self.summary_map;
    }
    fn transcriptFor(self: *Runtime, path: []const u8) *Transcript {
        self.transcript_clock +%= 1;
        var free_idx: ?usize = null;
        var oldest_idx: usize = 0;
        for (&self.transcripts, 0..) |*slot, idx| {
            if (c.eq(slot.transcript.path, path)) {
                slot.last_used = self.transcript_clock;
                return &slot.transcript;
            }
            if (slot.transcript.path.len == 0 and free_idx == null) free_idx = idx;
            if (slot.last_used < self.transcripts[oldest_idx].last_used) oldest_idx = idx;
        }
        const slot = &self.transcripts[free_idx orelse oldest_idx];
        slot.last_used = self.transcript_clock;
        // update() resets the parser when a slot is reused for a different path.
        return &slot.transcript;
    }
    /// Hot reload: the config is re-read only when the file signature moves, so
    /// a 1 Hz poll costs one stat, not a parse. Saving the file takes effect on
    /// the next poll.
    pub fn settingsFor(self: *Runtime, path: []const u8, a: A) settings_mod.Settings {
        const sig = c.sig(path);
        if (self.settings_loaded and std.meta.eql(sig, self.settings_sig)) return self.settings;
        self.settings_loaded = true;
        self.settings_sig = sig;
        self.settings = if (sig.exists) settings_mod.fromJson(c.readJson(a, path)) else .{};
        return self.settings;
    }
    fn findLiveSlot(self: *const Runtime, id: []const u8) ?*const LiveSlot {
        for (&self.live_slots) |*slot| {
            if (slot.id[0] != 0 and c.eq(&slot.id, id)) return slot;
        }
        return null;
    }
    fn getOrAllocLiveSlot(self: *Runtime, id: []const u8, now: f64) *LiveSlot {
        var free_idx: ?usize = null;
        var oldest_idx: usize = 0;
        for (&self.live_slots, 0..) |*slot, idx| {
            if (slot.id[0] != 0 and c.eq(&slot.id, id)) {
                slot.last_used = now;
                return slot;
            }
            if (slot.id[0] == 0 and free_idx == null) free_idx = idx;
            if (slot.last_used < self.live_slots[oldest_idx].last_used) oldest_idx = idx;
        }
        const chosen = free_idx orelse oldest_idx;
        self.live_slots[chosen] = .{ .last_used = now };
        if (id.len == 36) @memcpy(&self.live_slots[chosen].id, id);
        return &self.live_slots[chosen];
    }
    fn charsIdleSec(self: *const Runtime, id: []const u8, now: f64) ?f64 {
        const slot = self.findLiveSlot(id) orelse return null;
        if (!slot.growth_seen) return null;
        return @max(0, now - slot.growth_at);
    }
    /// A Stop event only speaks for the round it ended. Remember the step that
    /// was live when it arrived; anything newer — a fresh step index, a live
    /// row above that step, or database writes well after the event — is a new
    /// round, even when no PreInvocation was delivered for it.
    fn stopScope(self: *Runtime, id: []const u8, db: *const DbResult, hook_at: ?f64, last_user: ?f64, now: f64) StopScope {
        const at = hook_at orelse return .{};
        const slot = self.getOrAllocLiveSlot(id, now);
        if (slot.stop_at == null or slot.stop_at.? != at) {
            slot.stop_at = at;
            slot.stop_step = slot.step;
            slot.stop_chars = if (db.live) db.chars else null;
            slot.stop_row = if (db.live) db.live_idx else null;
        }
        // The Stop can land while nothing is active; adopt the first row seen
        // afterwards as the baseline row.
        if (slot.stop_row == null and db.live) {
            slot.stop_row = db.live_idx;
            slot.stop_chars = db.chars;
        }
        // Only the *active* row decides whether a new round started. A finished
        // step above it ended before the Stop and must not be mistaken for new
        // activity (that is what resurrected the stream).
        const newer_live = if (!db.live) false else if (slot.stop_step) |stopped|
            // Same process watched this step before the Stop: a higher index is
            // a new round. The stopped step itself has ended, even if a late
            // write lands afterwards.
            (db.live_idx orelse stopped) > stopped
        else blk: {
            // Cold start: no step history, but the baseline remembers which row
            // it belongs to. A different active row is a new stream even when it
            // is shorter than the stopped one — that is exactly what the index
            // comparison does on the warm path.
            if (slot.stop_row) |row| {
                if (db.live_idx) |idx| {
                    if (idx != row) break :blk true;
                }
            }
            if (last_user) |user_at| {
                // Same row: the transcript knows when the user last wrote
                // something. A Stop with no later USER_INPUT means no new round,
                // so an active row is leftover — this also covers the final
                // flush AGY writes a few seconds after the Stop.
                break :blk user_at > at;
            }
            // No usable log evidence: only text that grew after we first looked
            // at the row proves a new stream. A leftover never grows by itself.
            break :blk slot.stop_chars != null and (db.chars orelse 0) > slot.stop_chars.?;
        };
        return .{ .covers_live = !newer_live, .current = !newer_live };
    }
    fn database(self: *Runtime, id: []const u8, path: []const u8, a: A) !DbResult {
        const sig = c.sig(path);
        const wal = c.sig(try c.fmt(a, "{s}-wal", .{path}));
        self.db_clock +%= 1;

        var match_idx: ?usize = null;
        var free_idx: ?usize = null;
        var oldest_idx: usize = 0;
        for (&self.db_cache, 0..) |*slot, idx| {
            if (slot.id[0] != 0 and c.eq(&slot.id, id)) {
                match_idx = idx;
                // Never serve an active live step from cache: streaming state and
                // completion transitions must re-read SQLite on every poll. A
                // transient failure is not cached either, or one locked moment
                // would stick until the file changed again.
                if (slot.db != null and slot.summary_only == self.summary_only and std.meta.eql(sig, slot.db_sig) and std.meta.eql(wal, slot.wal_sig) and slot.db.?.readable and !slot.db.?.live and (slot.db.?.state == .ok or slot.db.?.state == .empty)) {
                    slot.last_used = self.db_clock;
                    return slot.db.?;
                }
                break;
            }
            if (slot.id[0] == 0 and free_idx == null) free_idx = idx;
            if (slot.last_used < self.db_cache[oldest_idx].last_used) oldest_idx = idx;
        }

        const chosen = match_idx orelse free_idx orelse oldest_idx;
        const slot = &self.db_cache[chosen];
        if (!c.eq(&slot.id, id)) slot.gen_cache.reset();
        _ = slot.arena.reset(.free_all);
        slot.db = null;
        slot.id = @splat(0);
        var result = try readDbWithCache(slot.arena.allocator(), path, self.summary_only, &slot.gen_cache, sig.inode);
        const max_mtime_ns = @max(if (sig.exists) sig.mtime else 0, if (wal.exists) wal.mtime else 0);
        result.latest_mtime_sec = if (max_mtime_ns > 0) @as(f64, @floatFromInt(max_mtime_ns)) / 1e9 else null;
        if (result.live and result.status == session.step_status_waiting_approval) {
            if (result.latest_mtime_sec) |mtime_sec| {
                const now_sec: f64 = @floatFromInt(std.time.timestamp());
                if (now_sec - mtime_sec > max_approval_age_sec) {
                    result.live = false;
                    result.status = null;
                    result.live_idx = null;
                    result.live_type = null;
                    result.live_behind = false;
                }
            }
        }
        if (id.len == 36) @memcpy(&slot.id, id);
        slot.db_sig = sig;
        slot.wal_sig = wal;
        slot.db = result;
        slot.summary_only = self.summary_only;
        slot.last_used = self.db_clock;
        return result;
    }
    fn rate(self: *Runtime, id: []const u8, db: DbResult, now: f64) ?f64 {
        if (!db.live and self.findLiveSlot(id) == null) return null;
        const slot = self.getOrAllocLiveSlot(id, now);
        if (!db.live or db.chars == null or db.live_idx == null) {
            slot.sample_count = 0;
            slot.growth_seen = false;
            slot.growth_chars = null;
            return null;
        }
        const step_changed = slot.step != db.live_idx;
        if (step_changed or (slot.sample_count > 0 and slot.samples[slot.sample_count - 1].chars > db.chars.?)) slot.sample_count = 0;
        slot.step = db.live_idx;
        // Track the last time the streamed text actually grew. A live row that
        // stops growing is the difference between "slow" and "stuck".
        if (step_changed or !slot.growth_seen or slot.growth_chars == null or db.chars.? > slot.growth_chars.?) {
            slot.growth_at = now;
            slot.growth_chars = db.chars.?;
            slot.growth_seen = true;
        }
        if (slot.sample_count == 5) {
            std.mem.copyForwards(@TypeOf(slot.samples[0]), slot.samples[0..4], slot.samples[1..]);
            slot.sample_count -= 1;
        }
        slot.samples[slot.sample_count] = .{ .at = now, .chars = db.chars.? };
        slot.sample_count += 1;
        while (slot.sample_count > 2 and now - slot.samples[0].at > 4) {
            std.mem.copyForwards(@TypeOf(slot.samples[0]), slot.samples[0 .. slot.sample_count - 1], slot.samples[1..slot.sample_count]);
            slot.sample_count -= 1;
        }
        if (slot.sample_count < 2) return null;
        const elapsed = now - slot.samples[0].at;
        return if (elapsed > 0.05) @as(f64, @floatFromInt(db.chars.? - slot.samples[0].chars)) / elapsed else null;
    }
};
fn timeValue(a: A, ts: ?f64) !V {
    const value = ts orelse return .null;
    if (!std.math.isFinite(value) or value < 0 or value > 253402300799) return .null;
    const us: i64 = @intFromFloat(@round(value * 1e6));
    const whole = @divFloor(us, 1000000);
    const fraction = @mod(us, 1000000);
    const base = c.iso(a, whole) catch return .null;
    return if (fraction == 0) c.s(base) else c.s(try c.fmt(a, "{s}.{d:0>6}+00:00", .{ base[0 .. base.len - 6], @as(u32, @intCast(fraction)) }));
}
fn span(end: ?f64, start: ?f64) ?f64 {
    if (end == null or start == null) return null;
    return @max(0, end.? - start.?);
}
fn probeRunState(a: A, dbpath: []const u8, db_mtime_sec: ?f64, meta: V, summary: ?SummaryMeta, now: f64, open_db: bool) []const u8 {
    const sum_running = if (summary) |sm| c.eq(sm.status, "CASCADE_RUN_STATUS_RUNNING") else false;
    const sum_active = if (summary) |sm| sm.isSummaryActive() else false;
    if (!open_db) {
        return if (sum_active) "running" else "idle";
    }
    const last_event = c.str(c.get(meta, "lastEvent"));
    const stop_at = c.timestamp(c.str(c.get(meta, "updatedAt")));
    const event_active = c.eq(last_event, "PreInvocation") or c.eq(last_event, "PostInvocation");
    const recently_modified = db_mtime_sec != null and (now - db_mtime_sec.?) <= 180.0;
    if (!sum_active and !event_active and !recently_modified) {
        return "idle";
    }
    const stopped_clean_candidate = c.eq(last_event, "Stop") and stop_at != null and !sum_active and (db_mtime_sec == null or db_mtime_sec.? <= stop_at.? + 3.0);
    const termination = c.str(c.get(meta, "terminationReason"));
    const cancelled_clean_candidate = stopped_clean_candidate and session.isUserCancel(termination);
    const approval_fresh = db_mtime_sec == null or (now - db_mtime_sec.?) <= max_approval_age_sec;
    if (!c.sig(dbpath).exists) {
        return if (stopped_clean_candidate) "idle" else if (sum_running) "running" else "idle";
    }
    const opened = openReadOnlyDb(a, dbpath) catch return if (stopped_clean_candidate) "idle" else if (sum_running) "running" else "idle";
    const db = opened.db orelse return if (stopped_clean_candidate) "idle" else if (sum_running) "running" else "idle";
    defer _ = sqlite3_close(db);
    var order_col: []const u8 = "idx";
    const q = Query.init(a, db, "SELECT idx, status FROM steps ORDER BY idx DESC LIMIT 8") catch blk: {
        order_col = "rowid";
        break :blk Query.init(a, db, "SELECT rowid, status FROM steps ORDER BY rowid DESC LIMIT 8") catch return if (stopped_clean_candidate) "idle" else if (sum_running) "running" else "idle";
    };
    defer q.deinit();
    var newest_idx: ?i64 = null;
    var saw_approval = false;
    var saw_running = false;
    while (true) {
        const has_row = q.next() catch break;
        if (!has_row) break;
        const row_idx = q.integer(0);
        const st = q.integer(1) orelse 0;
        if (newest_idx == null) newest_idx = row_idx;
        if (st == session.step_status_waiting_approval) {
            saw_approval = true;
            break;
        }
        if (st == session.step_status_running or st == session.step_status_streaming or st == session.step_status_pending) saw_running = true;
    }
    if (!saw_approval and newest_idx != null and approval_fresh and !cancelled_clean_candidate) {
        const min_idx = std.math.sub(i64, newest_idx.?, max_approval_lookback_steps) catch std.math.minInt(i64);
        if (c.fmt(a, "SELECT 1 FROM steps WHERE status = {d} AND {s} >= {d} ORDER BY {s} DESC LIMIT 1", .{ session.step_status_waiting_approval, order_col, min_idx, order_col })) |approve_sql| {
            if (Query.init(a, db, approve_sql)) |aq| {
                defer aq.deinit();
                if (aq.next() catch false) saw_approval = true;
            } else |_| {}
        } else |_| {}
    }
    if (saw_approval and approval_fresh and !cancelled_clean_candidate) return "waiting_approval";
    if (stopped_clean_candidate) return "idle";
    if (saw_running or sum_running) return "running";
    return "idle";
}
fn conversationDbPath(a: A, root: []const u8, peer_root: ?[]const u8, id: []const u8) ![]const u8 {
    const primary_db = try c.join(a, &.{ root, "conversations", try c.fmt(a, "{s}.db", .{id}) });
    if (c.sig(primary_db).exists) return primary_db;
    if (peer_root) |pr| {
        const peer_db = try c.join(a, &.{ pr, "conversations", try c.fmt(a, "{s}.db", .{id}) });
        if (c.sig(peer_db).exists) return peer_db;
    }
    return primary_db;
}
fn peerRoot(a: A, root: []const u8) !?[]const u8 {
    const base = std.fs.path.basename(root);
    const parent = std.fs.path.dirname(root) orelse return null;
    if (c.eq(base, "antigravity")) return try c.join(a, &.{ parent, "antigravity-cli" });
    if (c.eq(base, "antigravity-cli")) return try c.join(a, &.{ parent, "antigravity" });
    return null;
}
const PeerDataInfo = struct {
    primary_kind: []const u8,
    peer_path: []const u8,
    peer_kind: []const u8,
};
fn peerDataInfo(a: A, data: []const u8) !?PeerDataInfo {
    if (!c.eq(std.fs.path.basename(data), "agy-desktop-status")) return null;
    const plugin_data = std.fs.path.dirname(data) orelse return null;
    if (!c.eq(std.fs.path.basename(plugin_data), "plugin_data")) return null;
    const root_dir = std.fs.path.dirname(plugin_data) orelse return null;
    const parent = std.fs.path.dirname(root_dir) orelse return null;
    const base = std.fs.path.basename(root_dir);
    if (c.eq(base, "antigravity")) {
        return .{
            .primary_kind = "desktop",
            .peer_path = try c.join(a, &.{ parent, "antigravity-cli", "plugin_data", "agy-desktop-status" }),
            .peer_kind = "cli",
        };
    }
    if (c.eq(base, "antigravity-cli")) {
        return .{
            .primary_kind = "cli",
            .peer_path = try c.join(a, &.{ parent, "antigravity", "plugin_data", "agy-desktop-status" }),
            .peer_kind = "desktop",
        };
    }
    return null;
}
fn sessionClientKind(meta: V, fallback: []const u8) []const u8 {
    const own = c.str(c.get(meta, "clientKind"));
    if (own.len > 0) return own;
    return fallback;
}
fn withDefaultClientKind(a: A, entry: V, default_kind: []const u8) !V {
    if (entry != .object) return entry;
    if (c.str(c.get(entry, "clientKind")).len > 0 or default_kind.len == 0) return entry;
    var copy = c.object(a);
    for (entry.object.keys(), entry.object.values()) |k, v| {
        try c.put(a, &copy, k, v);
    }
    try c.put(a, &copy, "clientKind", c.s(default_kind));
    return copy;
}
fn loadMergedHooks(a: A, cfg: Config) !V {
    const primary = c.readJson(a, try c.join(a, &.{ cfg.data, "active_session.json" }));
    const info = (try peerDataInfo(a, cfg.data)) orelse return primary;
    const peer = c.readJson(a, try c.join(a, &.{ info.peer_path, "active_session.json" }));
    if (peer != .object) return primary;

    var sessions = c.object(a);
    const primary_sessions = c.get(primary, "sessions");
    if (primary_sessions == .object) {
        const primary_default = if (c.str(c.get(primary, "clientKind")).len > 0) c.str(c.get(primary, "clientKind")) else info.primary_kind;
        for (primary_sessions.object.keys(), primary_sessions.object.values()) |sid, val| {
            try c.put(a, &sessions, sid, try withDefaultClientKind(a, val, primary_default));
        }
    }
    const peer_sessions = c.get(peer, "sessions");
    if (peer_sessions == .object) {
        const peer_default = if (c.str(c.get(peer, "clientKind")).len > 0) c.str(c.get(peer, "clientKind")) else info.peer_kind;
        for (peer_sessions.object.keys(), peer_sessions.object.values()) |sid, val| {
            const existing = c.get(sessions, sid);
            const peer_at = c.str(c.get(val, "updatedAt"));
            const existing_at = c.str(c.get(existing, "updatedAt"));
            if (existing != .object or std.mem.order(u8, peer_at, existing_at) == .gt) {
                try c.put(a, &sessions, sid, try withDefaultClientKind(a, val, peer_default));
            }
        }
    }

    const primary_active = c.str(c.get(primary, "activeConversationId"));
    const peer_active = c.str(c.get(peer, "activeConversationId"));
    const primary_updated = c.str(c.get(primary, "updatedAt"));
    const peer_updated = c.str(c.get(peer, "updatedAt"));
    const primary_ts = c.timestamp(primary_updated) orelse -1;
    const peer_ts = c.timestamp(peer_updated) orelse -1;
    const use_peer = c.validId(peer_active) and (!c.validId(primary_active) or peer_ts > primary_ts);

    var merged = c.object(a);
    try c.put(a, &merged, "activeConversationId", c.s(if (use_peer) peer_active else primary_active));
    try c.put(a, &merged, "updatedAt", c.s(if (use_peer) peer_updated else primary_updated));
    try c.put(a, &merged, "sessions", sessions);
    const chosen_kind = if (use_peer)
        (if (c.str(c.get(peer, "clientKind")).len > 0) c.str(c.get(peer, "clientKind")) else info.peer_kind)
    else
        (if (c.str(c.get(primary, "clientKind")).len > 0) c.str(c.get(primary, "clientKind")) else info.primary_kind);
    try c.put(a, &merged, "clientKind", c.s(chosen_kind));
    return merged;
}
fn transcriptPath(a: A, root: []const u8, peer_root: ?[]const u8, meta: V, id: []const u8) ![]const u8 {
    const path = c.str(c.get(meta, "transcriptPath"));
    if (path.len > 0 and c.sig(path).exists) return path;
    const primary = try c.join(a, &.{ root, "brain", id, ".system_generated", "logs", "transcript.jsonl" });
    if (c.sig(primary).exists) return primary;
    if (peer_root) |pr| {
        const peer = try c.join(a, &.{ pr, "brain", id, ".system_generated", "logs", "transcript.jsonl" });
        if (c.sig(peer).exists) return peer;
    }
    return primary;
}
fn sortRecent(items: []Recent) void {
    std.mem.sort(Recent, items, {}, struct {
        fn less(_: void, x: Recent, y: Recent) bool {
            return x.at > y.at;
        }
    }.less);
}
fn statDbAt(dir: std.fs.Dir, id: []const u8) ?i128 {
    var db_name: [48]u8 = undefined;
    const db_file = std.fmt.bufPrint(&db_name, "{s}.db", .{id}) catch return null;
    const st = dir.statFile(db_file) catch return null;
    var wal_name: [64]u8 = undefined;
    const wal = dir.statFile(std.fmt.bufPrint(&wal_name, "{s}.db-wal", .{id}) catch "") catch null;
    return @max(st.mtime, if (wal) |w| w.mtime else 0);
}
fn recent(a: A, runtime: *Runtime, root: []const u8, peer_root: ?[]const u8, hooks: V, now: f64) !V {
    const primary_conv = try c.join(a, &.{ root, "conversations" });
    const dirpath = blk: {
        if (c.dirSig(primary_conv).exists) break :blk primary_conv;
        if (peer_root) |pr| {
            const peer_conv = try c.join(a, &.{ pr, "conversations" });
            if (c.dirSig(peer_conv).exists) break :blk peer_conv;
        }
        break :blk primary_conv;
    };
    const dir_sig = c.dirSig(dirpath);
    const need_full_scan = !runtime.recent_cache_valid or !std.meta.eql(dir_sig, runtime.recent_dir_sig) or (now - runtime.recent_scan_at) >= 10.0 or now < runtime.recent_scan_at;

    if (need_full_scan) {
        var scanned: [max_recent_cache + 1]Recent = undefined;
        var scanned_count: usize = 0;
        if (std.fs.cwd().openDir(dirpath, .{ .iterate = true })) |d| {
            var dir = d;
            defer dir.close();
            var it = dir.iterate();
            while (try it.next()) |entry| {
                if (entry.name.len != 39 or !std.mem.endsWith(u8, entry.name, ".db") or !c.validId(entry.name[0..36])) continue;
                const st = dir.statFile(entry.name) catch continue;
                var wal_name: [128]u8 = undefined;
                const wal = dir.statFile(try std.fmt.bufPrint(&wal_name, "{s}-wal", .{entry.name})) catch null;
                const at = @max(st.mtime, if (wal) |w| w.mtime else 0);
                if (scanned_count == max_recent_cache and at <= scanned[scanned_count - 1].at) continue;
                var item: Recent = .{ .id = undefined, .at = at };
                @memcpy(&item.id, entry.name[0..36]);
                scanned[scanned_count] = item;
                scanned_count += 1;
                sortRecent(scanned[0..scanned_count]);
                scanned_count = @min(scanned_count, max_recent_cache);
            }
        } else |_| {}
        @memcpy(runtime.recent_cache[0..scanned_count], scanned[0..scanned_count]);
        runtime.recent_cache_count = scanned_count;
        runtime.recent_dir_sig = dir_sig;
        runtime.recent_scan_at = now;
        runtime.recent_cache_valid = true;
    } else if (dir_sig.exists) {
        if (std.fs.cwd().openDir(dirpath, .{})) |d| {
            var dir = d;
            defer dir.close();
            var kept: usize = 0;
            for (runtime.recent_cache[0..runtime.recent_cache_count]) |item| {
                if (statDbAt(dir, &item.id)) |at| {
                    runtime.recent_cache[kept] = .{ .id = item.id, .at = at };
                    kept += 1;
                }
            }
            runtime.recent_cache_count = kept;
            sortRecent(runtime.recent_cache[0..kept]);
            // Also refresh mtime for any active/hook-tracked sessions that might not be in the top-40 cache yet.
            const sessions_obj_refresh = c.get(hooks, "sessions");
            if (sessions_obj_refresh == .object) {
                for (sessions_obj_refresh.object.keys()) |sid| {
                    if (!c.validId(sid)) continue;
                    var in_cache = false;
                    for (runtime.recent_cache[0..runtime.recent_cache_count]) |item| {
                        if (c.eq(&item.id, sid)) {
                            in_cache = true;
                            break;
                        }
                    }
                    if (in_cache) continue;
                    if (statDbAt(dir, sid)) |at| {
                        if (runtime.recent_cache_count < max_recent_cache) {
                            var item: Recent = .{ .id = undefined, .at = at };
                            @memcpy(&item.id, sid[0..36]);
                            runtime.recent_cache[runtime.recent_cache_count] = item;
                            runtime.recent_cache_count += 1;
                        } else if (at > runtime.recent_cache[max_recent_cache - 1].at) {
                            @memcpy(&runtime.recent_cache[max_recent_cache - 1].id, sid[0..36]);
                            runtime.recent_cache[max_recent_cache - 1].at = at;
                        }
                        sortRecent(runtime.recent_cache[0..runtime.recent_cache_count]);
                    }
                }
            }
            sortRecent(runtime.recent_cache[0..runtime.recent_cache_count]);
        } else |_| {}
    }

    const summaries = runtime.summariesFor(root, peer_root, a);
    var items: [max_recent_cache + 1]Recent = undefined;
    var count: usize = @min(runtime.recent_cache_count, max_recent_cache);
    @memcpy(items[0..count], runtime.recent_cache[0..count]);
    const sessions_obj = c.get(hooks, "sessions");
    if (sessions_obj == .object) {
        for (sessions_obj.object.keys(), sessions_obj.object.values()) |sid, val| {
            if (!c.validId(sid)) continue;
            var exists = false;
            for (items[0..count]) |item| {
                if (c.eq(&item.id, sid)) {
                    exists = true;
                    break;
                }
            }
            if (exists) continue;
            const ts = c.timestamp(c.str(c.get(val, "updatedAt"))) orelse continue;
            if (ts < 0 or ts > 253402300799) continue;
            const at: i128 = @intFromFloat(ts * 1e9);
            if (count == max_recent_cache and at <= items[count - 1].at) continue;
            var item: Recent = .{ .id = undefined, .at = at };
            @memcpy(&item.id, sid[0..36]);
            items[count] = item;
            count += 1;
            sortRecent(items[0..count]);
            count = @min(count, max_recent_cache);
        }
    }
    const active = c.str(c.get(hooks, "activeConversationId"));
    var found = false;
    for (items[0..count]) |item| {
        if (c.eq(&item.id, active)) found = true;
    }
    if (!found and c.validId(active)) {
        std.mem.copyBackwards(Recent, items[1..@min(count + 1, max_recent_cache)], items[0..@min(count, max_recent_cache - 1)]);
        @memcpy(&items[0].id, active);
        items[0].at = 0;
        count = @min(count + 1, max_recent_cache);
    }
    var sum_it = summaries.iterator();
    while (sum_it.next()) |entry| {
        const sid = entry.key_ptr.*;
        if (!c.validId(sid) or !entry.value_ptr.isSummaryActive()) continue;
        var exists = false;
        for (items[0..count]) |item| {
            if (c.eq(&item.id, sid)) {
                exists = true;
                break;
            }
        }
        if (exists) continue;
        var at: i128 = 0;
        if (conversationDbPath(a, root, peer_root, sid)) |p| {
            const st = std.fs.cwd().statFile(p) catch null;
            const wal = if (c.fmt(a, "{s}-wal", .{p})) |wp| (std.fs.cwd().statFile(wp) catch null) else |_| null;
            if (st != null or wal != null) {
                at = @max(if (st) |s| s.mtime else 0, if (wal) |w| w.mtime else 0);
            }
        } else |_| {}
        if (count < max_recent_cache) {
            @memcpy(&items[count].id, sid[0..36]);
            items[count].at = at;
            count += 1;
        } else {
            var replace_idx: ?usize = null;
            var idx: usize = count;
            while (idx > 0) : (idx -= 1) {
                const existing = &items[idx - 1];
                if (c.eq(&existing.id, active)) continue;
                const existing_active = if (summaries.get(&existing.id)) |esm| esm.isSummaryActive() else false;
                if (existing_active) continue;
                replace_idx = idx - 1;
                break;
            }
            if (replace_idx) |ri| {
                @memcpy(&items[ri].id, sid[0..36]);
                items[ri].at = at;
            }
        }
    }
    var out = c.arr(a);
    var probed_count: usize = 0;
    var emitted: [max_recent_cache + 1]bool = @splat(false);
    for (0..2) |pass| {
        for (items[0..count], 0..) |item, idx| {
            if (out.array.items.len >= max_recent_output) break;
            if (emitted[idx]) continue;
            const id = try a.dupe(u8, &item.id);
            const meta = c.get(c.get(hooks, "sessions"), id);
            const sum = summaries.get(id);
            const is_subagent = if (sum) |sm| sm.isSubagent() else false;
            const last_event = c.str(c.get(meta, "lastEvent"));
            const is_active = c.eq(id, active);
            const sum_active = if (sum) |sm| sm.isSummaryActive() else false;
            const event_active = c.eq(last_event, "PreInvocation") or c.eq(last_event, "PostInvocation");
            const priority = is_active or sum_active or event_active;
            if (pass == 0 and !priority) continue;
            emitted[idx] = true;
            const db_mtime_sec: ?f64 = if (item.at > 0) @as(f64, @floatFromInt(item.at)) / 1e9 else null;
            const recently_modified = db_mtime_sec != null and (now - db_mtime_sec.?) <= 180.0;
            const should_open = !runtime.summary_only and probed_count < max_bg_probes and (sum_active or event_active or recently_modified);
            if (should_open) probed_count += 1;
            const dbpath = if (should_open) try conversationDbPath(a, root, peer_root, id) else "";
            const run_state = probeRunState(a, dbpath, db_mtime_sec, meta, sum, now, should_open);
            if (is_subagent and !is_active) {
                if (runtime.summary_only) {
                    if (!sum_active and !event_active) continue;
                } else {
                    if (c.eq(run_state, "idle")) continue;
                }
            }
            var row = c.object(a);
            try c.put(a, &row, "conversationId", c.s(id));
            try c.put(a, &row, "shortId", c.s(id[0..8]));
            try c.put(a, &row, "title", c.s(if (sum) |sm| sm.title else ""));
            try c.put(a, &row, "isSubagent", c.b(is_subagent));
            try c.put(a, &row, "agentName", c.s(if (sum) |sm| sm.agent_name else ""));
            try c.put(a, &row, "runState", c.s(run_state));
            try c.put(a, &row, "modelName", c.s(c.str(c.get(meta, "modelName"))));
            try c.put(a, &row, "workspace", c.s(std.fs.path.basename(c.str(c.get(meta, "cwd")))));
            try c.put(a, &row, "updatedAt", if (item.at == 0) c.get(hooks, "updatedAt") else try timeValue(a, @as(f64, @floatFromInt(item.at)) / 1e9));
            try c.put(a, &row, "isActive", c.b(is_active));
            try c.put(a, &row, "transcriptPath", c.s(try transcriptPath(a, root, peer_root, meta, id)));
            try c.put(a, &row, "lastEvent", c.s(last_event));
            try c.put(a, &row, "terminalEnv", c.get(meta, "terminalEnv"));
            try c.put(a, &row, "clientKind", c.s(sessionClientKind(meta, "")));
            try c.add(&out, row);
        }
    }
    return out;
}
fn contains(raw: []const u8, key: []const u8) bool {
    return std.mem.indexOf(u8, raw, key) != null;
}
pub fn quota(a: A, path: []const u8, now: i64) !V {
    const raw = c.readJson(a, path);
    const buckets = c.get(raw, "buckets");
    const observed_raw = c.num(c.get(raw, "observed_at")) orelse return .null;
    if (buckets != .array or observed_raw < 0 or observed_raw > 253402300799) return .null;
    const observed: i64 = @intFromFloat(observed_raw);
    const Bucket = struct { frac: f64, key: []const u8, reset: ?i64 };
    var slots: [3][3]?Bucket = @splat(@splat(null));
    for (buckets.array.items) |item| {
        const key = c.str(c.get(item, "key"));
        const low = try std.ascii.allocLowerString(a, key);
        const pool: usize = if (contains(low, "argon")) 1 else if (contains(low, "gemini") or contains(low, "hydrogen") or contains(low, "flash")) 0 else if (contains(low, "3p") or contains(low, "claude") or contains(low, "gpt") or contains(low, "anthropic")) 2 else continue;
        const window: usize = if (contains(low, "5h")) 0 else if (contains(low, "weekly")) 1 else 2;
        const frac = std.math.clamp(c.num(c.get(item, "remaining_fraction")) orelse continue, 0, 1);
        if (slots[pool][window]) |old| {
            if (frac >= old.frac - 1e-9) continue;
        }
        const reset_raw = c.num(c.get(item, "reset_at"));
        slots[pool][window] = .{ .frac = frac, .key = key, .reset = if (reset_raw != null and reset_raw.? >= 0 and reset_raw.? <= 253402300799) @intFromFloat(reset_raw.?) else null };
    }
    var rows = c.arr(a);
    const pools = [_][]const u8{ "gemini", "argon", "claude" };
    const windows = [_][]const u8{ "5h", "weekly", "other" };
    for (slots, 0..) |group, p| {
        for (group, 0..) |slot, w| {
            if (slot) |item| {
                var reset = item.reset;
                var rolled: i64 = 0;
                if (reset != null and w < 2 and reset.? <= now) {
                    const period: i64 = if (w == 0) 18000 else 604800;
                    rolled = @min(10000, @divFloor(now - reset.?, period) + 1);
                    reset.? += rolled * period;
                }
                var row = c.object(a);
                try c.put(a, &row, "pool", c.s(pools[p]));
                try c.put(a, &row, "window", c.s(windows[w]));
                try c.put(a, &row, "bucket", c.s(item.key));
                try c.put(a, &row, "remainingPct", c.rounded(item.frac * 100, 10));
                try c.put(a, &row, "resetAt", try c.isoValue(a, reset));
                try c.put(a, &row, "resetAtEpoch", c.opt(reset));
                try c.put(a, &row, "resetInSec", if (reset) |x| c.n(x - now) else .null);
                try c.put(a, &row, "approx", c.b(rolled > 0));
                try c.add(&rows, row);
            }
        }
    }
    if (rows.array.items.len == 0) return .null;
    var out = c.object(a);
    const age = @max(0, now - observed);
    const source = c.str(c.get(raw, "source"));
    try c.put(a, &out, "source", c.s(if (source.len == 0) "agy-statusline" else source));
    try c.put(a, &out, "observedAt", try c.isoValue(a, observed));
    try c.put(a, &out, "observedAgeSec", c.n(age));
    try c.put(a, &out, "stale", c.b(age > 21600));
    try c.put(a, &out, "windows", rows);
    return out;
}
fn dbStateName(state: DbState) []const u8 {
    return switch (state) {
        .ok => "ok",
        .empty => "empty",
        .missing => "missing",
        .locked => "locked",
        .unreadable => "unreadable",
        .corrupt => "corrupt",
    };
}
fn transcriptStateName(state: TranscriptState) []const u8 {
    return switch (state) {
        .ok => "ok",
        .missing => "missing",
        .failed => "error",
    };
}
fn quotaStateName(state: QuotaState) []const u8 {
    return switch (state) {
        .ok => "ok",
        .stale => "stale",
        .missing => "missing",
        .unreadable => "unreadable",
        .disabled => "disabled",
    };
}
fn note(a: A, list: *V, code: []const u8, label: []const u8, text: []const u8) !void {
    var item = c.object(a);
    try c.put(a, &item, "code", c.s(code));
    try c.put(a, &item, "label", c.s(label));
    try c.put(a, &item, "text", c.s(text));
    try c.add(list, item);
}
/// Which evidence the numbers on screen actually came from, and — when a source
/// is unavailable — a stable code plus a sentence. "No data" and "could not
/// read" must never look the same in the panel.
fn sourcesValue(a: A, db: DbResult, transcript_state: TranscriptState, hook_connected: bool, quota_state: QuotaState) !V {
    var out = c.object(a);
    try c.put(a, &out, "db", c.s(dbStateName(db.state)));
    try c.put(a, &out, "transcript", c.s(transcriptStateName(transcript_state)));
    try c.put(a, &out, "hooks", c.s(if (hook_connected) "ok" else "missing"));
    try c.put(a, &out, "quota", c.s(quotaStateName(quota_state)));
    var notes = c.arr(a);
    // Only report what actually explains a missing number. A brand-new
    // conversation with no rows yet is normal and stays silent.
    switch (db.state) {
        .locked => try note(a, &notes, "db_locked", "数据库被占用", "会话数据库正被其他进程占用（例如同时开着另一个窗口），本轮数值暂未刷新；面板会自动重试。"),
        .unreadable => try note(a, &notes, "db_unreadable", "数据库异常", "会话数据库无法以只读方式打开，可能是文件异常或被独占；本轮数值暂未刷新。"),
        .corrupt => try note(a, &notes, "db_corrupt", "数据库记录损坏", "会话数据库里的生成记录无法解析（可能写入中断或版本不一致），本轮数值暂未刷新；面板会自动重试。"),
        .missing => if (transcript_state == .ok and db.count == 0) try note(a, &notes, "db_missing", "数据库缺失", "对话日志存在，但对应的会话数据库不存在或尚未就绪，部分数值可能缺失。"),
        else => {},
    }
    if (transcript_state == .failed) try note(a, &notes, "transcript_error", "日志读取失败", "对话日志读取失败（可能单行过大或文件损坏），会话累计值可能不完整。");
    if (quota_state == .unreadable) try note(a, &notes, "quota_unreadable", "额度文件损坏", "额度快照文件（quota.json）无法解析，额度重置时间暂不可用。");
    try c.put(a, &out, "degraded", c.b(notes.array.items.len > 0));
    try c.put(a, &out, "notes", notes);
    return out;
}

pub fn snapshot(a: A, runtime: *Runtime, cfg: Config, requested: []const u8) !V {
    const now: f64 = @as(f64, @floatFromInt(std.time.milliTimestamp())) / 1000;
    const settings = runtime.settingsFor(cfg.settings, a);
    if (!settings.enabled) {
        var off = c.object(a);
        try c.put(a, &off, "config", try settings_mod.toValue(a, settings));
        try c.put(a, &off, "found", c.b(false));
        try c.put(a, &off, "disabled", c.b(true));
        try c.put(a, &off, "conversationId", c.s(""));
        try c.put(a, &off, "message", c.s("面板已在 config.json 中被关闭（enabled: false），改回 true 后自动恢复。"));
        try c.put(a, &off, "generatedAt", try timeValue(a, now));
        return off;
    }
    const hooks = try loadMergedHooks(a, cfg);
    const peer_root = try peerRoot(a, cfg.root);
    const active = c.str(c.get(hooks, "activeConversationId"));
    var id = std.mem.trim(u8, requested, " \t\r\n");
    const include_shared = !runtime.summary_only or runtime.include_shared or id.len == 0 or c.eq(id, "auto");
    const conversations = if (include_shared) try recent(a, runtime, cfg.root, peer_root, hooks, now) else c.arr(a);
    if (id.len == 0 or c.eq(id, "auto")) id = active;
    if (id.len == 0 and conversations.array.items.len > 0) id = c.str(c.get(conversations.array.items[0], "conversationId"));
    var out = c.object(a);
    if (include_shared) try c.put(a, &out, "config", try settings_mod.toValue(a, settings));
    try c.put(a, &out, "found", c.b(false));
    try c.put(a, &out, "conversationId", c.s(if (c.validId(id)) id else ""));
    if (include_shared) try c.put(a, &out, "recentConversations", conversations);
    try c.put(a, &out, "hookConnected", c.b(active.len > 0));
    var quota_state: QuotaState = .disabled;
    var quota_value: V = .null;
    if (include_shared and settings.quota) {
        quota_value = try quota(a, cfg.quota, @intFromFloat(now));
        quota_state = if (quota_value != .object)
            (if (c.sig(cfg.quota).exists) .unreadable else .missing)
        else if (c.get(quota_value, "stale") == .bool and c.get(quota_value, "stale").bool)
            .stale
        else
            .ok;
    }
    if (include_shared) try c.put(a, &out, "quota", quota_value);
    try c.put(a, &out, "generatedAt", try timeValue(a, now));
    var live = c.object(a);
    try c.put(a, &live, "active", c.b(false));
    try c.put(a, &out, "live", live);
    if (!c.validId(id)) {
        try c.put(a, &out, "message", c.s("No local Antigravity Desktop conversation found yet."));
        if (quota_state == .unreadable) {
            try c.put(a, &out, "sources", try sourcesValue(a, DbResult.init(a), .missing, active.len > 0, quota_state));
        }
        return out;
    }
    const meta = c.get(c.get(hooks, "sessions"), id);
    const sum = runtime.summariesFor(cfg.root, peer_root, a).get(id);
    try c.put(a, &out, "title", c.s(if (sum) |sm| sm.title else ""));
    try c.put(a, &out, "isSubagent", c.b(if (sum) |sm| sm.isSubagent() else false));
    try c.put(a, &out, "agentName", c.s(if (sum) |sm| sm.agent_name else ""));
    try c.put(a, &out, "terminalEnv", c.get(meta, "terminalEnv"));
    try c.put(a, &out, "clientKind", c.s(sessionClientKind(meta, c.str(c.get(hooks, "clientKind")))));
    const dbpath = try conversationDbPath(a, cfg.root, peer_root, id);
    const db = try runtime.database(id, dbpath, a);
    const transcript_path = try transcriptPath(a, cfg.root, peer_root, meta, id);
    try c.put(a, &out, "transcriptPath", c.s(transcript_path));
    var transcript_state: TranscriptState = .ok;
    const tracker = runtime.transcriptFor(transcript_path);
    const has_log = blk: {
        // In brief mode (used by the notch bar), skip full transcript parsing
        // when the Desktop DB is readable; fall back to the transcript for
        // CLI sessions that do not write a Desktop .db file.
        if (runtime.summary_only and db.readable) break :blk false;
        if (tracker.update(transcript_path)) |_| {
            break :blk true;
        } else |err| {
            transcript_state = if (err == error.FileNotFound) .missing else .failed;
            break :blk false;
        }
    };
    if (has_log and tracker.corrupt_lines > 0) transcript_state = .failed;
    var model: []const u8 = if (db.latest) |r| r.model else "";
    if (model.len == 0) model = c.str(c.get(meta, "modelName"));
    if (model.len == 0 and has_log) model = tracker.latest_model;
    var input: ?i64 = null;
    var cached: ?i64 = null;
    var written: ?i64 = null;
    var output: ?i64 = if (db.latest) |r| r.output else null;
    var source: []const u8 = "none";
    var usage_model: []const u8 = "";
    if (db.usage) |steps_usage| {
        if (steps_usage[0] != null or steps_usage[1] != null or steps_usage[3] != null) {
            var u = steps_usage;
            // One request can be split across sources: SQLite knows the input
            // but not the cache reads, the log knows both. Complete the missing
            // fields from the *same* step index; never borrow another request's
            // numbers, and keep "unknown" (null) distinct from a real zero.
            if (has_log) {
                if (db.usage_idx) |idx| {
                    if (tracker.usageForStep(idx)) |logged| {
                        for (0..3) |k| {
                            if (u[k] == null) u[k] = logged[k];
                        }
                    }
                    if (tracker.modelForStep(idx)) |step_model| {
                        usage_model = step_model;
                    }
                }
            }
            input = u[0];
            cached = u[1];
            written = u[3];
            source = "steps";
        }
    }
    if (c.eq(source, "none")) {
        if (db.latest) |r| {
            if (r.input != null or r.cached != null or r.written != null) {
                input = r.input;
                cached = r.cached;
                written = r.written;
                source = "gen_metadata";
                usage_model = r.model;
            }
        }
    }
    if (c.eq(source, "none") and has_log) {
        if (tracker.latest) |vals| {
            if (vals[0] != null or vals[1] != null) {
                input = vals[0];
                cached = vals[1];
                source = "transcript";
                usage_model = tracker.latest_model;
            }
            if (!db.readable and output == null) output = vals[2];
        }
    }
    const total: ?i64 = if (input != null or cached != null or written != null) (input orelse 0) +| (cached orelse 0) +| (written orelse 0) else null;
    const has_total = (total orelse 0) > 0;
    const host_model: []const u8 = if (db.latest) |r| r.model else "";
    const ctx_model: []const u8 = if (has_total and usage_model.len > 0) usage_model else model;
    const host_aligned = host_model.len == 0 or ctx_model.len == 0 or c.eq(c.modelKey(host_model), c.modelKey(ctx_model));
    const host_est: ?i64 = if (host_aligned) (if (db.latest) |r| r.est_context else null) else null;
    const context: ?i64 = if (has_total) total else host_est;
    const context_source: []const u8 = if (has_total) source else if (host_est != null) "host_estimated" else "none";
    const lower = try std.ascii.allocLowerString(a, ctx_model);
    const host_capacity: ?i64 = if (host_aligned) (if (db.latest) |r| r.max_context else null) else null;
    const heuristic_capacity: ?i64 = if (contains(lower, "gemini") or contains(lower, "hydrogen") or contains(lower, "argon") or contains(lower, "neon") or contains(lower, "carbon") or contains(lower, "helium") or contains(lower, "flash")) 1048576 else if (contains(lower, "claude") or contains(lower, "sonnet") or contains(lower, "opus") or contains(lower, "haiku")) (if (contains(lower, "1m")) @as(i64, 1000000) else @as(i64, 200000)) else null;
    const capacity: ?i64 = host_capacity orelse heuristic_capacity;
    const capacity_source: []const u8 = if (host_capacity != null) "host_metadata" else if (heuristic_capacity != null) "model_heuristic" else "none";
    const denom: f64 = @floatFromInt((input orelse 0) +| (cached orelse 0));
    const hit: ?f64 = if (input != null and cached != null and denom > 0 and ((written orelse 0) == 0 or cached.? > 0)) 100 * @as(f64, @floatFromInt(cached.?)) / denom else null;
    const target_model_key: []const u8 = if (model.len > 0) c.modelKey(model) else "";
    var steady_out: f64 = 0;
    var steady_sec: f64 = 0;
    var short_out: f64 = 0;
    var short_sec: f64 = 0;
    var speed_model: []const u8 = "";
    for (db.history[0..db.count]) |rec| {
        const rec_model_key: []const u8 = if (rec.model.len > 0) c.modelKey(rec.model) else "";
        if (!c.eq(rec_model_key, target_model_key)) continue;
        if (rec.speed != null and (rec.output orelse 0) > 0 and (rec.duration orelse 0) >= 0.1) {
            // Keep the model name next to the average: after a switch, the
            // samples are the *previous* model's, and the panel must say so
            // instead of calling them the current model's speed.
            if (rec.model.len > 0) speed_model = rec.model;
            if (rec.duration.? >= 0.3) {
                steady_out += @floatFromInt(rec.output.?);
                steady_sec += rec.duration.?;
            } else {
                short_out += @floatFromInt(rec.output.?);
                short_sec += rec.duration.?;
            }
        }
    }
    const speed: ?f64 = if (steady_sec >= 0.3 and steady_out > 0)
        steady_out / steady_sec
    else if (short_sec >= 0.1 and short_out > 0)
        short_out / short_sec
    else
        null;
    const dur = if (db.latest) |r| r.duration else null;
    const ttft = if (db.latest) |r| r.ttft else null;
    const latest_speed = if (db.latest) |r| r.speed else null;
    var workspace = c.str(c.get(meta, "cwd"));
    const paths = c.get(meta, "workspacePaths");
    if (paths == .array and paths.array.items.len > 0) workspace = c.str(paths.array.items[0]);
    // A database that failed to open or query is not evidence of anything;
    // "no active step" must not be inferred from it. Decode damage in the
    // generation table is reported as `corrupt`, but the step table still
    // answers the live question and any usage it holds is kept.
    const db_usable = db.readable and (db.state == .ok or db.state == .empty or db.state == .corrupt);
    const log_usable = has_log and transcript_state == .ok and tracker.generations > 0;
    try c.put(a, &out, "found", c.b(db_usable or has_log));
    if (!db_usable and !has_log) {
        try c.put(a, &out, "message", c.s("会话数据库暂时无法读取（或记录损坏），本轮数值暂未刷新；面板会自动重试。"));
    }
    try c.put(a, &out, "shortId", c.s(id[0..8]));
    try c.put(a, &out, "isActiveSession", c.b(c.eq(id, active)));
    try c.put(a, &out, "modelName", c.s(model));
    try c.put(a, &out, "workspaceName", c.s(std.fs.path.basename(workspace)));
    try c.put(a, &out, "lastGenSpeed", c.rounded(latest_speed, 10));
    try c.put(a, &out, "lastAvgSpeed", c.rounded(speed, 10));
    try c.put(a, &out, "lastAvgSpeedModel", c.s(if (speed != null) speed_model else ""));
    try c.put(a, &out, "turnModel", c.s(c.str(c.get(meta, "modelName"))));
    try c.put(a, &out, "lowSpeedWarning", c.b(if (latest_speed orelse speed) |x| x < settings.low_speed else false));
    try c.put(a, &out, "lastGenDurationSec", c.rounded(dur, 100));
    try c.put(a, &out, "lastGenTtftSec", c.rounded(ttft, 100));
    try c.put(a, &out, "turnDurationSec", c.rounded(if (has_log) span(tracker.last, tracker.user) else null, 100));
    try c.put(a, &out, "sessionDurationSec", c.rounded(if (has_log) span(tracker.last, tracker.first) else null, 100));
    try c.put(a, &out, "turnCount", if (has_log) c.n(tracker.turns) else .null);
    try c.put(a, &out, "stepCount", if (has_log) c.n(tracker.steps) else .null);
    try c.put(a, &out, "contextUsed", c.opt(context));
    try c.put(a, &out, "contextTotal", c.opt(capacity));
    try c.put(a, &out, "contextPct", c.rounded(if (context != null and capacity != null) @min(100, 100 * @as(f64, @floatFromInt(context.?)) / @as(f64, @floatFromInt(capacity.?))) else null, 10));
    try c.put(a, &out, "contextSource", c.s(context_source));
    try c.put(a, &out, "contextCapacitySource", c.s(capacity_source));
    // DB/WAL version timestamp checked by agy-notch (StatusModel.swift) before
    // writing idleSummaryCache to avoid pinning post-probe data onto a stale key.
    try c.put(a, &out, "dbUpdatedAt", try timeValue(a, db.latest_mtime_sec));
    try c.put(a, &out, "cacheHitPct", c.rounded(hit, 10));
    try c.put(a, &out, "cacheReadTokens", c.opt(cached));
    try c.put(a, &out, "cacheWriteTokens", c.opt(written));
    try c.put(a, &out, "inputTokens", c.opt(input));
    try c.put(a, &out, "outputTokens", c.opt(output));
    try c.put(a, &out, "usageSource", c.s(source));
    try c.put(a, &out, "sessionUsage", if (has_log) try tracker.usage.value(a) else .null);
    var latest: V = .null;
    if (has_log) {
        if (tracker.latest) |vals| {
            latest = c.object(a);
            try c.put(a, &latest, "inputTokens", c.opt(vals[0]));
            try c.put(a, &latest, "cacheReadTokens", c.opt(vals[1]));
            try c.put(a, &latest, "outputTokens", c.opt(vals[2]));
            try c.put(a, &latest, "totalTokens", if (vals[0] != null and vals[1] != null and vals[2] != null) c.n(vals[0].? +| vals[1].? +| vals[2].?) else .null);
            const inp = if (vals[0] != null and vals[1] != null) vals[0].? +| vals[1].? else 0;
            try c.put(a, &latest, "cacheHitPct", if (inp > 0) c.f(100 * @as(f64, @floatFromInt(vals[1].?)) / @as(f64, @floatFromInt(inp))) else .null);
        }
    }
    try c.put(a, &out, "latestUsage", latest);
    var models = c.arr(a);
    var points = c.arr(a);
    if (has_log and settings.models) {
        for (tracker.models.keys(), tracker.models.values()) |name, usage| {
            var row = try usage.value(a);
            const ms = db.speeds.get(name) orelse Speed{};
            try c.put(a, &row, "model", c.s(name));
            try c.put(a, &row, "avgSpeedTokS", c.rounded(if (ms.seconds > 0) ms.tokens / ms.seconds else null, 10));
            try c.put(a, &row, "speedSamples", c.n(ms.samples));
            try c.add(&models, row);
        }
    }
    if (has_log and settings.context) {
        for (tracker.points[0..tracker.point_count]) |point| {
            var row = c.object(a);
            try c.put(a, &row, "request", c.n(point.request));
            try c.put(a, &row, "stepIdx", c.opt(point.idx));
            try c.put(a, &row, "at", try timeValue(a, point.at));
            try c.put(a, &row, "model", c.s(point.model));
            try c.put(a, &row, "contextUsed", c.opt(point.context));
            try c.put(a, &row, "compaction", c.b(point.compact));
            try c.add(&points, row);
        }
    }
    try c.put(a, &out, "modelUsage", models);
    try c.put(a, &out, "contextHistory", points);
    try c.put(a, &out, "compactionCount", if (has_log) c.n(tracker.compactions) else .null);
    try c.put(a, &out, "lastActivityAt", if (has_log) try timeValue(a, tracker.last) else .null);
    var history = c.arr(a);
    if (settings.history) {
        for (db.history[0..db.count]) |rec| {
            var row = c.object(a);
            try c.put(a, &row, "idx", c.n(rec.idx));
            try c.put(a, &row, "speedTokS", c.rounded(rec.speed, 10));
            try c.put(a, &row, "outputTokens", c.opt(rec.output));
            try c.put(a, &row, "durationSec", c.rounded(rec.duration, 100));
            try c.put(a, &row, "ttftSec", c.rounded(rec.ttft, 100));
            try c.put(a, &row, "model", c.s(rec.model));
            try c.add(&history, row);
        }
    }
    try c.put(a, &out, "history", history);
    const hook_event = c.str(c.get(meta, "lastEvent"));
    const hook_at = c.timestamp(c.str(c.get(meta, "updatedAt")));
    const hook_age_sec: ?f64 = if (hook_at) |at| now - at else null;
    const stopped_recently = c.eq(hook_event, "Stop") and hook_age_sec != null and hook_age_sec.? >= -5 and hook_age_sec.? <= settings.limits.stop_ttl_sec;
    const is_stop = hook_at != null and c.eq(hook_event, "Stop");
    const termination = c.str(c.get(meta, "terminationReason"));
    // Tool steps blocked on user approval (status == 9) do not stream
    // characters and can sit behind a parallel finished tool step or a stale
    // non-cancel Stop event; exempt them from ordinary Stop/residue checks,
    // while still honoring a USER_CANCELED Stop that covers the current DB.
    const is_waiting_approval = db.live and db.status == session.step_status_waiting_approval;
    const is_cancel_stop = is_stop and session.isUserCancel(termination);
    const cancel_covers_db = is_cancel_stop and (db.latest_mtime_sec == null or db.latest_mtime_sec.? <= hook_at.? + 3.0);
    const allow_stop_guard = !is_waiting_approval or cancel_covers_db;
    // What expires after `stop_ttl_sec` is the chip, not the verdict: if the
    // database and its active row did not change since the Stop, the row is
    // still finished and must not come back as a live stream.
    const last_user = if (has_log) tracker.user else null;
    const stop_scope = if (is_stop and allow_stop_guard) runtime.stopScope(id, &db, hook_at, last_user, now) else StopScope{};
    const stop_suppressed = is_stop and allow_stop_guard and stop_scope.covers_live;
    // Sample growth for every live row, including a stopped or behind row: both
    // the residue guard and the post-Stop growth escape need to know whether the
    // text moved, and not sampling here would deadlock that decision.
    var rate_db = db;
    rate_db.live = db.live and (db.chars orelse 0) > 0;
    const rate = runtime.rate(id, rate_db, now);
    const chars_idle_sec = runtime.charsIdleSec(id, now);
    // A leftover active row from an old round hides behind a finished step. It
    // stays live while its text grows, then drops out instead of being sold as
    // a new stream.
    const stale_behind = db.live and db.live_behind and !is_waiting_approval and (chars_idle_sec == null or chars_idle_sec.? >= settings.limits.stall_sec);
    const effective_db_live = db.live and !stop_suppressed and !stale_behind;
    const hook_model = c.str(c.get(meta, "modelName"));
    const evidence: session.Input = .{
        .now = now,
        .hook_event = hook_event,
        .hook_age_sec = hook_age_sec,
        .hook_connected = active.len > 0,
        .stop_current = !stopped_recently or (allow_stop_guard and stop_scope.current),
        .live = effective_db_live,
        .live_chars = db.chars,
        .live_status = db.status,
        .chars_idle_sec = chars_idle_sec,
        // The hook reports the model chosen for this turn; the last
        // completed generation reports the previous one. Comparing them is
        // what makes "switch → cache recompute" explainable.
        .model = if (hook_model.len > 0) hook_model else model,
        .prev_model = if (db.latest) |rec| rec.model else "",
        .termination = termination,
        .stop_error = c.str(c.get(meta, "stopError")),
        .newest_step_type = db.newest_type,
        .newest_step_status = db.newest_status,
        .evidence_trusted = db_usable or log_usable,
    };
    const session_out = session.evaluate(evidence, settings.limits);
    const live_active = effective_db_live and (db.chars orelse 0) > 0 and (session_out.code == .streaming or session_out.code == .stalled);
    if (live_active) {
        try c.put(a, &live, "active", c.b(true));
        try c.put(a, &live, "stepIdx", c.opt(db.live_idx));
        try c.put(a, &live, "stepType", c.opt(db.live_type));
        try c.put(a, &live, "status", c.opt(db.status));
        try c.put(a, &live, "outputChars", c.opt(db.chars));
        try c.put(a, &live, "charsPerSec", c.rounded(rate, 10));
        try c.put(a, &live, "charsPerToken", c.rounded(db.cpt, 100));
        try c.put(a, &live, "estTokPerSec", c.rounded(if (rate) |r| r / db.cpt else null, 10));
        try c.put(a, &live, "elapsedSec", c.rounded(if (has_log) span(now, tracker.user) else null, 10));
        try c.put(a, &live, "observedAt", try timeValue(a, now));
    }
    try c.put(a, &out, "live", live);
    if (settings.session or runtime.summary_only) {
        try c.put(a, &out, "session", try session.toValue(a, evidence, session_out, settings.debug));
    }
    try c.put(a, &out, "sources", try sourcesValue(a, db, transcript_state, active.len > 0, quota_state));
    return out;
}

test "transcript cache retains nine parsers and evicts the least recently used" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    var runtime: Runtime = .{};
    defer runtime.deinit();
    var paths: [10][]const u8 = undefined;
    for (&paths, 0..) |*path, i| {
        const name = try c.fmt(a, "{d}.jsonl", .{i});
        try tmp.dir.writeFile(.{ .sub_path = name, .data = "{\"type\":\"USER_INPUT\"}\n" });
        path.* = try c.join(a, &.{ root, name });
    }
    for (paths[0..9]) |path| {
        try runtime.transcriptFor(path).update(path);
    }
    for (paths[0..9]) |path| {
        const tracker = runtime.transcriptFor(path);
        try std.testing.expectEqual(@as(i64, 1), tracker.steps);
        try tracker.update(path);
        try std.testing.expectEqual(@as(i64, 1), tracker.steps);
    }
    const first = runtime.transcriptFor(paths[0]);
    const second = runtime.transcriptFor(paths[1]);
    // Touch the first slot again so the second is the oldest.
    _ = runtime.transcriptFor(paths[0]);
    // Slots 2..8 were touched after slot 1 in the loop above; make slot 1 oldest.
    for (paths[2..9]) |path| _ = runtime.transcriptFor(path);
    const evicted = runtime.transcriptFor(paths[9]);
    try std.testing.expect(evicted == second);
    try evicted.update(paths[9]);
    try std.testing.expectEqualStrings(paths[9], evicted.path);
    try std.testing.expectEqual(@as(i64, 1), first.steps);
}

test "capped transcript window rolls instead of rescanning on every append" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const path = try c.join(a, &.{ root, "big.jsonl" });
    var tr = Transcript.init();
    defer tr.deinit();
    // Two chunks instead of the production 1 GiB cap keeps the test cheap while
    // exercising exactly the same rolling-window math.
    tr.chunk_cap = 2;
    const padding = "x" ** 3000;
    var row = std.ArrayList(u8).init(a);
    try row.writer().print("{{\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"input_tokens\":10,\"cache_read_tokens\":0,\"output_tokens\":1,\"content\":\"{s}\"}}\n", .{padding});
    {
        var file = try tmp.dir.createFile("big.jsonl", .{});
        for (0..200) |_| try file.writeAll(row.items);
        file.close();
    }
    try tr.update(path);
    try std.testing.expectEqual(@as(usize, 2), tr.chunk_hashes.items.len);
    try std.testing.expect(tr.verified_from > 0);
    try std.testing.expectEqual(tr.offset, tr.trackedBytes());
    try std.testing.expectEqual(@as(i64, 200), tr.steps);
    const reloads_before = tr.reloads;
    // Appends past the cap must slide the window; a full re-scan per poll would
    // make a 1 GiB log unusable.
    var steps: i64 = 200;
    for (0..40) |_| {
        var file = try tmp.dir.openFile("big.jsonl", .{ .mode = .write_only });
        try file.seekFromEnd(0);
        try file.writeAll(row.items);
        file.close();
        try tr.update(path);
        steps += 1;
        try std.testing.expectEqual(steps, tr.steps);
        try std.testing.expectEqual(tr.offset, tr.trackedBytes());
    }
    try std.testing.expectEqual(reloads_before, tr.reloads);
    try std.testing.expectEqual(@as(usize, 2), tr.chunk_hashes.items.len);
    try std.testing.expectEqual(tr.offset - 2 * chunk_size - tr.cur_chunk_len, tr.verified_from);
}

fn appendTestVarint(list: *std.ArrayList(u8), value: u64) !void {
    var v = value;
    while (v >= 0x80) {
        try list.append(@as(u8, @intCast((v & 0x7f) | 0x80)));
        v >>= 7;
    }
    try list.append(@as(u8, @intCast(v)));
}

fn appendTestVarintField(list: *std.ArrayList(u8), field_num: u64, value: u64) !void {
    try appendTestVarint(list, field_num << 3);
    try appendTestVarint(list, value);
}

fn appendTestBytesField(list: *std.ArrayList(u8), field_num: u64, payload: []const u8) !void {
    try appendTestVarint(list, (field_num << 3) | 2);
    try appendTestVarint(list, payload.len);
    try list.appendSlice(payload);
}

test "generation decodes host contextWindowMetadata when requested" {
    const a = std.testing.allocator;
    var cwm = std.ArrayList(u8).init(a);
    defer cwm.deinit();
    try appendTestVarintField(&cwm, 1, 428026);
    try appendTestVarintField(&cwm, 4, 512000);

    var start_meta = std.ArrayList(u8).init(a);
    defer start_meta.deinit();
    try appendTestBytesField(&start_meta, 10, cwm.items);

    var chat = std.ArrayList(u8).init(a);
    defer chat.deinit();
    try appendTestBytesField(&chat, 9, start_meta.items);
    try appendTestBytesField(&chat, 19, "gemini-4-neon");

    var raw = std.ArrayList(u8).init(a);
    defer raw.deinit();
    try appendTestBytesField(&raw, 1, chat.items);

    const parsed = generation(1, raw.items, true).?;
    try std.testing.expectEqual(@as(?i64, 512000), parsed.max_context);
    try std.testing.expectEqual(@as(?i64, 428026), parsed.est_context);
    try std.testing.expectEqualStrings("gemini-4-neon", parsed.model);

    const skipped = generation(1, raw.items, false).?;
    try std.testing.expectEqual(@as(?i64, null), skipped.max_context);
    try std.testing.expectEqual(@as(?i64, null), skipped.est_context);
}

extern "c" fn sqlite3_exec(?*anyopaque, [*:0]const u8, ?*const anyopaque, ?*anyopaque, ?*?[*:0]u8) c_int;

fn execTestSql(db: ?*anyopaque, sql: [:0]const u8) !void {
    if (sqlite3_exec(db, sql, null, null, null) != 0) return error.SQLiteExec;
}

fn openRwTestDb(path: [:0]const u8) !?*anyopaque {
    var db: ?*anyopaque = null;
    if (sqlite3_open_v2(path, &db, 6, null) != 0) {
        if (db != null) _ = sqlite3_close(db);
        return error.SQLiteOpen;
    }
    return db;
}

fn writeTestHooksJson(a: A, data_dir: []const u8, id: []const u8, termination: []const u8, stop_error: []const u8, updated_at: []const u8) !void {
    try std.fs.cwd().makePath(data_dir);
    var root = c.object(a);
    try c.put(a, &root, "activeConversationId", c.s(id));
    try c.put(a, &root, "updatedAt", c.s(updated_at));
    var sessions = c.object(a);
    var meta = c.object(a);
    try c.put(a, &meta, "conversationId", c.s(id));
    try c.put(a, &meta, "lastEvent", c.s("Stop"));
    try c.put(a, &meta, "updatedAt", c.s(updated_at));
    try c.put(a, &meta, "terminationReason", c.s(termination));
    try c.put(a, &meta, "stopError", c.s(stop_error));
    try c.put(a, &sessions, id, meta);
    try c.put(a, &root, "sessions", sessions);
    const json = try c.json(a, root);
    const path = try c.join(a, &.{ data_dir, "active_session.json" });
    try std.fs.cwd().writeFile(.{ .sub_path = path, .data = json });
}

test "readDb and probeRunState prioritize status 9 under parallel running steps" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");

    // Case 1: idx=51 status=9 beneath idx=52..54 status=1 (within LIMIT 8)
    const db1_path = try a.dupeZ(u8, try c.join(a, &.{ root, "db1.db" }));
    {
        const db = try openRwTestDb(db1_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB); CREATE INDEX idx_steps_status ON steps(status);");
        try execTestSql(db, "INSERT INTO steps VALUES (51,9,21,X'01'),(52,1,21,X'01'),(53,1,21,X'01'),(54,1,21,X'01');");
    }
    const r1 = try readDb(a, db1_path, false);
    try std.testing.expect(r1.live);
    try std.testing.expectEqual(@as(?i64, 9), r1.status);
    try std.testing.expectEqual(@as(?i64, 51), r1.live_idx);
    try std.testing.expect(r1.live_behind);
    try std.testing.expectEqualStrings("waiting_approval", probeRunState(a, db1_path, @floatFromInt(std.time.timestamp()), .null, null, @floatFromInt(std.time.timestamp()), true));

    // Case 2: idx=51 status=9 beneath idx=52..62 status=1 (beyond LIMIT 8)
    const db2_path = try a.dupeZ(u8, try c.join(a, &.{ root, "db2.db" }));
    {
        const db = try openRwTestDb(db2_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB); CREATE INDEX idx_steps_status ON steps(status);");
        try execTestSql(db, "INSERT INTO steps VALUES (51,9,21,X'01'),(52,1,21,X'01'),(53,1,21,X'01'),(54,1,21,X'01'),(55,1,21,X'01'),(56,1,21,X'01'),(57,1,21,X'01'),(58,1,21,X'01'),(59,1,21,X'01'),(60,1,21,X'01'),(61,1,21,X'01'),(62,1,21,X'01');");
    }
    const r2 = try readDb(a, db2_path, false);
    try std.testing.expect(r2.live);
    try std.testing.expectEqual(@as(?i64, 9), r2.status);
    try std.testing.expectEqual(@as(?i64, 51), r2.live_idx);
    try std.testing.expect(r2.live_behind);
    try std.testing.expectEqualStrings("waiting_approval", probeRunState(a, db2_path, @floatFromInt(std.time.timestamp()), .null, null, @floatFromInt(std.time.timestamp()), true));
}

test "snapshot handles compact TERMINAL_CUSTOM_HOOK as idle and status 9 over stale Stop as waiting_approval" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const conv_dir = try c.join(a, &.{ root, "conversations" });
    const data_dir = try c.join(a, &.{ root, "plugin_data", "agy-desktop-status" });
    try std.fs.cwd().makePath(conv_dir);
    const now_sec = std.time.timestamp();
    const now_iso = try c.iso(a, now_sec);

    const compact_id = "11111111-1111-1111-1111-111111111111";
    const compact_db = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "11111111-1111-1111-1111-111111111111.db" }));
    {
        const db = try openRwTestDb(compact_db);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (350,3,14,X'01'),(351,3,23,X'01');");
    }
    try writeTestHooksJson(a, data_dir, compact_id, "TERMINAL_CUSTOM_HOOK", "", now_iso);
    var runtime: Runtime = .{};
    defer runtime.deinit();
    const cfg: Config = .{
        .root = root,
        .data = data_dir,
        .quota = try c.join(a, &.{ data_dir, "quota.json" }),
        .settings = try c.join(a, &.{ data_dir, "settings.json" }),
    };
    const compact_snap = try snapshot(a, &runtime, cfg, compact_id);
    try std.testing.expectEqualStrings("idle", c.str(c.get(c.get(compact_snap, "session"), "state")));

    const approve_id = "22222222-2222-2222-2222-222222222222";
    const approve_db = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "22222222-2222-2222-2222-222222222222.db" }));
    {
        const db = try openRwTestDb(approve_db);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (50,9,21,X'01');");
    }
    try writeTestHooksJson(a, data_dir, approve_id, "NO_TOOL_CALL", "", now_iso);
    const approve_snap = try snapshot(a, &runtime, cfg, approve_id);
    try std.testing.expectEqualStrings("waiting_approval", c.str(c.get(c.get(approve_snap, "session"), "code")));
}

test "recent retains older CASCADE_RUN_STATUS_RUNNING db alongside 16 newer idle dbs" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const conv_dir = try c.join(a, &.{ root, "conversations" });
    try std.fs.cwd().makePath(conv_dir);

    const old_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    const old_db_path = try c.join(a, &.{ conv_dir, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.db" });
    {
        const db = try openRwTestDb(try a.dupeZ(u8, old_db_path));
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (1,1,21,X'01');");
    }
    const old_f = try std.fs.cwd().openFile(old_db_path, .{ .mode = .read_write });
    try old_f.updateTimes(1000 * std.time.ns_per_s, 1000 * std.time.ns_per_s);
    old_f.close();

    var i: usize = 0;
    while (i < 16) : (i += 1) {
        const id = try c.fmt(a, "bbbbbbbb-bbbb-bbbb-bbbb-{d:0>12}", .{i});
        const p = try c.join(a, &.{ conv_dir, try c.fmt(a, "{s}.db", .{id}) });
        const db = try openRwTestDb(try a.dupeZ(u8, p));
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (1,3,14,X'01');");
    }

    const sum_db_path = try a.dupeZ(u8, try c.join(a, &.{ root, "conversation_summaries.db" }));
    {
        const db = try openRwTestDb(sum_db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, status TEXT, agent_name TEXT, parent_conversation_id TEXT, nesting_depth INTEGER, not_fully_idle INTEGER);");
        try execTestSql(db, "INSERT INTO conversation_summaries VALUES ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa','Pinned Active','CASCADE_RUN_STATUS_RUNNING','','',0,0);");
    }

    var runtime: Runtime = .{};
    defer runtime.deinit();
    const out = try recent(a, &runtime, root, null, c.object(a), @floatFromInt(std.time.timestamp()));
    var found_old = false;
    for (out.array.items) |row| {
        if (c.eq(c.str(c.get(row, "conversationId")), old_id)) {
            found_old = true;
            break;
        }
    }
    try std.testing.expect(found_old);
}

fn buildTestGenBlob(
    a: A,
    model: []const u8,
    input: ?u64,
    cached: ?u64,
    output: ?u64,
    dur_sec: ?u64,
    max_ctx: ?u64,
    est_ctx: ?u64,
) ![]u8 {
    var chat = std.ArrayList(u8).init(a);
    if (input != null or cached != null or output != null) {
        var usage = std.ArrayList(u8).init(a);
        if (input) |v| try appendTestVarintField(&usage, 2, v);
        if (output) |v| try appendTestVarintField(&usage, 3, v);
        if (cached) |v| try appendTestVarintField(&usage, 5, v);
        try appendTestBytesField(&chat, 4, usage.items);
    }
    if (dur_sec) |d| {
        var dur = std.ArrayList(u8).init(a);
        try appendTestVarintField(&dur, 1, d);
        try appendTestBytesField(&chat, 12, dur.items);
    }
    if (model.len > 0) try appendTestBytesField(&chat, 19, model);
    if (max_ctx != null or est_ctx != null) {
        var cwm = std.ArrayList(u8).init(a);
        if (est_ctx) |v| try appendTestVarintField(&cwm, 1, v);
        if (max_ctx) |v| try appendTestVarintField(&cwm, 4, v);
        var start_meta = std.ArrayList(u8).init(a);
        try appendTestBytesField(&start_meta, 10, cwm.items);
        try appendTestBytesField(&chat, 9, start_meta.items);
    }
    var raw = std.ArrayList(u8).init(a);
    try appendTestBytesField(&raw, 1, chat.items);
    return raw.toOwnedSlice();
}

fn buildTestStepMetadata(a: A, input: u64, cached: u64, output: u64, written: u64) ![]u8 {
    var usage = std.ArrayList(u8).init(a);
    try appendTestVarintField(&usage, 2, input);
    try appendTestVarintField(&usage, 3, output);
    try appendTestVarintField(&usage, 4, written);
    try appendTestVarintField(&usage, 5, cached);
    var meta = std.ArrayList(u8).init(a);
    try appendTestBytesField(&meta, 9, usage.items);
    return meta.toOwnedSlice();
}

fn execBlobSql(a: A, db: ?*anyopaque, comptime fmt_str: []const u8, blob: []const u8, arg: i64) !void {
    const hex = try std.fmt.allocPrint(a, "{s}", .{std.fmt.fmtSliceHexUpper(blob)});
    const sql = try std.fmt.allocPrintZ(a, fmt_str, .{ arg, hex });
    try execTestSql(db, sql);
}

fn execUpdateBlobSql(a: A, db: ?*anyopaque, comptime fmt_str: []const u8, blob: []const u8) !void {
    const hex = try std.fmt.allocPrint(a, "{s}", .{std.fmt.fmtSliceHexUpper(blob)});
    const sql = try std.fmt.allocPrintZ(a, fmt_str, .{hex});
    try execTestSql(db, sql);
}

test "generation guards zero, negative, and missing contextWindowMetadata fields" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Zero values must decode as null.
    const zero_raw = try buildTestGenBlob(a, "gemini-4-neon", null, null, null, null, 0, 0);
    const zero_parsed = generation(1, zero_raw, true).?;
    try std.testing.expectEqual(@as(?i64, null), zero_parsed.max_context);
    try std.testing.expectEqual(@as(?i64, null), zero_parsed.est_context);

    // Negative two's-complement varint must decode as null.
    const neg_u64: u64 = @bitCast(@as(i64, -1));
    const neg_raw = try buildTestGenBlob(a, "gemini-4-neon", null, null, null, null, neg_u64, neg_u64);
    const neg_parsed = generation(2, neg_raw, true).?;
    try std.testing.expectEqual(@as(?i64, null), neg_parsed.max_context);
    try std.testing.expectEqual(@as(?i64, null), neg_parsed.est_context);

    // Missing field 9 (chatStartMetadata) -> both null.
    const no_meta_raw = try buildTestGenBlob(a, "gemini-4-neon", null, null, null, null, null, null);
    const no_meta_parsed = generation(3, no_meta_raw, true).?;
    try std.testing.expectEqual(@as(?i64, null), no_meta_parsed.max_context);
    try std.testing.expectEqual(@as(?i64, null), no_meta_parsed.est_context);

    // Missing field 10 inside chatStartMetadata -> both null.
    var chat = std.ArrayList(u8).init(a);
    try appendTestBytesField(&chat, 9, "");
    try appendTestBytesField(&chat, 19, "gemini-4-neon");
    var no_cwm_raw = std.ArrayList(u8).init(a);
    try appendTestBytesField(&no_cwm_raw, 1, chat.items);
    const no_cwm_parsed = generation(4, no_cwm_raw.items, true).?;
    try std.testing.expectEqual(@as(?i64, null), no_cwm_parsed.max_context);
    try std.testing.expectEqual(@as(?i64, null), no_cwm_parsed.est_context);

    // Only field 4 present or only field 1 present.
    const only_max = generation(5, try buildTestGenBlob(a, "gemini-4-neon", null, null, null, null, 512000, null), true).?;
    try std.testing.expectEqual(@as(?i64, 512000), only_max.max_context);
    try std.testing.expectEqual(@as(?i64, null), only_max.est_context);

    const only_est = generation(6, try buildTestGenBlob(a, "gemini-4-neon", null, null, null, null, null, 12345), true).?;
    try std.testing.expectEqual(@as(?i64, null), only_est.max_context);
    try std.testing.expectEqual(@as(?i64, 12345), only_est.est_context);
}

test "snapshot reports context provenance and discards mismatched host metadata on model switch" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const conv_dir = try c.join(a, &.{ root, "conversations" });
    const data_dir = try c.join(a, &.{ root, "plugin_data", "agy-desktop-status" });
    try std.fs.cwd().makePath(conv_dir);
    const cfg: Config = .{
        .root = root,
        .data = data_dir,
        .quota = try c.join(a, &.{ data_dir, "quota.json" }),
        .settings = try c.join(a, &.{ data_dir, "settings.json" }),
    };
    const now_iso = try c.iso(a, std.time.timestamp());

    var runtime: Runtime = .{};
    defer runtime.deinit();

    // Case A: aligned neon steps usage + host max_context.
    const id_a = "aaaaaaaa-1111-1111-1111-111111111111";
    const db_a = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "aaaaaaaa-1111-1111-1111-111111111111.db" }));
    {
        const db = try openRwTestDb(db_a);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB); CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB, metadata BLOB);");
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", try buildTestGenBlob(a, "gemini-4-neon", 100, 100, 50, 2, 512000, 12345), 1);
        try execBlobSql(a, db, "INSERT INTO steps VALUES ({d}, 3, 14, X'01', X'{s}');", try buildTestStepMetadata(a, 28026, 400000, 200, 0), 10);
    }
    try writeTestHooksJson(a, data_dir, id_a, "NO_TOOL_CALL", "", now_iso);
    const snap_a = try snapshot(a, &runtime, cfg, id_a);
    try std.testing.expectEqual(@as(i64, 428026), c.int(c.get(snap_a, "contextUsed")).?);
    try std.testing.expectEqual(@as(i64, 512000), c.int(c.get(snap_a, "contextTotal")).?);
    try std.testing.expectEqualStrings("steps", c.str(c.get(snap_a, "contextSource")));
    try std.testing.expectEqualStrings("host_metadata", c.str(c.get(snap_a, "contextCapacitySource")));
    try std.testing.expect(c.str(c.get(snap_a, "dbUpdatedAt")).len > 0);

    // Case B: total == 0 falls back to host est_context.
    const id_b = "bbbbbbbb-2222-2222-2222-222222222222";
    const db_b = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "bbbbbbbb-2222-2222-2222-222222222222.db" }));
    {
        const db = try openRwTestDb(db_b);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB); CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB, metadata BLOB);");
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", try buildTestGenBlob(a, "gemini-4-neon", 0, 0, 50, 2, 512000, 428026), 1);
    }
    try writeTestHooksJson(a, data_dir, id_b, "NO_TOOL_CALL", "", now_iso);
    const snap_b = try snapshot(a, &runtime, cfg, id_b);
    try std.testing.expectEqual(@as(i64, 428026), c.int(c.get(snap_b, "contextUsed")).?);
    try std.testing.expectEqual(@as(i64, 512000), c.int(c.get(snap_b, "contextTotal")).?);
    try std.testing.expectEqualStrings("host_estimated", c.str(c.get(snap_b, "contextSource")));
    try std.testing.expectEqualStrings("host_metadata", c.str(c.get(snap_b, "contextCapacitySource")));

    // Case C: mid-session model switch mismatch (step 10 from neon, latest gen_metadata is claude-sonnet-4).
    const id_c = "cccccccc-3333-3333-3333-333333333333";
    const db_c = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "cccccccc-3333-3333-3333-333333333333.db" }));
    {
        const db = try openRwTestDb(db_c);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB); CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB, metadata BLOB);");
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", try buildTestGenBlob(a, "claude-sonnet-4", 0, 0, 50, 2, 200000, 50000), 11);
        try execBlobSql(a, db, "INSERT INTO steps VALUES ({d}, 3, 14, X'01', X'{s}');", try buildTestStepMetadata(a, 100000, 200000, 200, 0), 10);
    }
    const log_dir_c = try c.join(a, &.{ root, "brain", id_c, ".system_generated", "logs" });
    try std.fs.cwd().makePath(log_dir_c);
    const log_c = try c.join(a, &.{ log_dir_c, "transcript.jsonl" });
    try std.fs.cwd().writeFile(.{
        .sub_path = log_c,
        .data = "{\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"step_index\":10,\"model\":\"gemini-4-neon\",\"input_tokens\":100000,\"cache_read_tokens\":200000,\"output_tokens\":200}\n",
    });
    try writeTestHooksJson(a, data_dir, id_c, "NO_TOOL_CALL", "", now_iso);
    const snap_c = try snapshot(a, &runtime, cfg, id_c);
    try std.testing.expectEqual(@as(i64, 300000), c.int(c.get(snap_c, "contextUsed")).?);
    try std.testing.expectEqual(@as(i64, 1048576), c.int(c.get(snap_c, "contextTotal")).?);
    try std.testing.expectEqualStrings("steps", c.str(c.get(snap_c, "contextSource")));
    try std.testing.expectEqualStrings("model_heuristic", c.str(c.get(snap_c, "contextCapacitySource")));

    // Case D: transcript usage model differs from latest gen_metadata model.
    const id_d = "dddddddd-4444-4444-4444-444444444444";
    const db_d = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "dddddddd-4444-4444-4444-444444444444.db" }));
    {
        const db = try openRwTestDb(db_d);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);");
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", try buildTestGenBlob(a, "gemini-4-neon", null, null, 50, 2, 512000, 99999), 1);
    }
    const log_dir_d = try c.join(a, &.{ root, "brain", id_d, ".system_generated", "logs" });
    try std.fs.cwd().makePath(log_dir_d);
    const log_d = try c.join(a, &.{ log_dir_d, "transcript.jsonl" });
    try std.fs.cwd().writeFile(.{
        .sub_path = log_d,
        .data = "{\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"step_index\":2,\"model\":\"claude-sonnet-4\",\"input_tokens\":40000,\"cache_read_tokens\":60000,\"output_tokens\":200}\n",
    });
    try writeTestHooksJson(a, data_dir, id_d, "NO_TOOL_CALL", "", now_iso);
    const snap_d = try snapshot(a, &runtime, cfg, id_d);
    try std.testing.expectEqual(@as(i64, 100000), c.int(c.get(snap_d, "contextUsed")).?);
    try std.testing.expectEqual(@as(i64, 200000), c.int(c.get(snap_d, "contextTotal")).?);
    try std.testing.expectEqualStrings("transcript", c.str(c.get(snap_d, "contextSource")));
    try std.testing.expectEqualStrings("model_heuristic", c.str(c.get(snap_d, "contextCapacitySource")));
}

test "Runtime.database bounds gen_metadata scan to 512 rows and updates incrementally" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const db_id = "eeeeeeee-5555-5555-5555-555555555555";
    const db_path = try a.dupeZ(u8, try c.join(a, &.{ root, "gen-cache.db" }));
    const row_blob = try buildTestGenBlob(a, "gemini-4-neon", 100, 100, 100, 2, 512000, 20000);
    const row_hex = try std.fmt.allocPrint(a, "{s}", .{std.fmt.fmtSliceHexUpper(row_blob)});

    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB); CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "BEGIN;");
        var idx: i64 = 1;
        while (idx <= 600) : (idx += 1) {
            const sql = try std.fmt.allocPrintZ(a, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", .{ idx, row_hex });
            try execTestSql(db, sql);
        }
        // Mark live so Runtime.database() re-runs readDb on every poll.
        try execTestSql(db, "INSERT INTO steps VALUES (1, 1, 21, X'01');");
        try execTestSql(db, "COMMIT;");
    }

    var runtime: Runtime = .{ .summary_only = false };
    defer runtime.deinit();

    // 1. Cold load: bounded to 512 rows.
    const r1 = try runtime.database(db_id, db_path, a);
    try std.testing.expectEqual(@as(usize, 12), r1.count);
    try std.testing.expectEqual(@as(i64, 512), r1.speeds.get("gemini-4-neon").?.samples);
    const slot = &runtime.db_cache[0];
    try std.testing.expectEqual(@as(u64, 1), slot.gen_cache.full_scans);
    try std.testing.expectEqual(@as(u64, 512), slot.gen_cache.last_rows_scanned);

    // 2. Live poll with unchanged gen_metadata: 0 rows re-parsed.
    const r2 = try runtime.database(db_id, db_path, a);
    try std.testing.expectEqual(@as(u64, 0), slot.gen_cache.last_rows_scanned);
    try std.testing.expectEqual(@as(i64, 512), r2.speeds.get("gemini-4-neon").?.samples);

    // 3. In-place UPDATE to latest row: 1 row re-parsed, no double count.
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        const upd_blob = try buildTestGenBlob(a, "gemini-4-neon", 100, 100, 400, 2, 512000, 20000);
        try execUpdateBlobSql(a, db, "UPDATE gen_metadata SET data = X'{s}' WHERE idx = 600;", upd_blob);
    }
    const r3 = try runtime.database(db_id, db_path, a);
    try std.testing.expectEqual(@as(u64, 1), slot.gen_cache.last_rows_scanned);
    try std.testing.expectEqual(@as(?i64, 400), r3.latest.?.output);
    try std.testing.expectEqual(@as(i64, 512), r3.speeds.get("gemini-4-neon").?.samples);
    try std.testing.expectApproxEqAbs(@as(f64, 51100 + 400), r3.speeds.get("gemini-4-neon").?.tokens, 0.001);

    // 4. INSERT 1 new row: scans idx >= 600 (2 rows), folds previous head into sealed_speeds.
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        const ins_blob = try buildTestGenBlob(a, "gemini-4-neon", 100, 100, 250, 2, 512000, 20000);
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", ins_blob, 601);
    }
    const r4 = try runtime.database(db_id, db_path, a);
    try std.testing.expectEqual(@as(u64, 2), slot.gen_cache.last_rows_scanned);
    try std.testing.expectEqual(@as(i64, 601), r4.latest.?.idx);
    try std.testing.expectEqual(@as(?i64, 250), r4.latest.?.output);
    try std.testing.expectEqual(@as(i64, 600), r4.history[1].idx);
    try std.testing.expectEqual(@as(i64, 513), r4.speeds.get("gemini-4-neon").?.samples);
    try std.testing.expectApproxEqAbs(@as(f64, 51100 + 400 + 250), r4.speeds.get("gemini-4-neon").?.tokens, 0.001);

    // 5. DELETE rows (count shrinks): triggers clean bounded reload.
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "DELETE FROM gen_metadata WHERE idx > 10;");
    }
    const r5 = try runtime.database(db_id, db_path, a);
    try std.testing.expectEqual(@as(u64, 2), slot.gen_cache.full_scans);
    try std.testing.expectEqual(@as(i64, 10), r5.speeds.get("gemini-4-neon").?.samples);
}

test "probeRunState standalone cases for waiting_approval, running, idle, and open_db=false" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const now: f64 = @floatFromInt(std.time.timestamp());
    const now_iso = try c.iso(a, std.time.timestamp());

    // Stop meta making stopped_clean_candidate = true.
    var stop_meta = c.object(a);
    try c.put(a, &stop_meta, "lastEvent", c.s("Stop"));
    try c.put(a, &stop_meta, "updatedAt", c.s(now_iso));

    // status == 9 beyond LIMIT 8 still returns waiting_approval over stopped_clean_candidate.
    const approve_db = try a.dupeZ(u8, try c.join(a, &.{ root, "approve.db" }));
    {
        const db = try openRwTestDb(approve_db);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER);");
        try execTestSql(db, "INSERT INTO steps VALUES (1,9),(2,3),(3,3),(4,3),(5,3),(6,3),(7,3),(8,3),(9,3),(10,3);");
    }
    try std.testing.expectEqualStrings("waiting_approval", probeRunState(a, approve_db, now, stop_meta, null, now, true));

    // status == 1 returns running; status == 3 with recent Stop returns idle.
    const run_db = try a.dupeZ(u8, try c.join(a, &.{ root, "run.db" }));
    {
        const db = try openRwTestDb(run_db);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER); INSERT INTO steps VALUES (1,1);");
    }
    try std.testing.expectEqualStrings("running", probeRunState(a, run_db, now, .null, null, now, true));

    const idle_db = try a.dupeZ(u8, try c.join(a, &.{ root, "idle.db" }));
    {
        const db = try openRwTestDb(idle_db);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER); INSERT INTO steps VALUES (1,3);");
    }
    try std.testing.expectEqualStrings("idle", probeRunState(a, idle_db, now, stop_meta, null, now, true));

    // open_db == false reflects sum_active.
    const active_sum: SummaryMeta = .{ .status = "CASCADE_RUN_STATUS_RUNNING" };
    const idle_sum: SummaryMeta = .{ .status = "CASCADE_RUN_STATUS_IDLE" };
    try std.testing.expectEqualStrings("running", probeRunState(a, idle_db, now, .null, active_sum, now, false));
    try std.testing.expectEqualStrings("idle", probeRunState(a, run_db, now, .null, idle_sum, now, false));
}

test "readDb and probeRunState ignore ancient status 9 beyond lookback window and keep db cache warm" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const now: f64 = @floatFromInt(std.time.timestamp());
    const db_id = "33333333-3333-3333-3333-333333333333";
    const db_path = try a.dupeZ(u8, try c.join(a, &.{ root, "ancient-s9.db" }));
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "BEGIN;");
        try execTestSql(db, "INSERT INTO steps VALUES (10, 9, 21, X'01');");
        var idx: i64 = 11;
        while (idx <= 100) : (idx += 1) {
            const sql = try std.fmt.allocPrintZ(a, "INSERT INTO steps VALUES ({d}, 3, 21, X'01');", .{idx});
            try execTestSql(db, sql);
        }
        try execTestSql(db, "COMMIT;");
    }

    const r = try readDb(a, db_path, false);
    try std.testing.expect(!r.live);
    try std.testing.expectEqual(@as(?i64, null), r.status);
    try std.testing.expectEqualStrings("idle", probeRunState(a, db_path, now, .null, null, now, true));

    var runtime: Runtime = .{};
    defer runtime.deinit();
    _ = try runtime.database(db_id, db_path, a);
    try std.testing.expect(!runtime.db_cache[0].db.?.live);
}

test "snapshot and probeRunState suppress waiting_approval on USER_CANCELED unless db updated later" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const conv_dir = try c.join(a, &.{ root, "conversations" });
    const data_dir = try c.join(a, &.{ root, "plugin_data", "agy-desktop-status" });
    try std.fs.cwd().makePath(conv_dir);
    const now_sec = std.time.timestamp();
    const now_f: f64 = @floatFromInt(now_sec);
    const now_iso = try c.iso(a, now_sec);
    const old_iso = try c.iso(a, now_sec - 60);

    const cfg: Config = .{
        .root = root,
        .data = data_dir,
        .quota = try c.join(a, &.{ data_dir, "quota.json" }),
        .settings = try c.join(a, &.{ data_dir, "settings.json" }),
    };

    const cid = "44444444-4444-4444-4444-444444444444";
    const db_path = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "44444444-4444-4444-4444-444444444444.db" }));
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (50, 9, 21, X'01');");
    }

    var runtime: Runtime = .{};
    defer runtime.deinit();

    // Case A: fresh USER_CANCELED Stop covers the DB -> idle/user_cancelled.
    try writeTestHooksJson(a, data_dir, cid, "USER_CANCELED", "", now_iso);
    const snap_a = try snapshot(a, &runtime, cfg, cid);
    try std.testing.expectEqualStrings("idle", c.str(c.get(c.get(snap_a, "session"), "state")));
    try std.testing.expectEqualStrings("user_cancelled", c.str(c.get(c.get(snap_a, "session"), "code")));
    var cancel_meta = c.object(a);
    try c.put(a, &cancel_meta, "lastEvent", c.s("Stop"));
    try c.put(a, &cancel_meta, "updatedAt", c.s(now_iso));
    try c.put(a, &cancel_meta, "terminationReason", c.s("USER_CANCELED"));
    try std.testing.expectEqualStrings("idle", probeRunState(a, db_path, now_f, cancel_meta, null, now_f, true));

    // Case B: DB updated after old USER_CANCELED Stop -> waiting_approval.
    try writeTestHooksJson(a, data_dir, cid, "USER_CANCELED", "", old_iso);
    const snap_b = try snapshot(a, &runtime, cfg, cid);
    try std.testing.expectEqualStrings("waiting_approval", c.str(c.get(c.get(snap_b, "session"), "code")));
    var old_cancel_meta = c.object(a);
    try c.put(a, &old_cancel_meta, "lastEvent", c.s("Stop"));
    try c.put(a, &old_cancel_meta, "updatedAt", c.s(old_iso));
    try c.put(a, &old_cancel_meta, "terminationReason", c.s("USER_CANCELED"));
    try std.testing.expectEqualStrings("waiting_approval", probeRunState(a, db_path, now_f, old_cancel_meta, null, now_f, true));
}

test "snapshot expires stale waiting_approval older than 24h and caches db" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const conv_dir = try c.join(a, &.{ root, "conversations" });
    const data_dir = try c.join(a, &.{ root, "plugin_data", "agy-desktop-status" });
    try std.fs.cwd().makePath(conv_dir);
    const now_sec = std.time.timestamp();
    const now_f: f64 = @floatFromInt(now_sec);
    const old_sec = now_sec - 25 * 3600;
    const old_f: f64 = @floatFromInt(old_sec);
    const old_ns: i128 = @as(i128, old_sec) * std.time.ns_per_s;

    const cid = "55555555-5555-5555-5555-555555555555";
    const db_path = try a.dupeZ(u8, try c.join(a, &.{ conv_dir, "55555555-5555-5555-5555-555555555555.db" }));
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "INSERT INTO steps VALUES (50, 9, 21, X'01');");
    }
    {
        const file = try std.fs.cwd().openFile(db_path, .{ .mode = .read_write });
        defer file.close();
        try file.updateTimes(old_ns, old_ns);
    }

    const cfg: Config = .{
        .root = root,
        .data = data_dir,
        .quota = try c.join(a, &.{ data_dir, "quota.json" }),
        .settings = try c.join(a, &.{ data_dir, "settings.json" }),
    };
    var runtime: Runtime = .{};
    defer runtime.deinit();
    const snap = try snapshot(a, &runtime, cfg, cid);
    try std.testing.expectEqualStrings("idle", c.str(c.get(c.get(snap, "session"), "state")));
    try std.testing.expect(!runtime.db_cache[0].db.?.live);
    try std.testing.expectEqualStrings(
        "running",
        probeRunState(a, db_path, old_f, .null, .{ .status = "CASCADE_RUN_STATUS_RUNNING" }, now_f, true),
    );
}

test "GenCache Case 3 incremental appends do not grow gc.arena" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realpathAlloc(a, ".");
    const db_id = "66666666-6666-6666-6666-666666666666";
    const db_path = try a.dupeZ(u8, try c.join(a, &.{ root, "gen-arena.db" }));
    const long_model = "gemini-4-neon-" ++ "x" ** 80;
    const row_blob = try buildTestGenBlob(a, long_model, 100, 100, 100, 2, 512000, 20000);
    const row_hex = try std.fmt.allocPrint(a, "{s}", .{std.fmt.fmtSliceHexUpper(row_blob)});

    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execTestSql(db, "CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB); CREATE TABLE steps (idx INTEGER PRIMARY KEY, status INTEGER, step_type INTEGER, step_payload BLOB);");
        try execTestSql(db, "BEGIN;");
        var idx: i64 = 1;
        while (idx <= 5) : (idx += 1) {
            const sql = try std.fmt.allocPrintZ(a, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", .{ idx, row_hex });
            try execTestSql(db, sql);
        }
        try execTestSql(db, "INSERT INTO steps VALUES (1, 1, 21, X'01');");
        try execTestSql(db, "COMMIT;");
    }

    var runtime: Runtime = .{ .summary_only = false };
    defer runtime.deinit();
    _ = try runtime.database(db_id, db_path, a);
    const slot = &runtime.db_cache[0];

    // Warmup Case 3 so the model key is already interned in sealed_speeds.
    {
        const db = try openRwTestDb(db_path);
        defer _ = sqlite3_close(db);
        try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", row_blob, 6);
    }
    _ = try runtime.database(db_id, db_path, a);
    const cap_after_warmup = slot.gen_cache.arena.queryCapacity();

    var last_res: DbResult = undefined;
    var idx: i64 = 7;
    while (idx <= 156) : (idx += 1) {
        {
            const db = try openRwTestDb(db_path);
            defer _ = sqlite3_close(db);
            try execBlobSql(a, db, "INSERT INTO gen_metadata VALUES ({d}, X'{s}');", row_blob, idx);
        }
        last_res = try runtime.database(db_id, db_path, a);
    }

    try std.testing.expectEqual(cap_after_warmup, slot.gen_cache.arena.queryCapacity());
    try std.testing.expectEqual(@as(usize, 12), last_res.count);
    try std.testing.expectEqual(@as(i64, 156), last_res.speeds.get(c.modelKey(long_model)).?.samples);
    try std.testing.expectEqualStrings(long_model, last_res.history[11].model);
}
