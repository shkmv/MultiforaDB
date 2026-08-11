//! A static file server, so `zig build tutorial` is one command.
//!
//! The tutorial cannot be opened over `file://`: ES modules and
//! `WebAssembly.compileStreaming` both need real HTTP responses, and the wasm
//! module needs `Content-Type: application/wasm` specifically. So something has to
//! serve `web/`.
//!
//! Written here rather than shelling out to `python3 -m http.server` for the reason
//! this repository hand-rolls its LZ4 and its regex engine: a build step that
//! depends on an interpreter which may not be installed is a build step that fails
//! on someone else's machine. `zig build tutorial` now needs nothing that building
//! the database did not already need.
//!
//! Deliberately not a general-purpose server. It serves one directory over
//! loopback to one developer, and the two things it does take seriously are the
//! content types (a wrong one silently breaks module loading) and refusing to
//! serve anything outside its root.

const std = @import("std");

/// Enough for a request line plus headers from any browser. A request that does not
/// fit is refused rather than grown into: nothing legitimate sends more.
const header_limit = 16 * 1024;

const Options = struct {
    port: u16 = 8000,
    root: []const u8 = "web",
    open: bool = false,
};

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const opts = parse_args(init) orelse return;

    var threaded: std.Io.Threaded = std.Io.Threaded.init(gpa, .{ .async_limit = .unlimited });
    defer threaded.deinit();
    const io = threaded.io();

    var dir = std.Io.Dir.cwd().openDir(io, opts.root, .{}) catch |err| {
        std.debug.print(
            "serve: cannot open '{s}': {s}\nRun this from the repository root.\n",
            .{ opts.root, @errorName(err) },
        );
        return err;
    };
    defer dir.close(io);

    var addr = try std.Io.net.IpAddress.parse("127.0.0.1", opts.port);
    var listener = try addr.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);

    const url = try std.fmt.allocPrint(gpa, "http://localhost:{d}/", .{opts.port});
    defer gpa.free(url);

    std.debug.print(
        \\
        \\  MultiforaDB tutorial: {s}
        \\  serving '{s}' — Ctrl-C to stop
        \\
        \\
    , .{ url, opts.root });

    if (opts.open) open_browser(io, url);

    var ctx: Context = .{ .gpa = gpa, .dir = dir, .root = opts.root };

    var group: std.Io.Group = .init;
    defer group.cancel(io);

    while (true) {
        const stream = listener.accept(io) catch |err| switch (err) {
            error.Canceled => return,
            else => {
                std.debug.print("serve: accept error: {s}\n", .{@errorName(err)});
                continue;
            },
        };
        group.async(io, handle, .{ io, stream, &ctx });
    }
}

const Context = struct {
    gpa: std.mem.Allocator,
    dir: std.Io.Dir,
    root: []const u8,
};

/// Entry point required by `Group.async`: must return only `error.Canceled`.
fn handle(io: std.Io, stream: std.Io.net.Stream, ctx: *Context) error{Canceled}!void {
    handle_inner(io, stream, ctx) catch {};
}

fn handle_inner(io: std.Io, stream: std.Io.net.Stream, ctx: *Context) !void {
    defer stream.close(io);

    var read_scratch: [header_limit]u8 = undefined;
    var write_scratch: [64 * 1024]u8 = undefined;
    var reader = stream.reader(io, &read_scratch);
    var writer = stream.writer(io, &write_scratch);

    // One request per connection, answered with `Connection: close`. Keep-alive
    // would mean tracking when a body ends and when the peer has gone; a browser
    // opens more sockets instead, which costs nothing on loopback.
    const line = reader.interface.takeDelimiterExclusive('\n') catch return;
    const request = std.mem.trimEnd(u8, line, "\r");

    // Headers are read only to get them out of the way; none of them changes what
    // this serves.
    while (true) {
        const header = reader.interface.takeDelimiterExclusive('\n') catch break;
        if (std.mem.trimEnd(u8, header, "\r").len == 0) break;
    }

    var parts = std.mem.tokenizeScalar(u8, request, ' ');
    const method = parts.next() orelse return bad_request(&writer);
    const target = parts.next() orelse return bad_request(&writer);

    const head_only = std.mem.eql(u8, method, "HEAD");
    if (!std.mem.eql(u8, method, "GET") and !head_only) {
        return respond(&writer, .method_not_allowed, "text/plain", "GET and HEAD only");
    }

    // Strip the query and fragment: `?v=2` is not part of a filename.
    const path_end = std.mem.indexOfAny(u8, target, "?#") orelse target.len;
    const requested = target[0..path_end];

    const resolved = resolve(requested) orelse {
        std.debug.print("serve: 403 {s}\n", .{requested});
        return respond(&writer, .forbidden, "text/plain", "path outside the served directory");
    };

    const body = ctx.dir.readFileAlloc(io, resolved, ctx.gpa, .limited(64 << 20)) catch |err| {
        std.debug.print("serve: 404 {s} ({s})\n", .{ resolved, @errorName(err) });
        return respond(&writer, .not_found, "text/html", not_found_page);
    };
    defer ctx.gpa.free(body);

    try send_head(&writer, .ok, content_type(resolved), body.len);
    if (!head_only) try writer.interface.writeAll(body);
    try writer.interface.flush();
}

/// Turn a request target into a path under the served directory, or refuse it.
///
/// The refusal is the point. A `..` that climbs out, an absolute path, or a
/// backslash on a host that treats it as a separator would each let a request name
/// a file outside `web/`. Rejecting the *segment* rather than normalising it means
/// there is nothing to get subtly wrong -- no encoding of `..` survives, because a
/// segment equal to `..` is refused whatever spelling reached here.
fn resolve(requested: []const u8) ?[]const u8 {
    if (requested.len == 0 or requested[0] != '/') return null;
    const trimmed = requested[1..];
    if (trimmed.len == 0) return "index.html";
    if (std.mem.indexOfScalar(u8, trimmed, 0) != null) return null;
    if (std.mem.indexOfScalar(u8, trimmed, '\\') != null) return null;

    var segments = std.mem.splitScalar(u8, trimmed, '/');
    while (segments.next()) |segment| {
        if (segment.len == 0) return null; // "//" or a trailing slash
        if (std.mem.eql(u8, segment, "..")) return null;
        if (std.mem.eql(u8, segment, ".")) return null;
    }
    return trimmed;
}

/// The extension decides, and one of these matters more than the rest:
/// `application/wasm` is what lets `WebAssembly.compileStreaming` accept the
/// module. Serve it as `application/octet-stream` and the tutorial fails in the
/// worker with nothing on the page to explain why.
fn content_type(path: []const u8) []const u8 {
    const table = .{
        .{ ".html", "text/html; charset=utf-8" },
        .{ ".css", "text/css; charset=utf-8" },
        .{ ".js", "text/javascript; charset=utf-8" },
        .{ ".mjs", "text/javascript; charset=utf-8" },
        .{ ".json", "application/json; charset=utf-8" },
        .{ ".wasm", "application/wasm" },
        .{ ".svg", "image/svg+xml" },
        .{ ".png", "image/png" },
        .{ ".ico", "image/x-icon" },
        .{ ".md", "text/markdown; charset=utf-8" },
        .{ ".txt", "text/plain; charset=utf-8" },
    };
    inline for (table) |entry| {
        if (std.mem.endsWith(u8, path, entry[0])) return entry[1];
    }
    return "application/octet-stream";
}

const Status = enum {
    ok,
    bad_request,
    forbidden,
    not_found,
    method_not_allowed,

    fn line(self: Status) []const u8 {
        return switch (self) {
            .ok => "200 OK",
            .bad_request => "400 Bad Request",
            .forbidden => "403 Forbidden",
            .not_found => "404 Not Found",
            .method_not_allowed => "405 Method Not Allowed",
        };
    }
};

fn send_head(
    writer: *std.Io.net.Stream.Writer,
    status: Status,
    mime: []const u8,
    len: usize,
) !void {
    try writer.interface.print(
        "HTTP/1.1 {s}\r\n" ++
            "Content-Type: {s}\r\n" ++
            "Content-Length: {d}\r\n" ++
            // A dev server that caches is a dev server that shows yesterday's
            // lesson after `zig build wasm` rewrote the module.
            "Cache-Control: no-store\r\n" ++
            "Connection: close\r\n\r\n",
        .{ status.line(), mime, len },
    );
}

fn bad_request(writer: *std.Io.net.Stream.Writer) !void {
    return respond(writer, .bad_request, "text/plain", "bad request");
}

fn respond(
    writer: *std.Io.net.Stream.Writer,
    status: Status,
    mime: []const u8,
    body: []const u8,
) !void {
    try send_head(writer, status, mime, body.len);
    try writer.interface.writeAll(body);
    try writer.interface.flush();
}

const not_found_page =
    \\<!doctype html><meta charset="utf-8">
    \\<title>Not found</title>
    \\<body style="font:14px ui-monospace,monospace;padding:2rem;line-height:1.6">
    \\<p>Not found.</p>
    \\<p>If this was <code>public/multiforadb.wasm</code>, build it first:</p>
    \\<pre>zig build wasm</pre>
    \\<p><a href="/">Back to the tutorial</a></p>
;

/// Best effort, and non-fatal: a machine with no browser, or a platform this does
/// not know how to ask, still gets a working server and a URL to paste.
fn open_browser(io: std.Io, url: []const u8) void {
    const argv: []const []const u8 = switch (@import("builtin").os.tag) {
        .macos => &.{ "open", url },
        .linux => &.{ "xdg-open", url },
        .windows => &.{ "cmd", "/c", "start", url },
        else => return,
    };
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdout = .ignore,
        .stderr = .ignore,
    }) catch return;
    // Reaped so the helper does not linger as a zombie for the server's lifetime.
    // Its exit status says nothing useful -- `open` succeeds whether or not a
    // browser was willing -- so it is discarded.
    _ = child.wait(io) catch {};
}

fn parse_args(init: std.process.Init) ?Options {
    var opts: Options = .{};
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next(); // argv[0]
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            std.debug.print(
                \\Usage: serve [--port N] [--dir PATH] [--open]
                \\
                \\  --port N     port to listen on (default 8000)
                \\  --dir PATH   directory to serve (default "web")
                \\  --open       open the URL in a browser
                \\
            , .{});
            return null;
        } else if (std.mem.eql(u8, arg, "--open")) {
            opts.open = true;
        } else if (std.mem.eql(u8, arg, "--port")) {
            const value = args.next() orelse {
                std.debug.print("serve: --port needs a value\n", .{});
                return null;
            };
            opts.port = std.fmt.parseInt(u16, value, 10) catch {
                std.debug.print("serve: '{s}' is not a port\n", .{value});
                return null;
            };
        } else if (std.mem.eql(u8, arg, "--dir")) {
            opts.root = args.next() orelse {
                std.debug.print("serve: --dir needs a value\n", .{});
                return null;
            };
        } else {
            std.debug.print("serve: unknown argument '{s}'\n", .{arg});
            return null;
        }
    }
    return opts;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

test "resolve maps the root to the index and rejects everything outside it" {
    const wasm_path = "public/multiforadb.wasm";
    try testing.expectEqualStrings("index.html", resolve("/").?);
    try testing.expectEqualStrings("src/ui.js", resolve("/src/ui.js").?);
    try testing.expectEqualStrings(wasm_path, resolve("/" ++ wasm_path).?);

    // The refusals. Each of these would otherwise name a file outside the root, and
    // the test exists because "it is only a dev server" is how that ships.
    try testing.expect(resolve("/../src/db.zig") == null);
    try testing.expect(resolve("/src/../../PLAN.md") == null);
    try testing.expect(resolve("/..") == null);
    try testing.expect(resolve("//etc/passwd") == null);
    try testing.expect(resolve("/src//ui.js") == null);
    try testing.expect(resolve("/.\\..\\src") == null);
    try testing.expect(resolve("src/ui.js") == null); // not absolute
    try testing.expect(resolve("") == null);
    try testing.expect(resolve("/src/") == null); // a directory, not a file
}

test "the wasm module gets the one content type that matters" {
    const js = "text/javascript; charset=utf-8";
    try testing.expectEqualStrings("application/wasm", content_type("public/multiforadb.wasm"));
    try testing.expectEqualStrings(js, content_type("src/ui.js"));
    try testing.expectEqualStrings(js, content_type("vendor/bson.mjs"));
    try testing.expectEqualStrings("text/html; charset=utf-8", content_type("index.html"));
    try testing.expectEqualStrings("text/css; charset=utf-8", content_type("src/app.css"));
    try testing.expectEqualStrings("application/octet-stream", content_type("LICENSE"));
}
