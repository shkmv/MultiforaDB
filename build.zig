const std = @import("std");

pub fn build(b: *std.Build) void {
    add_repl_journal_probe(b);
    add_repl_recovery_probe(b);
    add_repl_apply_probe(b);
    add_repl_snapshot_probe(b);
    add_repl_generation_probe(b);
    const target = b.standardTargetOptions(.{});
    // ReleaseFast by default: a Debug server is 10-200x slower (measured in
    // tests/e2e/compare-run.sh). Devs can still opt into Debug or
    // ReleaseSafe with -Doptimize=debug / -Doptimize=safe.
    const optimize = b.option(
        std.lang.Optimize,
        "optimize",
        "Prioritize performance, safety, or binary size",
    ) orelse .fast;

    const lib_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });

    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "mongo", .module = lib_mod },
        },
    });

    const exe = b.addExecutable(.{
        .name = "multiforadb",
        .root_module = exe_mod,
    });
    b.installArtifact(exe);

    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
    const run_step = b.step("run", "Run multiforadb server");
    run_step.dependOn(&run_cmd.step);

    // The browser front-end. A second root beside src/main.zig, not a variant of
    // it: std.Io.Threaded compiles networking out on WASI, so a root that
    // reaches src/server.zig cannot build for this target at all. src/wasm.zig
    // therefore imports the engine directly and never the server.
    //
    // Its own target, so `zig build wasm` needs no -Dtarget and the native
    // default stays ReleaseFast. Single-threaded because there is nothing to
    // schedule in a tab and because std.heap.WasmAllocator is defined only for
    // single-threaded builds. Reactor rather than command exec model: the module
    // has no main to run, it exports functions and waits to be called.
    // ReleaseSmall, not ReleaseFast: src/assert.zig is always on regardless
    // of mode, and outside ReleaseFast the pager also arms its stable-image
    // check -- which is a no-op under buffer backing, so the better
    // assertion messages cost nothing here.
    const wasm = add_wasm(b, .small);
    const install_wasm = b.addInstallFileWithDir(
        wasm.getEmittedBin(),
        .{ .custom = "../web/public" },
        "multiforadb.wasm",
    );
    const wasm_step = b.step("wasm", "Build the WebAssembly module for the browser playground");
    wasm_step.dependOn(&install_wasm.step);

    // `zig build vopr [-- --seed N ...]`: the deterministic simulator
    // (tests/sim/README.md). The same module as `wasm`, built ReleaseSafe so an
    // overflow or out-of-bounds access traps the run instead of corrupting it
    // quietly, as TigerBeetle requires of its own VOPR.
    const install_sim_wasm = b.addInstallFileWithDir(
        add_wasm(b, .safe).getEmittedBin(),
        .{ .custom = "sim" },
        "multiforadb.wasm",
    );
    const sim_step = b.step("sim", "Build both simulators: the ReleaseSafe wasm module (zig-out/sim) and zig-out/bin/vopr-cluster");
    sim_step.dependOn(&install_sim_wasm.step);
    const vopr_run = b.addSystemCommand(&.{ "node", "tests/sim/vopr.js" });
    vopr_run.addPassthruArgs();
    vopr_run.stdio = .inherit;
    vopr_run.step.dependOn(&install_sim_wasm.step);
    const vopr_step = b.step("vopr", "Run the deterministic simulator (tests/sim)");
    vopr_step.dependOn(&vopr_run.step);

    // `zig build vopr-cluster [-- --seed N ...]`: replica sets on the
    // deterministic Io (src/sim_io.zig). ReleaseSafe for the reason above.
    const vopr_cluster = b.addExecutable(.{
        .name = "vopr-cluster",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/vopr_cluster.zig"),
            .target = target,
            .optimize = .safe,
        }),
    });
    const vopr_cluster_install = b.addInstallArtifact(vopr_cluster, .{});
    const vopr_cluster_run = b.addRunArtifact(vopr_cluster);
    vopr_cluster_run.addPassthruArgs();
    vopr_cluster_run.stdio = .inherit;
    const vopr_cluster_step = b.step("vopr-cluster", "Run the replica-set simulator (src/vopr_cluster.zig)");
    vopr_cluster_step.dependOn(&vopr_cluster_install.step);
    vopr_cluster_step.dependOn(&vopr_cluster_run.step);
    sim_step.dependOn(&vopr_cluster_install.step);

    // `zig build tutorial` — build the module, then serve web/ and open it.
    //
    // One step rather than a README instruction because the two halves are easy to
    // get out of order: serving a stale (or absent) multiforadb.wasm fails inside a
    // worker, where the page has nothing useful to say about it. Depending on the
    // wasm step makes that unrepresentable.
    //
    // The server is Zig (tools/serve.zig) rather than `python3 -m http.server` so
    // this needs nothing that building the database did not already need. It is
    // native and Debug: it serves a handful of files over loopback, and the safety
    // checks are worth more here than the speed.
    const serve_mod = b.createModule(.{
        .root_source_file = b.path("tools/serve.zig"),
        .target = target,
        .optimize = .debug,
    });
    const serve = b.addExecutable(.{ .name = "serve", .root_module = serve_mod });

    const serve_run = b.addRunArtifact(serve);
    serve_run.addArgs(&.{ "--dir", "web", "--open" });
    // Extra arguments reach the server, so `zig build tutorial -- --port 9000`
    // works when 8000 is taken.
    serve_run.addPassthruArgs();
    // It listens until Ctrl-C, so it has no meaningful stdio to compare against and
    // must not be treated as a failed step when the user stops it.
    serve_run.stdio = .inherit;

    // The edge that makes the ordering real. Depending on both from `tutorial`
    // would make them siblings, which the runner is free to run concurrently --
    // so the server could come up before the module it is meant to serve.
    serve_run.step.dependOn(&install_wasm.step);

    const tutorial_step = b.step("tutorial", "Build the wasm module and serve the browser tutorial");
    tutorial_step.dependOn(&serve_run.step);

    // The C library (PLAN §3's last row). A third root beside src/main.zig and
    // src/wasm.zig, and a root rather than part of src/lib.zig for the reason
    // the wasm one is: the exports have no business being linked into the
    // server binary, and keeping the roots separate makes that structural.
    //
    // Static, because an embedded database is linked into its host rather than
    // shipped beside it, and libc because `std.heap.c_allocator` is the host's
    // own heap -- a library that brought its own would be a second one the host
    // cannot see or replace.
    const capi_mod = b.createModule(.{
        .root_source_file = b.path("src/capi.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const capi = b.addLibrary(.{
        .name = "multiforadb",
        .root_module = capi_mod,
        .linkage = .static,
    });
    capi.installHeader(b.path("include/multiforadb.h"), "multiforadb.h");
    const capi_step = b.step("capi", "Build the C library and install its header");
    capi_step.dependOn(&b.addInstallArtifact(capi, .{}).step);

    // The C gate, compiled against the header a consumer gets rather than
    // against the Zig source -- a header that drifts from the exports is the
    // one failure a Zig-side test cannot see.
    const capi_smoke_mod = b.createModule(.{
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    capi_smoke_mod.addCSourceFile(.{
        .file = b.path("tests/capi/smoke.c"),
        .flags = &.{ "-std=c11", "-Wall", "-Wextra", "-Werror" },
    });
    capi_smoke_mod.addIncludePath(b.path("include"));
    capi_smoke_mod.addIncludePath(b.path("tests/capi"));
    capi_smoke_mod.linkLibrary(capi);
    const capi_smoke = b.addExecutable(.{
        .name = "capi-smoke",
        .root_module = capi_smoke_mod,
    });
    const capi_smoke_step = b.step("capi-smoke", "Run the C library's lifecycle gate");
    capi_smoke_step.dependOn(&b.addRunArtifact(capi_smoke).step);

    // The other half of the gate: the same commands through the library and
    // through a real TCP server, compared body for body. It spawns
    // zig-out/bin/multiforadb, so it depends on the install step -- running it
    // against a stale server binary would measure the drift of a past commit.
    const capi_diff_mod = b.createModule(.{
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    capi_diff_mod.addCSourceFile(.{
        .file = b.path("tests/capi/diff.c"),
        .flags = &.{ "-std=c11", "-Wall", "-Wextra", "-Werror" },
    });
    capi_diff_mod.addIncludePath(b.path("include"));
    capi_diff_mod.addIncludePath(b.path("tests/capi"));
    capi_diff_mod.linkLibrary(capi);
    const capi_diff = b.addExecutable(.{
        .name = "capi-diff",
        .root_module = capi_diff_mod,
    });
    const capi_diff_run = b.addRunArtifact(capi_diff);
    capi_diff_run.step.dependOn(b.getInstallStep());
    const capi_diff_step = b.step("capi-diff", "Diff the C library's replies against a TCP server's");
    capi_diff_step.dependOn(&capi_diff_run.step);

    const test_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });

    const test_step = b.addTest(.{
        .root_module = test_mod,
    });
    const run_tests = b.addRunArtifact(test_step);
    // A hosted runner stalled without naming its current test. Keep the
    // structured local runner by default, and expose the standalone runner's
    // per-test output for diagnosing the same gate in CI.
    if (b.option(bool, "test-verbose", "Print each unit test as it runs") orelse false) {
        run_tests.stdio = .inherit;
    }
    const test_help = b.step("test", "Run unit tests");
    test_help.dependOn(&run_tests.step);

    // AGENTS.md lists `zig fmt` clean among the mechanical rules it calls
    // enforced, and nothing enforced it -- `src/commands.zig` had drifted out
    // and every diff touching the file was paying for it, in ~170 lines of
    // churn that had to be either swept into an unrelated commit or reverted by
    // hand. A rule nobody checks is a rule that decays quietly, which is the
    // shape of half of PLAN §6.
    //
    // Wired into `test` rather than a step of its own, because a check that has
    // to be remembered is the situation this replaces. `zig build fmt` (below)
    // is the fix-it counterpart, so the failure comes with its own remedy.
    const fmt_paths = [_]std.Build.LazyPath{
        b.path("src"),
        b.path("tools"),
        b.path("build.zig"),
    };
    const fmt_check = b.addFmt(.{ .paths = &fmt_paths, .check = true });
    test_help.dependOn(&fmt_check.step);
    const fmt_step = b.step("fmt", "Format src/, tools/ and build.zig in place");
    fmt_step.dependOn(&b.addFmt(.{ .paths = &fmt_paths }).step);

    // serve.zig's tests join `zig build test` rather than living only under the
    // tutorial step. `src/lib.zig`'s test block cannot reach them -- it is the
    // library root and a dev tool does not belong in it -- so they are their own
    // compilation. What they guard is worth guarding: `resolve` refusing every path
    // that climbs out of the served directory, and the wasm module keeping the one
    // content type that makes it loadable.
    const serve_tests = b.addTest(.{ .root_module = serve_mod });
    test_help.dependOn(&b.addRunArtifact(serve_tests).step);

    // The simulated Io is its own root: the cluster VOPR's foundation, and
    // nothing in src/lib.zig reaches it.
    const sim_io_tests = b.addTest(.{ .root_module = b.createModule(.{
        .root_source_file = b.path("src/sim_io_test.zig"),
        .target = target,
        .optimize = optimize,
    }) });
    test_help.dependOn(&b.addRunArtifact(sim_io_tests).step);

    // The C gate joins `zig build test` for the reason serve.zig's tests did:
    // a surface nothing runs is a surface that rots, and this one is compiled
    // against the installed header rather than the Zig source, so it is the
    // only thing that can catch the header drifting from the exports.
    test_help.dependOn(capi_smoke_step);

    // The B+tree harnesses were in no build step, so `zig build test` -- which
    // only compiles src/lib.zig's test block -- could not see an API break in
    // them. They are also the only coverage for records past the inline limit
    // and for randomized split/remove interleavings, i.e. exactly what M0's
    // arena work puts at risk. Wire them up so they cannot rot unnoticed.
    //
    // Kept out of `test` because stress.zig runs for seconds and the three
    // main harnesses print rather than assert-and-exit; `zig build fuzz` is
    // the gate to run alongside the e2e matrix on any index change.
    const fuzz_step = b.step("fuzz", "Run the B+tree stress and fuzz harnesses");

    const fuzz_split_mod = b.createModule(.{
        .root_source_file = b.path("src/fuzz_split.zig"),
        .target = target,
        .optimize = optimize,
    });
    const fuzz_split = b.addTest(.{ .root_module = fuzz_split_mod });
    fuzz_step.dependOn(&b.addRunArtifact(fuzz_split).step);

    for ([_][]const u8{ "spill", "spill2", "stress" }) |name| {
        const mod = b.createModule(.{
            .root_source_file = b.path(b.fmt("src/{s}.zig", .{name})),
            .target = target,
            .optimize = optimize,
        });
        const harness = b.addExecutable(.{ .name = name, .root_module = mod });
        fuzz_step.dependOn(&b.addRunArtifact(harness).step);
    }
}

fn add_repl_journal_probe(b: *std.Build) void {
    const target = b.resolveTargetQuery(.{});
    const core_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = .fast,
    });
    const probe_mod = b.createModule(.{
        .root_source_file = b.path("tools/repl_journal_probe.zig"),
        .target = target,
        .optimize = .fast,
    });
    probe_mod.addImport("mongo", core_mod);
    const probe = b.addExecutable(.{ .name = "repl-journal-probe", .root_module = probe_mod });
    const step = b.step("repl-journal-probe", "Build the test-only replication journal crash fixture");
    step.dependOn(&b.addInstallArtifact(probe, .{}).step);
}

fn add_repl_snapshot_probe(b: *std.Build) void {
    const module = b.createModule(.{
        .root_source_file = b.path("src/repl_snapshot_probe.zig"),
        .target = b.resolveTargetQuery(.{}),
        .optimize = .fast,
    });
    const probe = b.addExecutable(.{ .name = "repl-snapshot-probe", .root_module = module });
    const step = b.step(
        "repl-snapshot-probe",
        "Build the test-only snapshot publication crash fixture",
    );
    step.dependOn(&b.addInstallArtifact(probe, .{}).step);
}

fn add_repl_generation_probe(b: *std.Build) void {
    const module = b.createModule(.{
        .root_source_file = b.path("src/repl_snapshot_generation_probe.zig"),
        .target = b.resolveTargetQuery(.{}),
        .optimize = .fast,
    });
    const probe = b.addExecutable(.{ .name = "repl-generation-probe", .root_module = module });
    const step = b.step(
        "repl-generation-probe",
        "Build the test-only received-image generation crash fixture",
    );
    step.dependOn(&b.addInstallArtifact(probe, .{}).step);
}

fn add_repl_recovery_probe(b: *std.Build) void {
    const module = b.createModule(.{
        .root_source_file = b.path("src/repl_recovery_probe.zig"),
        .target = b.resolveTargetQuery(.{}),
        .optimize = .fast,
    });
    const probe = b.addExecutable(.{ .name = "repl-recovery-probe", .root_module = module });
    const step = b.step("repl-recovery-probe", "Build the test-only Engine redo crash fixture");
    step.dependOn(&b.addInstallArtifact(probe, .{}).step);
}

fn add_repl_apply_probe(b: *std.Build) void {
    const module = b.createModule(.{
        .root_source_file = b.path("src/repl_apply_probe.zig"),
        .target = b.resolveTargetQuery(.{}),
        .optimize = .fast,
    });
    const probe = b.addExecutable(.{ .name = "repl-apply-probe", .root_module = module });
    const step = b.step("repl-apply-probe", "Build the test-only live apply crash fixture");
    step.dependOn(&b.addInstallArtifact(probe, .{}).step);
}

/// The wasm module, built from `src/wasm.zig` at the given optimization mode.
/// One function because two steps build it: `wasm` (ReleaseSmall, shipped to the
/// browser) and `vopr` (ReleaseSafe, so a safety check traps the simulation).
fn add_wasm(b: *std.Build, optimize: std.lang.Optimize) *std.Build.Step.Compile {
    const wasm_mod = b.createModule(.{
        .root_source_file = b.path("src/wasm.zig"),
        .target = b.resolveTargetQuery(.{ .cpu_arch = .wasm32, .os_tag = .wasi }),
        .optimize = optimize,
        .single_threaded = true,
    });
    const wasm = b.addExecutable(.{
        .name = "multiforadb",
        .root_module = wasm_mod,
    });
    // Reactor, and *not* `entry = .disabled` on top of it. The reactor model is
    // already the no-main model; disabling the entry as well strips the
    // `_initialize` export that reactor exists to provide, and a WASI host then
    // refuses to service any import ("wasi.start() has not been called") because
    // nothing ever told it the instance was live.
    wasm.rdynamic = true;
    wasm.wasi_exec_model = .reactor;
    return wasm;
}
