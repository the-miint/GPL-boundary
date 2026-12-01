mod arrow_ipc;
#[cfg(not(target_os = "emscripten"))]
mod daemon;
#[cfg(not(target_os = "emscripten"))]
mod frontend;
mod protocol;
#[cfg(not(target_os = "emscripten"))]
mod registry;
#[cfg(not(target_os = "emscripten"))]
mod rusage;
#[cfg(not(target_os = "emscripten"))]
mod shm;
#[cfg(test)]
mod test_util;
mod tools;
#[cfg(not(target_os = "emscripten"))]
mod workers;

#[cfg(not(target_os = "emscripten"))]
fn main() {
    daemon::main();
}

/// The daemon runs the tools on POSIX shared memory and in worker
/// processes, neither of which a WebAssembly build has. That build carries
/// the tools and their tests.
#[cfg(target_os = "emscripten")]
fn main() {
    eprintln!("gpl-boundary: the daemon is not built for WebAssembly");
    std::process::exit(2);
}
