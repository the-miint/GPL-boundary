mod arrow_ipc;
mod batch;
#[cfg(not(target_os = "emscripten"))]
mod daemon;
mod fingerprint;
#[cfg(not(target_os = "emscripten"))]
mod frontend;
#[cfg(any(target_os = "emscripten", test))]
mod module;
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
/// processes, neither of which a WebAssembly build has. That build is a
/// module (`module`), whose host calls its exports and does not run `main`.
#[cfg(target_os = "emscripten")]
fn main() {
    eprintln!("gpl-boundary: the daemon is not built for WebAssembly");
    std::process::exit(2);
}
