//! `loams-house-rworker --tmp-dir <dir> --worker-id <id> [--s3-endpoint <url>]
//! [--memory-limit <bytes>] [--max-execution-time <s>] [--sandbox none]`: the
//! Loams House Rust engine as a House worker (plan HE1 Task 39, D1578). It
//! links no chDB (`rworker_links_no_libchdb`).
//!
//! The front starts it as it starts `loams-house-worker`, with an empty
//! environment and one end of a socket pair on fd 3; for this binary the same
//! socket is also on fd 0 (R39.4), which safe Rust can adopt
//! (`Stdin::as_fd`), where fd 3 would need `unsafe` (forbidden outside
//! `loams-chdb-sys`). See [`loams_house_engine::worker`].

use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::time::Instant;

use loams_house_engine::worker::{End, Worker, WorkerArgs};
use loams_house_ipc::{EXIT_PROTOCOL, EngineError, Frame, FrameCodec};

/// `EX_USAGE`: bad arguments.
const EXIT_USAGE: u8 = 64;
/// `EX_OSERR`: no socket on fd 0.
const EXIT_NO_SOCKET: u8 = 71;
/// The engine did not boot.
const EXIT_BOOT: u8 = 1;

fn main() -> std::process::ExitCode {
    let started = Instant::now();
    let args = match WorkerArgs::parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("loams-house-rworker: {err}");
            return std::process::ExitCode::from(EXIT_USAGE);
        }
    };
    let socket = match std::io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map(UnixStream::from)
    {
        Ok(socket) if socket.peer_addr().is_ok() => socket,
        Ok(_) => {
            eprintln!(
                "loams-house-rworker {}: fd 0 is not the front's socket",
                args.worker_id
            );
            return std::process::ExitCode::from(EXIT_NO_SOCKET);
        }
        Err(err) => {
            eprintln!(
                "loams-house-rworker {}: no hsw1 socket: {err}",
                args.worker_id
            );
            return std::process::ExitCode::from(EXIT_NO_SOCKET);
        }
    };
    let mut writer = match socket.try_clone() {
        Ok(writer) => writer,
        Err(err) => {
            eprintln!("loams-house-rworker {}: {err}", args.worker_id);
            return std::process::ExitCode::from(EXIT_NO_SOCKET);
        }
    };
    let label = args.worker_id.clone();
    let worker = match Worker::boot(args, started) {
        Ok(worker) => worker,
        Err(error) => return refuse(&label, &mut writer, error),
    };
    match worker.serve(socket, writer) {
        End::Closed => std::process::ExitCode::SUCCESS,
        End::Io(err) => {
            eprintln!("loams-house-rworker {label}: the socket failed: {err}");
            std::process::ExitCode::SUCCESS
        }
        End::Protocol(err) => {
            eprintln!("loams-house-rworker {label}: {err}");
            std::process::ExitCode::from(u8::try_from(EXIT_PROTOCOL).unwrap_or(70))
        }
    }
}

/// The front is waiting for `Ready`; an `Error` instead says why, and the
/// worker exits.
fn refuse(label: &str, writer: &mut UnixStream, error: EngineError) -> std::process::ExitCode {
    eprintln!("loams-house-rworker {label}: boot failed: {error}");
    let _ = FrameCodec::write(
        writer,
        &Frame::Error {
            error,
            poisoned: true,
        },
    );
    std::process::ExitCode::from(EXIT_BOOT)
}
