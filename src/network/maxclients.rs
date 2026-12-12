//! `maxclients`: how many clients may be connected at once, as Redis'
//! `acceptCommonHandler` holds them to it, and the open files limit it
//! needs, as Redis' `adjustOpenFilesLimit` raises it.

use std::io::{self, Write};
use std::os::fd::AsFd;

use anyhow::{bail, Result};

use crate::config::Config;

use super::socket::Stream;

/// File descriptors kept for other than clients, as Redis'
/// `CONFIG_MIN_RESERVED_FDS`.
const MIN_RESERVED_FDS: u32 = 32;

/// What a connection past `maxclients` is told before it is closed.
const REFUSED: &[u8] = b"-ERR max number of clients reached\r\n";

/// Whether a connection just accepted may become a client, as Redis'
/// `acceptCommonHandler`: not once as many clients as `maxclients` are
/// connected, leader link and replicas included, nor TLS connections
/// whose handshake is not done. A refused one is told so on `stream`, as
/// far as it takes it without waiting, and counted in
/// `rejected_connections`; the caller drops it.
///
/// This runs before anything else is done with the connection. A TLS one
/// is admitted before its handshake, as Redis admits it, and passes no
/// `stream`: as in Redis, it is closed with nothing written, since there
/// is no channel to write on before the handshake.
pub(super) fn admit(config: &Config, stream: Option<&Stream>) -> bool {
    let connected = config.clients.admitted();
    if connected < usize::try_from(config.live.maxclients()).unwrap_or(usize::MAX) {
        return true;
    }
    if let Some(stream) = stream {
        // As Redis, best effort: a write error changes nothing.
        let _ = tell_refused(stream);
    }
    config.clients.count_rejected();
    false
}

/// Write [`REFUSED`] to `stream` as far as its socket takes it now. Not
/// with the runtime's `try_write`, which fails until the runtime has seen
/// the socket writable, which a connection just accepted it has not.
fn tell_refused(stream: &Stream) -> io::Result<()> {
    let fd = match stream {
        Stream::Tcp(s) => s.as_fd(),
        Stream::Unix(s) => s.as_fd(),
        // Not admitted with a stream: see [`admit`].
        Stream::Tls(_) => return Ok(()),
    };
    // A copy of the descriptor, which shares the socket's non-blocking
    // mode, so this write does not wait.
    let mut socket = std::fs::File::from(fd.try_clone_to_owned()?);
    socket.write(REFUSED).map(drop)
}

/// Raise the open files limit for `maxclients` as the server starts, as
/// Redis' `initServer` does, lowering `maxclients` to what it allows.
///
/// # Errors
/// Returns Redis' reason if the limit leaves no room for any client.
pub(super) fn at_startup(config: &Config) -> Result<()> {
    let maxclients = config.live.maxclients();
    match adjust_open_files_limit(maxclients) {
        Ok(allowed) => {
            config.live.set_maxclients(allowed);
            Ok(())
        }
        Err(reason) => bail!(reason),
    }
}

/// As Redis' `updateMaxclients`, the apply of `CONFIG SET maxclients`:
/// the open files limit is raised for the new value, which fails if it
/// cannot be raised far enough.
///
/// # Errors
/// Returns Redis' reason, naming the most clients the limit allows.
pub(crate) fn update(config: &Config) -> Result<(), String> {
    let maxclients = config.live.maxclients();
    let allowed = match adjust_open_files_limit(maxclients) {
        Ok(allowed) => allowed,
        // As Redis, which exits here too.
        Err(reason) => {
            eprintln!("{reason}");
            std::process::exit(1);
        }
    };
    if allowed != maxclients {
        config.live.set_maxclients(allowed);
        return Err(format!(
            "The operating system is not able to handle the specified number of clients, \
             try with {allowed}"
        ));
    }
    Ok(())
}

/// As Redis' `adjustOpenFilesLimit`: the open files limit, soft and hard,
/// raised to `maxclients` and the reserved descriptors if it is lower, or
/// as near as it can be, in steps of 16. Returns the clients it allows:
/// `maxclients`, or fewer if it could not be raised enough.
///
/// # Errors
/// Returns Redis' reason if it leaves no room for any client.
fn adjust_open_files_limit(maxclients: u32) -> Result<u32, String> {
    // As Redis adds them as `unsigned int`s, which wrap.
    let maxfiles = libc::rlim_t::from(maxclients.wrapping_add(MIN_RESERVED_FDS));
    let Some(old) = open_files_limit() else {
        eprintln!(
            "Unable to obtain the current NOFILE limit ({}), assuming 1024 and setting the max \
             clients configuration accordingly.",
            io::Error::last_os_error()
        );
        return Ok(1024 - MIN_RESERVED_FDS);
    };
    if old >= maxfiles {
        return Ok(maxclients);
    }
    let mut best = maxfiles;
    let mut error = None;
    while best > old {
        match set_open_files_limit(best) {
            Ok(()) => break,
            Err(e) => error = Some(e),
        }
        if best < 16 {
            best = old;
            break;
        }
        best -= 16;
    }
    let best = best.max(old);
    if best >= maxfiles {
        println!(
            "Increased maximum number of open files to {maxfiles} (it was originally set to \
             {old})."
        );
        return Ok(maxclients);
    }
    if best <= libc::rlim_t::from(MIN_RESERVED_FDS) {
        return Err(format!(
            "Your current 'ulimit -n' of {old} is not enough for the server to start. Please \
             increase your open file limit to at least {maxfiles}. Exiting."
        ));
    }
    // Less than `maxfiles`, itself at most `u32::MAX` past the reserve.
    let allowed = u32::try_from(best - libc::rlim_t::from(MIN_RESERVED_FDS)).unwrap_or(u32::MAX);
    let error = error.map_or_else(String::new, |e| super::strerror(&e));
    eprintln!("You requested maxclients of {maxclients} requiring at least {maxfiles} max file descriptors.");
    eprintln!("Server can't set maximum open files to {maxfiles} because of OS error: {error}.");
    eprintln!(
        "Current maximum open files is {best}. maxclients has been reduced to {allowed} to \
         compensate for low ulimit. If you need higher maxclients increase 'ulimit -n'."
    );
    Ok(allowed)
}

/// The soft open files limit, if it can be read.
fn open_files_limit() -> Option<libc::rlim_t> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` only writes the limit it is given.
    let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
    (read == 0).then_some(limit.rlim_cur)
}

/// Set the open files limit, soft and hard, to `files`, as Redis does.
fn set_open_files_limit(files: libc::rlim_t) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: files,
        rlim_max: files,
    };
    // SAFETY: `setrlimit` only reads the limit it is given.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}
