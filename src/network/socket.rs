//! A client's socket, TCP or Unix, as Redis accepts clients on both.

use std::fs::{self, Permissions};
use std::io::{self, IoSlice};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};

use anyhow::{Context as _, Result};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{tcp, unix, TcpStream, UnixListener, UnixStream};

use crate::config::Config;

/// A connected socket, of either kind.
pub enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

/// A [`Stream`] moved off its runtime, to be moved to another thread's.
pub enum StdStream {
    Tcp(std::net::TcpStream),
    Unix(std::os::unix::net::UnixStream),
}

/// The reading end of a split [`Stream`].
pub enum ReadHalf<'a> {
    Tcp(tcp::ReadHalf<'a>),
    Unix(unix::ReadHalf<'a>),
}

/// The writing end of a split [`Stream`].
pub enum WriteHalf<'a> {
    Tcp(tcp::WriteHalf<'a>),
    Unix(unix::WriteHalf<'a>),
}

impl From<TcpStream> for Stream {
    fn from(stream: TcpStream) -> Self {
        Stream::Tcp(stream)
    }
}

impl From<UnixStream> for Stream {
    fn from(stream: UnixStream) -> Self {
        Stream::Unix(stream)
    }
}

/// Run `$body` with `$s` bound to the inner socket, whichever kind it is.
macro_rules! either {
    ($value:expr, $s:ident => $body:expr) => {
        match $value {
            Self::Tcp($s) => $body,
            Self::Unix($s) => $body,
        }
    };
}

impl Stream {
    /// Split into ends that can read and write at the same time.
    pub fn split(&mut self) -> (ReadHalf<'_>, WriteHalf<'_>) {
        match self {
            Stream::Tcp(s) => {
                let (read, write) = s.split();
                (ReadHalf::Tcp(read), WriteHalf::Tcp(write))
            }
            Stream::Unix(s) => {
                let (read, write) = s.split();
                (ReadHalf::Unix(read), WriteHalf::Unix(write))
            }
        }
    }

    /// Write what the socket takes now, without waiting.
    ///
    /// # Errors
    /// `WouldBlock` if it takes nothing now, or the socket's error.
    pub fn try_write_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        either!(self, s => s.try_write_vectored(bufs))
    }

    /// The socket, off this runtime.
    ///
    /// # Errors
    /// Returns an error if it cannot be deregistered.
    pub fn into_std(self) -> io::Result<StdStream> {
        Ok(match self {
            Stream::Tcp(s) => StdStream::Tcp(s.into_std()?),
            Stream::Unix(s) => StdStream::Unix(s.into_std()?),
        })
    }

    /// The socket, on the current runtime.
    ///
    /// # Errors
    /// Returns an error if it cannot be registered.
    pub fn from_std(stream: StdStream) -> io::Result<Self> {
        Ok(match stream {
            StdStream::Tcp(s) => Stream::Tcp(TcpStream::from_std(s)?),
            StdStream::Unix(s) => Stream::Unix(UnixStream::from_std(s)?),
        })
    }
}

impl AsRawFd for Stream {
    fn as_raw_fd(&self) -> RawFd {
        either!(self, s => s.as_raw_fd())
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        either!(self.get_mut(), s => Pin::new(s).poll_read(cx, buf))
    }
}

impl AsyncRead for ReadHalf<'_> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        either!(self.get_mut(), s => Pin::new(s).poll_read(cx, buf))
    }
}

/// `AsyncWrite` for a type whose variants each write.
macro_rules! async_write {
    ($type:ty) => {
        impl AsyncWrite for $type {
            fn poll_write(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                either!(self.get_mut(), s => Pin::new(s).poll_write(cx, buf))
            }

            fn poll_write_vectored(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                either!(self.get_mut(), s => Pin::new(s).poll_write_vectored(cx, bufs))
            }

            fn is_write_vectored(&self) -> bool {
                either!(self, s => s.is_write_vectored())
            }

            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                either!(self.get_mut(), s => Pin::new(s).poll_flush(cx))
            }

            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                either!(self.get_mut(), s => Pin::new(s).poll_shutdown(cx))
            }
        }
    };
}

async_write!(Stream);
async_write!(WriteHalf<'_>);

/// The Unix socket the server accepts clients on, as Redis' `unixsocket`.
pub struct UnixSocket {
    listener: UnixListener,
    /// Where it was bound: `unixsocket` in `dir`, unless absolute.
    path: PathBuf,
    /// Each of its clients' `addr` and `laddr`, as Redis shows them: the
    /// path as `unixsocket` gives it, with port 0.
    addr: String,
}

impl UnixSocket {
    /// Listen on `config`'s `unixsocket`, if it names one, with the
    /// permissions `unixsocketperm` gives, as Redis' `connUnixListen`:
    /// whatever is at the path first is removed.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be bound or given its
    /// permissions, at which Redis aborts too.
    pub fn bind(config: &Config) -> Result<Option<Self>> {
        if config.unixsocket.is_empty() {
            return Ok(None);
        }
        let path = config.dir.join(&config.unixsocket);
        // As Redis, which does not mind if it fails.
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path).context("Failed opening Unix socket: bind")?;
        if config.unixsocketperm != 0 {
            fs::set_permissions(&path, Permissions::from_mode(config.unixsocketperm))
                .context("Failed opening Unix socket: chmod")?;
        }
        Ok(Some(UnixSocket {
            listener,
            path,
            addr: format!("{}:0", config.unixsocket),
        }))
    }

    /// The next client, and its address.
    ///
    /// # Errors
    /// Returns an error if accepting fails.
    pub async fn accept(&self) -> io::Result<(UnixStream, &str)> {
        let (stream, _) = self.listener.accept().await?;
        Ok((stream, &self.addr))
    }

    /// Remove the socket file, as Redis does when it shuts down.
    pub fn remove(&self) {
        if let Err(e) = fs::remove_file(&self.path) {
            eprintln!("Error removing the unix socket file: {e}");
        }
    }
}
