//! `NIGHTWATCH_INGEST_URI`, which names either a TCP host and port or a Unix domain socket, and
//! the listeners and connections the agent and the application make with it.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Where the agent listens: a TCP host and port, or a Unix domain socket's path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Address {
    /// A host and port, such as `127.0.0.1:2407`.
    Tcp(String),
    /// A Unix domain socket's path.
    Unix(PathBuf),
}

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp(address) => f.write_str(address),
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
        }
    }
}

impl Address {
    /// Reads an ingest URI.
    ///
    /// A URI starting with `unix:` names a socket: `unix:///run/nightwatch.sock` or
    /// `unix:/run/nightwatch.sock` for an absolute path, and `unix:storage/nightwatch.sock` for a
    /// path relative to `base` (the working directory when `base` is empty). Anything else is a TCP
    /// host and port, with or without a `tcp://` prefix.
    ///
    /// # Errors
    ///
    /// Fails when a `unix:` URI names no path.
    pub fn parse(uri: &str, base: &Path) -> io::Result<Self> {
        let uri = uri.trim();
        let Some(path) = uri.strip_prefix("unix:") else {
            return Ok(Self::Tcp(uri.strip_prefix("tcp://").unwrap_or(uri).to_owned()));
        };
        let path = path.strip_prefix("//").unwrap_or(path);
        if path.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("the ingest URI `{uri}` names no socket path"),
            ));
        }
        let path = Path::new(path);
        if path.is_absolute() || base.as_os_str().is_empty() {
            return Ok(Self::Unix(path.to_path_buf()));
        }

        Ok(Self::Unix(base.join(path)))
    }

    /// Connects to the agent, waiting at most `timeout` for a TCP connection.
    pub(crate) fn connect(&self, timeout: Duration) -> io::Result<Stream> {
        match self {
            Self::Tcp(address) => {
                let mut last = io::Error::new(io::ErrorKind::InvalidInput, format!("`{address}` isn't an address"));
                for resolved in std::net::ToSocketAddrs::to_socket_addrs(address.as_str())? {
                    match std::net::TcpStream::connect_timeout(&resolved, timeout.max(Duration::from_millis(1))) {
                        Ok(stream) => return Ok(Stream::Tcp(stream)),
                        Err(error) => last = error,
                    }
                }
                Err(last)
            }
            #[cfg(unix)]
            Self::Unix(path) => Ok(Stream::Unix(std::os::unix::net::UnixStream::connect(path)?)),
            #[cfg(not(unix))]
            Self::Unix(_) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Unix domain sockets aren't supported on this platform",
            )),
        }
    }
}

/// A blocking connection to the agent.
pub(crate) enum Stream {
    Tcp(std::net::TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

impl Stream {
    pub(crate) fn set_timeout(&self, timeout: Duration) -> io::Result<()> {
        let timeout = Some(timeout.max(Duration::from_millis(1)));
        match self {
            Self::Tcp(stream) => {
                stream.set_read_timeout(timeout)?;
                stream.set_write_timeout(timeout)
            }
            #[cfg(unix)]
            Self::Unix(stream) => {
                stream.set_read_timeout(timeout)?;
                stream.set_write_timeout(timeout)
            }
        }
    }
}

impl io::Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.read(buf),
            #[cfg(unix)]
            Self::Unix(stream) => stream.read(buf),
        }
    }
}

impl io::Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.write(buf),
            #[cfg(unix)]
            Self::Unix(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush(),
            #[cfg(unix)]
            Self::Unix(stream) => stream.flush(),
        }
    }
}

/// Reads a socket's permissions written in octal, such as `660`, `0660`, or `0o660`.
///
/// # Errors
///
/// Fails when the value isn't an octal file mode.
pub fn parse_mode(value: &str) -> Result<u32, String> {
    let value = value.trim();
    let digits = value
        .strip_prefix("0o")
        .or_else(|| value.strip_prefix("0O"))
        .unwrap_or(value);
    match u32::from_str_radix(digits, 8) {
        Ok(mode) if !digits.is_empty() && mode <= 0o777 => Ok(mode),
        _ => Err(format!("`{value}` is not a file mode in octal, such as 660")),
    }
}

/// A listener on a TCP port or a Unix domain socket. A socket's file is removed when the listener
/// is dropped.
#[derive(Debug)]
pub enum Listener {
    /// A TCP listener.
    Tcp(tokio::net::TcpListener),
    /// A Unix domain socket listener, and the socket file's path.
    #[cfg(unix)]
    Unix(tokio::net::UnixListener, PathBuf),
}

/// One accepted connection.
pub(crate) enum Connection {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl Listener {
    /// Listens on `address`. For a socket it first removes a socket file left behind by an agent
    /// that stopped without cleaning up, refuses to replace anything else, and sets the file's
    /// permissions to `mode` when one is given.
    ///
    /// # Errors
    ///
    /// Fails when the address can't be listened on, a file that isn't a stale socket is in the
    /// way, or another agent listens on the socket.
    pub async fn bind(address: &Address, mode: Option<u32>) -> io::Result<Self> {
        match address {
            Address::Tcp(address) => Ok(Self::Tcp(tokio::net::TcpListener::bind(address.as_str()).await?)),
            #[cfg(unix)]
            Address::Unix(path) => {
                remove_stale(path)?;
                let listener = tokio::net::UnixListener::bind(path)?;
                let listener = Self::Unix(listener, path.clone());
                if let Some(mode) = mode {
                    use std::os::unix::fs::PermissionsExt as _;

                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).map_err(|error| {
                        io::Error::new(
                            error.kind(),
                            format!("setting the permissions of {}: {error}", path.display()),
                        )
                    })?;
                }
                Ok(listener)
            }
            #[cfg(not(unix))]
            Address::Unix(_) => {
                let _ = mode;
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Unix domain sockets aren't supported on this platform",
                ))
            }
        }
    }

    /// The address the listener listens on, with the port a `:0` address was given.
    #[must_use]
    pub fn address(&self) -> Address {
        match self {
            Self::Tcp(listener) => Address::Tcp(
                listener
                    .local_addr()
                    .map(|address| address.to_string())
                    .unwrap_or_default(),
            ),
            #[cfg(unix)]
            Self::Unix(_, path) => Address::Unix(path.clone()),
        }
    }

    pub(crate) async fn accept(&self) -> io::Result<Connection> {
        match self {
            Self::Tcp(listener) => Ok(Connection::Tcp(listener.accept().await?.0)),
            #[cfg(unix)]
            Self::Unix(listener, _) => Ok(Connection::Unix(listener.accept().await?.0)),
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Self::Unix(_, path) = self {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl tokio::io::AsyncRead for Connection {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for Connection {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
        }
    }
}

/// Removes the socket at `path` when nothing answers on it.
#[cfg(unix)]
fn remove_stale(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::FileTypeExt as _;

    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if !metadata.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} already exists and isn't a socket", path.display()),
        ));
    }
    match std::os::unix::net::UnixStream::connect(path) {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            format!("another agent is already listening on {}", path.display()),
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => match std::fs::remove_file(path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        },
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!("checking whether an agent is listening on {}: {error}", path.display()),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ingest_uris_are_read() {
        let app = Path::new("/app");
        let cases = [
            ("127.0.0.1:2407", app, Address::Tcp("127.0.0.1:2407".into())),
            ("tcp://127.0.0.1:2407", app, Address::Tcp("127.0.0.1:2407".into())),
            (" localhost:9000 ", Path::new(""), Address::Tcp("localhost:9000".into())),
            (
                "unix:///run/nightwatch.sock",
                app,
                Address::Unix("/run/nightwatch.sock".into()),
            ),
            (
                "unix:/run/nightwatch.sock",
                app,
                Address::Unix("/run/nightwatch.sock".into()),
            ),
            (
                "unix:storage/nightwatch.sock",
                app,
                Address::Unix("/app/storage/nightwatch.sock".into()),
            ),
            (
                "unix://storage/nightwatch.sock",
                app,
                Address::Unix("/app/storage/nightwatch.sock".into()),
            ),
            (
                "unix:nightwatch.sock",
                Path::new(""),
                Address::Unix("nightwatch.sock".into()),
            ),
        ];
        for (uri, base, expected) in cases {
            assert_eq!(Address::parse(uri, base).unwrap(), expected, "{uri}");
        }
        for uri in ["unix:", "unix://"] {
            assert!(Address::parse(uri, app).is_err(), "{uri}");
        }
    }

    #[test]
    fn socket_modes_are_read_in_octal() {
        for (value, mode) in [("660", 0o660), ("0660", 0o660), ("0o600", 0o600), (" 777 ", 0o777)] {
            assert_eq!(parse_mode(value), Ok(mode), "{value}");
        }
        for value in ["", "rw-rw----", "1777", "8"] {
            assert!(parse_mode(value).is_err(), "{value}");
        }
    }

    /// A short temporary directory, since socket paths are limited to about 100 bytes.
    #[cfg(unix)]
    fn socket_dir() -> PathBuf {
        let dir = PathBuf::from(format!("/tmp/nw-{}", crate::hashing::uuid().split('-').next().unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_socket_gets_its_mode_and_is_removed_when_the_listener_is_dropped() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = socket_dir();
        let path = dir.join("agent.sock");
        let listener = Listener::bind(&Address::Unix(path.clone()), Some(0o600)).await.unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);

        let error = Listener::bind(&Address::Unix(path.clone()), None).await.unwrap_err();
        assert!(error.to_string().contains("already listening"), "{error}");

        drop(listener);
        assert!(!path.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_stale_socket_is_replaced() {
        let dir = socket_dir();
        let path = dir.join("agent.sock");
        // Leave the file behind, as an agent that was killed does.
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists());

        let listener = Listener::bind(&Address::Unix(path.clone()), None)
            .await
            .unwrap_or_else(|error| panic!("a stale socket blocked listening: {error:?}"));
        drop(listener);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_that_isnt_a_socket_is_left_alone() {
        let dir = socket_dir();
        let path = dir.join("agent.sock");
        std::fs::write(&path, "keep me").unwrap();

        let error = Listener::bind(&Address::Unix(path.clone()), None).await.unwrap_err();
        assert!(error.to_string().contains("isn't a socket"), "{error}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "keep me");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn tcp_listeners_report_their_port() {
        let listener = Listener::bind(&Address::Tcp("127.0.0.1:0".into()), Some(0o600))
            .await
            .unwrap();
        let Address::Tcp(address) = listener.address() else {
            panic!("not TCP");
        };
        assert!(!address.ends_with(":0"), "{address}");
    }
}
