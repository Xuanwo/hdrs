use std::fmt;
use std::io::{Error, ErrorKind, Read, Result, Seek, SeekFrom, Write};
use std::ptr;
use std::slice;
use std::sync::Arc;

use hdfs_sys::*;
use libc::c_void;
use log::{debug, warn};

use crate::client::FileSystem;

// at most 2^30 bytes, ~1GB
const FILE_LIMIT: usize = 1073741824;

/// File will hold the underlying pointer to `hdfsFile`.
///
/// `Drop` closes the file, but only [`File::try_close`] returns close errors.
/// After `try_close` fails, the native handle is already released and `Drop`
/// will not retry the close.
///
/// # Examples
///
/// ```no_run
/// use hdrs::{Client, ClientBuilder};
///
/// let fs = ClientBuilder::new("default")
///     .with_user("default")
///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
///     .connect()
///     .expect("client connect succeed");
/// let mut f = fs
///     .open_file()
///     .read(true)
///     .open("/tmp/hello.txt")
///     .expect("must open success");
/// ```
#[derive(Debug)]
pub struct File {
    fs: Arc<FileSystem>,
    f: hdfsFile,
    path: String,
}

/// HDFS's client handle is thread safe.
unsafe impl Send for File {}
unsafe impl Sync for File {}

impl Drop for File {
    fn drop(&mut self) {
        if self.f.is_null() {
            return;
        }
        unsafe {
            let error_code = hdfsCloseFile(self.fs.as_raw(), self.f);
            // hdfsCloseFile will free self.f no matter success or failed.
            self.f = ptr::null_mut();
            match error_code {
                0 => {
                    debug!("file {} has been closed", self.path);
                }
                _ => {
                    warn!("file {} failed to be closed", self.path);
                }
            }
        }
    }
}

impl File {
    pub(crate) fn new(fs: Arc<FileSystem>, f: hdfsFile, path: &str) -> Self {
        File {
            fs,
            f,
            path: path.to_string(),
        }
    }

    /// Works only for files opened in read-only mode.
    fn inner_seek(&self, offset: i64) -> Result<()> {
        let n = unsafe { hdfsSeek(self.fs.as_raw(), self.f, offset) };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(())
    }

    fn tell(&self) -> Result<i64> {
        let n = unsafe { hdfsTell(self.fs.as_raw(), self.f) };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n)
    }

    /// Reads up to `max_len` bytes at the current position without copying the
    /// data out of Hadoop's direct buffer.
    ///
    /// The returned buffer borrows the file. You cannot close, seek, write, or
    /// mutably borrow the file until the buffer is dropped. Dropping the buffer
    /// releases the native zero-copy buffer exactly once, including the empty
    /// buffer that Hadoop returns at end of file.
    ///
    /// A zero-length result means the file reached end of file. `max_len` must
    /// be greater than zero and is capped at 1 GiB, matching ordinary reads.
    ///
    /// # Checksums and fallback
    ///
    /// Checksum verification stays enabled. Hadoop therefore only returns a
    /// direct buffer when it can keep checksums valid, which normally requires
    /// a short-circuit local read with an anchored block. When direct reads are
    /// unavailable, this returns [`ErrorKind::Unsupported`]; it does not fall
    /// back to a `ByteBufferPool` or copy the data.
    ///
    /// This is a synchronous, sequential read. Seek before calling it to read
    /// from another offset. There is no positioned or asynchronous variant.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidInput`] when `max_len` is zero and
    /// [`ErrorKind::Unsupported`] when Hadoop cannot provide a zero-copy direct
    /// buffer. Other native read failures are returned as operating-system
    /// errors.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::ClientBuilder;
    ///
    /// # fn main() -> std::io::Result<()> {
    /// let fs = ClientBuilder::new("default").connect()?;
    /// let mut f = fs.open_file().read(true).open("/tmp/hello.txt")?;
    ///
    /// loop {
    ///     let buffer = f.read_zero_copy(1024 * 1024)?;
    ///     if buffer.is_empty() {
    ///         break;
    ///     }
    ///     println!("read {} bytes", buffer.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use = "the returned buffer releases the native zero-copy read on drop"]
    pub fn read_zero_copy(&mut self, max_len: usize) -> Result<ZeroCopyBuffer<'_>> {
        if max_len == 0 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "zero-copy read length must be greater than zero",
            ));
        }

        let max_len = max_len.min(FILE_LIMIT) as i32;
        // Leave skip-checksum at its default (false) and do not attach a
        // ByteBufferPool. Hadoop must either return a checksum-safe direct
        // buffer or report that direct reads are unavailable.
        let options = unsafe { hadoopRzOptionsAlloc() };
        if options.is_null() {
            return Err(Error::last_os_error());
        }

        let raw = unsafe { hadoopReadZero(self.f, options, max_len) };

        // Capture errno before freeing the options. hadoopRzOptionsFree enters
        // the JVM and can overwrite it, which would hide the native read error.
        let error = raw.is_null().then(Error::last_os_error);

        // The options only describe this read. The returned buffer owns its
        // native byte buffer independently.
        unsafe { hadoopRzOptionsFree(options) };

        if let Some(error) = error {
            return Err(map_zero_copy_error(error));
        }

        let len = unsafe { hadoopRzBufferLength(raw) };
        let ptr = unsafe { hadoopRzBufferGet(raw) };
        let data = match usize::try_from(len) {
            Ok(0) => &[],
            Ok(len) if !ptr.is_null() => unsafe { slice::from_raw_parts(ptr.cast::<u8>(), len) },
            _ => {
                // A buffer that claims data without an address cannot be
                // exposed safely. Release it before reporting the failure.
                unsafe { hadoopRzBufferFree(self.f, raw) };
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    "HDFS returned an invalid zero-copy buffer",
                ));
            }
        };

        Ok(ZeroCopyBuffer {
            file: self,
            raw,
            data,
        })
    }

    pub fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let n = unsafe {
            hdfsPread(
                self.fs.as_raw(),
                self.f,
                offset as i64,
                buf.as_ptr() as *mut c_void,
                buf.len().min(FILE_LIMIT) as i32,
            )
        };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n as usize)
    }

    /// Closes the file and returns the `hdfsCloseFile` result.
    ///
    /// Call this to observe close errors. On failure the native handle is
    /// already released, so `Drop` will not retry.
    pub fn try_close(mut self) -> Result<()> {
        let error_code = unsafe { hdfsCloseFile(self.fs.as_raw(), self.f) };
        // hdfsCloseFile will free self.f no matter success or failed.
        self.f = ptr::null_mut();

        if error_code == 0 {
            Ok(())
        } else {
            Err(Error::last_os_error())
        }
    }
}

/// A direct buffer returned by [`File::read_zero_copy`].
///
/// The buffer borrows its [`File`] and releases the native zero-copy buffer
/// when dropped. It cannot be cloned, so the native buffer is released exactly
/// once.
pub struct ZeroCopyBuffer<'a> {
    file: &'a File,
    raw: *mut hadoopRzBuffer,
    data: &'a [u8],
}

impl fmt::Debug for ZeroCopyBuffer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZeroCopyBuffer")
            .field("path", &self.file.path)
            .field("len", &self.data.len())
            .finish()
    }
}

impl std::ops::Deref for ZeroCopyBuffer<'_> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl AsRef<[u8]> for ZeroCopyBuffer<'_> {
    fn as_ref(&self) -> &[u8] {
        self.data
    }
}

impl Drop for ZeroCopyBuffer<'_> {
    fn drop(&mut self) {
        unsafe { hadoopRzBufferFree(self.file.f, self.raw) };
    }
}

fn map_zero_copy_error(error: Error) -> Error {
    match error.raw_os_error() {
        Some(code)
            if code == libc::EOPNOTSUPP
                || code == libc::ENOTSUP
                || code == libc::EPROTONOSUPPORT =>
        {
            Error::new(ErrorKind::Unsupported, error)
        }
        _ => error,
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = unsafe {
            hdfsRead(
                self.fs.as_raw(),
                self.f,
                buf.as_ptr() as *mut c_void,
                buf.len().min(FILE_LIMIT) as i32,
            )
        };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n as usize)
    }
}

impl Seek for File {
    fn seek(&mut self, pos: SeekFrom) -> Result<u64> {
        match pos {
            SeekFrom::Start(n) => {
                self.inner_seek(n as i64)?;
                Ok(n)
            }
            SeekFrom::Current(n) => {
                let current = self.tell()?;
                let offset = (current + n) as u64;
                self.inner_seek(offset as i64)?;
                Ok(offset)
            }
            SeekFrom::End(n) => {
                let meta = self.fs.metadata(&self.path)?;
                let offset = meta.len() as i64 + n;
                self.inner_seek(offset)?;
                Ok(offset as u64)
            }
        }
    }
}

impl Write for File {
    fn write(&mut self, buf: &[u8]) -> Result<usize> {
        let n = unsafe {
            hdfsWrite(
                self.fs.as_raw(),
                self.f,
                buf.as_ptr() as *const c_void,
                buf.len().min(FILE_LIMIT) as i32,
            )
        };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n as usize)
    }

    fn flush(&mut self) -> Result<()> {
        let n = unsafe { hdfsFlush(self.fs.as_raw(), self.f) };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(())
    }
}

impl Read for &File {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = unsafe {
            hdfsRead(
                self.fs.as_raw(),
                self.f,
                buf.as_ptr() as *mut c_void,
                buf.len().min(FILE_LIMIT) as i32,
            )
        };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n as usize)
    }
}

impl Seek for &File {
    fn seek(&mut self, pos: SeekFrom) -> Result<u64> {
        match pos {
            SeekFrom::Start(n) => {
                self.inner_seek(n as i64)?;
                Ok(n)
            }
            SeekFrom::Current(n) => {
                let current = self.tell()?;
                let offset = (current + n) as u64;
                self.inner_seek(offset as i64)?;
                Ok(offset)
            }
            SeekFrom::End(_) => Err(Error::new(
                ErrorKind::Unsupported,
                "hdfs doesn't support seek from end",
            )),
        }
    }
}

impl Write for &File {
    fn write(&mut self, buf: &[u8]) -> Result<usize> {
        let n = unsafe {
            hdfsWrite(
                self.fs.as_raw(),
                self.f,
                buf.as_ptr() as *const c_void,
                buf.len().min(FILE_LIMIT) as i32,
            )
        };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(n as usize)
    }

    fn flush(&mut self) -> Result<()> {
        let n = unsafe { hdfsFlush(self.fs.as_raw(), self.f) };

        if n == -1 {
            return Err(Error::last_os_error());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientBuilder;

    #[test]
    fn test_file_build() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");

        let path = uuid::Uuid::new_v4().to_string();

        let f = fs
            .open_file()
            .create(true)
            .write(true)
            .open(&format!("/tmp/{path}"))
            .expect("open file success");

        assert!(!f.f.is_null());
        assert!(!f.fs.as_raw().is_null());
    }

    #[test]
    fn test_file_write() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");

        let path = uuid::Uuid::new_v4().to_string();

        let mut f = fs
            .open_file()
            .create(true)
            .write(true)
            .open(&format!("/tmp/{path}"))
            .expect("open file success");

        let n = f
            .write("Hello, World!".as_bytes())
            .expect("write must success");
        assert_eq!(n, 13)
    }

    #[test]
    fn test_zero_copy_error_mapping() {
        for code in [libc::EOPNOTSUPP, libc::EPROTONOSUPPORT] {
            let error = map_zero_copy_error(Error::from_raw_os_error(code));
            assert_eq!(error.kind(), ErrorKind::Unsupported);
        }

        let error = map_zero_copy_error(Error::from_raw_os_error(libc::EIO));
        assert_ne!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn test_file_read() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");

        let path = uuid::Uuid::new_v4().to_string();

        let mut f = fs
            .open_file()
            .create(true)
            .write(true)
            .open(&format!("/tmp/{path}"))
            .expect("open file success");

        let n = f
            .write("Hello, World!".as_bytes())
            .expect("write must success");
        assert_eq!(n, 13)
    }
}
