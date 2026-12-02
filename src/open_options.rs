use std::ffi::{c_char, c_int, c_short, CString};
use std::io::{Error, ErrorKind, Result};
use std::sync::Arc;

use hdfs_sys::*;
use log::debug;

use crate::client::FileSystem;
use crate::File;

/// Options and flags which can be used to configure how a file is opened.
///
/// This builder exposes the ability to configure how a [`File`] is opened and
/// what operations are permitted on the open file.
///
/// # Examples
///
/// Opening a file to read:
///
/// ```no_run
/// use hdrs::{Client, ClientBuilder};
///
/// let fs = ClientBuilder::new("default")
///     .with_user("default")
///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
///     .connect()
///     .expect("client connect succeed");
/// let file = fs.open_file().read(true).open("foo.txt");
/// ```
///
/// Opening a file for both reading and writing, as well as creating it if it
/// doesn't exist:
///
/// ```no_run
/// use hdrs::{Client, ClientBuilder};
///
/// let fs = ClientBuilder::new("default")
///     .with_user("default")
///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
///     .connect()
///     .expect("client connect succeed");
/// let file = fs
///     .open_file()
///     .read(true)
///     .write(true)
///     .create(true)
///     .open("foo.txt");
/// ```
#[derive(Debug, Clone)]
pub struct OpenOptions {
    fs: Arc<FileSystem>,

    read: bool,
    write: bool,
    append: bool,
    truncate: bool,
    create: bool,
    create_new: bool,
    buffer_size: usize,
    replication: usize,
    blocksize: usize,
}

impl OpenOptions {
    pub(crate) fn new(fs: Arc<FileSystem>) -> Self {
        OpenOptions {
            fs,

            read: false,
            write: false,
            append: false,
            truncate: false,
            create: false,
            create_new: false,
            buffer_size: 0,
            replication: 0,
            blocksize: 0,
        }
    }

    /// Sets size of buffer for read/write.
    ///
    /// Pass `0` if you want to use the default configured values.
    ///
    /// # Hadoop 2.9 and later
    ///
    /// libhdfs routes `hdfsOpenFile` through its stream builder. The builder
    /// rejects buffer-size changes on read streams and `hdfsOpenFile` ignores
    /// that error, so nonzero read buffer sizes fall back to the configured
    /// default. Write streams still honor the requested size.
    ///
    /// `0` by default.
    pub fn with_buffer_size(&mut self, buffer_size: usize) -> &mut Self {
        self.buffer_size = buffer_size;
        self
    }

    /// Sets block replication.
    ///
    /// Pass `0` if you want to use the default configured values.
    ///
    /// `0` by default.
    pub fn with_replication(&mut self, replication: usize) -> &mut Self {
        self.replication = replication;
        self
    }

    /// Sets size of block.
    ///
    /// Pass `0` if you want to use the default configured values.
    ///
    /// Block sizes above [`i32::MAX`] are supported for write-only creation
    /// and overwrite when the `hdfs_2_9` feature is enabled. They use
    /// libhdfs's stream builder, so the resulting binary needs Hadoop 2.9 or
    /// later at runtime. Append opens cannot apply a block size, and without
    /// the feature or for any other access mode, such a size returns
    /// [`ErrorKind::InvalidInput`].
    ///
    /// `0` by default.
    pub fn with_blocksize(&mut self, blocksize: usize) -> &mut Self {
        self.blocksize = blocksize;
        self
    }

    /// Sets the option for read access.
    ///
    /// This option, when true, will indicate that the file should be
    /// `read`-able if opened.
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
    /// let file = fs.open_file().read(true).open("foo.txt");
    /// ```
    pub fn read(&mut self, read: bool) -> &mut Self {
        self.read = read;
        self
    }

    /// Sets the option for write access.
    ///
    /// This option, when true, will indicate that the file should be
    /// `write`-able if opened.
    ///
    /// If the file already exists, any write calls on it will overwrite its
    /// contents, without truncating it.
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
    /// let file = fs.open_file().write(true).open("foo.txt");
    /// ```
    pub fn write(&mut self, write: bool) -> &mut Self {
        self.write = write;
        self
    }

    /// Sets the option for the append mode.
    ///
    /// This option, when true, means that writes will append to a file instead
    /// of overwriting previous contents.
    /// Note that setting `.write(true).append(true)` has the same effect as
    /// setting only `.append(true)`.
    ///
    /// One maybe obvious note when using append-mode: make sure that all data
    /// that belongs together is written to the file in one operation. This
    /// can be done by concatenating strings before passing them to [`write()`],
    /// or using a buffered writer (with a buffer of adequate size),
    /// and calling [`flush()`] when the message is complete.
    ///
    /// If a file is opened with both read and append access, beware that after
    /// opening, and after every write, the position for reading may be set at the
    /// end of the file. So, before writing, save the current position (using
    /// <code>[seek]\([SeekFrom]::[Current]\(0))</code>), and restore it before the next read.
    ///
    /// ## Note
    ///
    /// This function doesn't create the file if it doesn't exist. Use the
    /// [`OpenOptions::create`] method to do so.
    ///
    /// [`write()`]: Write::write "io::Write::write"
    /// [`flush()`]: Write::flush "io::Write::flush"
    /// [seek]: Seek::seek "io::Seek::seek"
    /// [Current]: SeekFrom::Current "io::SeekFrom::Current"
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
    /// let file = fs.open_file().append(true).open("foo.txt");
    /// ```
    pub fn append(&mut self, append: bool) -> &mut Self {
        self.append = append;
        self
    }

    /// Sets the option for truncating a previous file.
    ///
    /// If a file is successfully opened with this option set it will truncate
    /// the file to 0 length if it already exists.
    ///
    /// The file must be opened with write access for truncate to work.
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
    /// let file = fs.open_file().truncate(true).open("foo.txt");
    /// ```
    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.truncate = truncate;
        self
    }

    /// Sets the option to create a new file, or open it if it already exists.
    ///
    /// In order for the file to be created, [`OpenOptions::write`] or
    /// [`OpenOptions::append`] access must be used.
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
    /// let file = fs.open_file().create(true).open("foo.txt");
    /// ```
    pub fn create(&mut self, create: bool) -> &mut Self {
        self.create = create;
        self
    }

    /// Sets the option to create a new file, failing if it already exists.
    ///
    /// No file is allowed to exist at the target location, also no (dangling) symlink. In this
    /// way, if the call succeeds, the file returned is guaranteed to be new.
    ///
    /// This option is useful because it is atomic. Otherwise between checking
    /// whether a file exists and creating a new one, the file may have been
    /// created by another process (a TOCTOU race condition / attack).
    ///
    /// If `.create_new(true)` is set, [`.create()`] and [`.truncate()`] are
    /// ignored.
    ///
    /// The file must be opened with write or append access in order to create
    /// a new file.
    ///
    /// # Unsupported
    ///
    /// libhdfs, the native client behind this crate, has no supported atomic
    /// no-overwrite primitive. It accepts `O_CREAT | O_EXCL` but only prints a
    /// warning and still creates the file with overwrite semantics.
    ///
    /// [`OpenOptions::open`] therefore rejects `create_new(true)` with
    /// [`ErrorKind::Unsupported`] before calling into libhdfs, and the target
    /// path is left untouched. When the `async_file` feature is enabled,
    /// `async_open` shares the same checks and rejects it the same way.
    ///
    /// `create_new` only controls exclusive creation and defaults to `false`.
    /// Setting it never changes [`OpenOptions::create`] or
    /// [`OpenOptions::truncate`]: callers that do not request `create_new(true)`
    /// keep the ordinary creation behavior configured through those options.
    ///
    /// [`.create()`]: OpenOptions::create
    /// [`.truncate()`]: OpenOptions::truncate
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::io::ErrorKind;
    ///
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let err = fs
    ///     .open_file()
    ///     .write(true)
    ///     .create_new(true)
    ///     .open("foo.txt")
    ///     .expect_err("create_new is unsupported");
    /// assert_eq!(err.kind(), ErrorKind::Unsupported);
    /// ```
    pub fn create_new(&mut self, create_new: bool) -> &mut Self {
        self.create_new = create_new;
        self
    }

    /// Borrowed from rust-lang
    fn get_access_mode(&self) -> Result<libc::c_int> {
        match (self.read, self.write, self.append) {
            (true, false, false) => Ok(libc::O_RDONLY),
            (false, true, false) => Ok(libc::O_WRONLY),
            (true, true, false) => Ok(libc::O_RDWR),
            (false, _, true) => Ok(libc::O_WRONLY | libc::O_APPEND),
            (true, _, true) => Ok(libc::O_RDWR | libc::O_APPEND),
            (false, false, false) => Err(Error::from_raw_os_error(libc::EINVAL)),
        }
    }

    /// Borrowed from rust-lang
    fn get_creation_mode(&self) -> Result<libc::c_int> {
        match (self.write, self.append) {
            (true, false) => {}
            (false, false) => {
                if self.truncate || self.create || self.create_new {
                    return Err(Error::from_raw_os_error(libc::EINVAL));
                }
            }
            (_, true) => {
                if self.truncate && !self.create_new {
                    return Err(Error::from_raw_os_error(libc::EINVAL));
                }
            }
        }

        Ok(match (self.create, self.truncate, self.create_new) {
            (false, false, false) => 0,
            (true, false, false) => libc::O_CREAT,
            (false, true, false) => libc::O_TRUNC,
            (true, true, false) => libc::O_CREAT | libc::O_TRUNC,
            (_, _, true) => libc::O_CREAT | libc::O_EXCL,
        })
    }

    /// Opens a file at `path` with the options specified by `self`.
    ///
    /// # Errors
    ///
    /// This function will return an error under a number of different
    /// circumstances. Some of these error conditions are listed here, together
    /// with their [`io::ErrorKind`]. The mapping to [`io::ErrorKind`]s is not
    /// part of the compatibility contract of the function.
    ///
    /// * [`NotFound`]: The specified file does not exist and neither `create`
    ///   or `create_new` is set.
    /// * [`NotFound`]: One of the directory components of the file path does
    ///   not exist.
    /// * [`PermissionDenied`]: The user lacks permission to get the specified
    ///   access rights for the file.
    /// * [`PermissionDenied`]: The user lacks permission to open one of the
    ///   directory components of the specified path.
    /// * [`Unsupported`]: `create_new` was specified, but libhdfs cannot
    ///   create files atomically without overwriting.
    /// * [`InvalidInput`]: Invalid combinations of open options (truncate
    ///   without write access, no access mode set, incompatible integer values,
    ///   a path too long for libhdfs, etc.).
    ///
    /// The following errors don't match any existing [`io::ErrorKind`] at the moment:
    /// * One of the directory components of the specified file path
    ///   was not, in fact, a directory.
    /// * Filesystem-level errors: full disk, write permission
    ///   requested on a read-only file system, exceeded disk quota, too many
    ///   open files, too long filename, too many symbolic links in the
    ///   specified path (Unix-like systems only), etc.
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
    /// let file = fs.open_file().write(true).open("foo.txt");
    /// ```
    ///
    /// [`InvalidInput`]: io::ErrorKind::InvalidInput
    /// [`NotFound`]: io::ErrorKind::NotFound
    /// [`PermissionDenied`]: io::ErrorKind::PermissionDenied
    /// [`Unsupported`]: ErrorKind::Unsupported
    pub fn open(&self, path: &str) -> Result<File> {
        // libhdfs accepts O_CREAT | O_EXCL but only warns and still creates the
        // file with overwrite semantics, so the atomic no-overwrite guarantee
        // cannot be provided. Reject the request before the native open instead
        // of silently degrading it to `create`.
        if self.create_new {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "create_new is not supported: libhdfs cannot create files atomically without overwriting",
            ));
        }

        let flags = libc::O_CLOEXEC | self.get_access_mode()? | self.get_creation_mode()?;

        // libhdfs's append path calls FileSystem.append(Path), which has no
        // block-size parameter. Reject a large block size instead of silently
        // appending with a different block size.
        if self.append && self.blocksize > i32::MAX as usize {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "block sizes above `i32::MAX` are not supported for append",
            ));
        }

        // Hadoop 2.9's stream builder stores strlen(path) in a C int and
        // allocates sizeof(struct hdfsStreamBuilder) + strlen(path). The
        // struct's trailing path[1] holds the NUL. Reject paths that do not
        // fit before either native open path allocates.
        validate_native_path(path)?;

        debug!("open file {} with flags {}", path, flags);
        let b = unsafe {
            let p = CString::new(path)?;
            let buffer_size: c_int = self.buffer_size.try_into().map_err(|_| {
                Error::new(
                    ErrorKind::InvalidInput,
                    format!("`buffer_size` {} exceeds valid `c_int`", self.buffer_size),
                )
            })?;
            let replication: c_short = self.replication.try_into().map_err(|_| {
                Error::new(
                    ErrorKind::InvalidInput,
                    format!("`replication` {} exceeds valid `c_short`", self.replication),
                )
            })?;
            open_native_file(
                self.fs.as_raw(),
                p.as_ptr(),
                flags,
                buffer_size,
                replication,
                self.blocksize,
            )?
        };

        let file = File::new(Arc::clone(&self.fs), b, path);
        debug!("file {} with flags {} opened", path, flags);
        Ok(file)
    }

    #[cfg(feature = "async_file")]
    pub async fn async_open(&self, path: &str) -> Result<super::AsyncFile> {
        let opt = self.clone();
        let path = path.to_string();

        let file = blocking::unblock(move || opt.open(&path)).await?;
        Ok(super::AsyncFile::new(file, false))
    }
}

/// Opens a file through libhdfs with the configured stream settings.
///
/// Sizes that fit the legacy `hdfsOpenFile` parameter keep using that entry
/// point. The Hadoop 2.9 stream builder is only used for the opt-in large
/// block path, so the default build keeps its 2.6 ABI requirement.
///
/// # Safety
///
/// `fs` must be a valid libhdfs filesystem and `path` a valid C string.
unsafe fn open_native_file(
    fs: hdfsFS,
    path: *const c_char,
    flags: c_int,
    buffer_size: c_int,
    replication: c_short,
    blocksize: usize,
) -> Result<hdfsFile> {
    #[cfg(feature = "hdfs_2_9")]
    {
        if blocksize > i32::MAX as usize {
            return unsafe {
                open_native_file_with_stream_builder(
                    fs,
                    path,
                    flags,
                    buffer_size,
                    replication,
                    blocksize,
                )
            };
        }
    }

    let blocksize: i32 = blocksize.try_into().map_err(|_| {
        Error::new(
            ErrorKind::InvalidInput,
            format!(
                "`blocksize` {blocksize} exceeds valid `i32`; enable the `hdfs_2_9` feature to use larger block sizes"
            ),
        )
    })?;

    let file = unsafe { hdfsOpenFile(fs, path, flags, buffer_size, replication, blocksize) };
    if file.is_null() {
        return Err(Error::last_os_error());
    }
    Ok(file)
}

/// Opens a file through the Hadoop 2.9 stream builder.
///
/// The builder must be built or freed on every path. `hdfsStreamBuilderBuild`
/// consumes it on both success and failure.
///
/// # Safety
///
/// `fs` must be a valid libhdfs filesystem and `path` a valid C string.
#[cfg(feature = "hdfs_2_9")]
unsafe fn open_native_file_with_stream_builder(
    fs: hdfsFS,
    path: *const c_char,
    flags: c_int,
    buffer_size: c_int,
    replication: c_short,
    blocksize: usize,
) -> Result<hdfsFile> {
    // libhdfs rejects the block size and replication setters unless the stream
    // is write-only. Reject early so the file is not opened without the
    // requested block size.
    if flags & libc::O_ACCMODE != libc::O_WRONLY {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "block sizes above `i32::MAX` require a write-only open",
        ));
    }

    let blocksize: i64 = blocksize.try_into().map_err(|_| {
        Error::new(
            ErrorKind::InvalidInput,
            format!("`blocksize` {blocksize} exceeds valid `i64`"),
        )
    })?;

    let builder = unsafe { hdfsStreamBuilderAlloc(fs, path, flags) };
    if builder.is_null() {
        return Err(Error::last_os_error());
    }

    if buffer_size != 0 && unsafe { hdfsStreamBuilderSetBufferSize(builder, buffer_size) } != 0 {
        return Err(unsafe { free_stream_builder_with_error(builder) });
    }
    if replication != 0 && unsafe { hdfsStreamBuilderSetReplication(builder, replication) } != 0 {
        return Err(unsafe { free_stream_builder_with_error(builder) });
    }
    if unsafe { hdfsStreamBuilderSetDefaultBlockSize(builder, blocksize) } != 0 {
        return Err(unsafe { free_stream_builder_with_error(builder) });
    }

    // Build frees the builder whether the open succeeds or fails. Its error is
    // reported through the returned null handle and errno, like hdfsOpenFile.
    // Capture errno here, while the caller's CString is still alive.
    let file = unsafe { hdfsStreamBuilderBuild(builder) };
    if file.is_null() {
        return Err(Error::last_os_error());
    }
    Ok(file)
}

/// Captures the pending native error before freeing a builder that was not
/// built.
///
/// # Safety
///
/// `builder` must come from `hdfsStreamBuilderAlloc` and must not have been
/// passed to `hdfsStreamBuilderBuild`.
#[cfg(feature = "hdfs_2_9")]
unsafe fn free_stream_builder_with_error(builder: *mut hdfsStreamBuilder) -> Error {
    let error = Error::last_os_error();
    unsafe { hdfsStreamBuilderFree(builder) };
    error
}

/// Returns whether a path and its terminating NUL fit in the native
/// allocation used by libhdfs 2.9.
///
/// Hadoop 2.9 through 3.2 store `strlen(path)` in a C `int` and allocate
/// `sizeof(struct hdfsStreamBuilder) + path_len`. The struct's trailing
/// `path[1]` holds the NUL, so the path plus its terminator must fit in the
/// positive `int` range before either native open path is entered.
fn path_fits_native_allocation(path_len: usize) -> bool {
    path_len
        .checked_add(1)
        .is_some_and(|len_with_nul| len_with_nul <= i32::MAX as usize)
}

fn validate_native_path(path: &str) -> Result<()> {
    if !path_fits_native_allocation(path.len()) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            format!(
                "path length {} plus a terminating NUL exceeds the libhdfs native limit",
                path.len()
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::path_fits_native_allocation;

    #[test]
    fn test_path_fits_native_allocation() {
        assert!(path_fits_native_allocation(0));
        assert!(path_fits_native_allocation(i32::MAX as usize - 1));
        assert!(!path_fits_native_allocation(i32::MAX as usize));
        assert!(!path_fits_native_allocation(usize::MAX));
    }
}
