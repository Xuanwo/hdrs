use std::ffi::CString;
use std::io;
use std::sync::Arc;

use errno::{set_errno, Errno};
use hdfs_sys::*;
use log::{debug, warn};

use crate::metadata::Metadata;
use crate::{OpenOptions, Readdir};

/// A connection to an HDFS cluster.
///
/// Each successful connect creates an independent Hadoop `FileSystem` instance.
/// The connection stays open while the client, its open options, or its files
/// are alive.
///
/// # Examples
///
/// ```no_run
/// use hdrs::{Client, ClientBuilder};
///
/// let fs = ClientBuilder::new("default")
///     .with_user("default")
///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
///     .connect();
/// ```
#[derive(Debug)]
pub struct Client {
    fs: Arc<FileSystem>,
}

/// Owns the JNI global reference returned by a successful force-new connect.
#[derive(Debug)]
pub(crate) struct FileSystem(hdfsFS);

// libhdfs supports using the same hdfsFS handle from multiple threads.
unsafe impl Send for FileSystem {}
unsafe impl Sync for FileSystem {}

impl FileSystem {
    pub(crate) fn as_raw(&self) -> hdfsFS {
        self.0
    }

    pub(crate) fn metadata(&self, path: &str) -> io::Result<Metadata> {
        set_errno(Errno(0));

        let path = CString::new(path)?;
        let info = unsafe { hdfsGetPathInfo(self.as_raw(), path.as_ptr()) };
        if info.is_null() {
            return Err(io::Error::last_os_error());
        }

        let metadata = unsafe { Metadata::from(*info) };
        unsafe { hdfsFreeFileInfo(info, 1) };
        Ok(metadata)
    }
}

impl Drop for FileSystem {
    fn drop(&mut self) {
        // libhdfs releases the JNI reference even if Java FileSystem.close fails.
        if unsafe { hdfsDisconnect(self.0) } != 0 {
            warn!(
                "failed to disconnect HDFS client: {}",
                io::Error::last_os_error()
            );
        }
    }
}

/// The builder of connecting to hdfs clusters.
///
/// # Examples
///
/// ```no_run
/// use hdrs::{Client, ClientBuilder};
///
/// let fs = ClientBuilder::new("default")
///     .with_user("default")
///     .with_kerberos_ticket_cache_path("/tmp/krb5_111")
///     .connect();
/// ```
pub struct ClientBuilder {
    name_node: String,
    user: Option<String>,
    kerberos_ticket_cache_path: Option<String>,
    config: Vec<(String, String)>,
}

impl ClientBuilder {
    /// Create a ClientBuilder with name node
    ///
    /// Returns an [`hdrs::ClientBuilder`]
    ///
    /// # Notes
    ///
    /// The NameNode to use.
    ///
    /// If the string given is profile name like 'default', the related
    /// NameNode configuration will be used (from the XML configuration
    /// files).
    ///
    /// If the string starts with a protocol type such as `file://` or
    /// `hdfs://`, this protocol type will be used. If not, the `hdfs://`
    /// protocol type will be used. You may specify a NameNode port in the
    /// usual way by passing a string of the format `hdfs://<hostname>:<port>`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let builder = ClientBuilder::new("default");
    /// ```
    pub fn new(name_node: &str) -> ClientBuilder {
        ClientBuilder {
            name_node: name_node.to_string(),
            user: None,
            kerberos_ticket_cache_path: None,
            config: Vec::new(),
        }
    }

    /// Set the user for existing ClientBuilder
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let client = ClientBuilder::new("default").with_user("default").connect();
    /// ```
    pub fn with_user(mut self, user: &str) -> ClientBuilder {
        self.user = Some(user.to_string());
        self
    }

    /// Set the krb5 ticket cache path for existing ClientBuilder
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let mut client = ClientBuilder::new("default")
    ///     .with_kerberos_ticket_cache_path("/tmp/krb5_1001")
    ///     .connect();
    /// ```
    pub fn with_kerberos_ticket_cache_path(
        mut self,
        kerberos_ticket_cache_path: &str,
    ) -> ClientBuilder {
        self.kerberos_ticket_cache_path = Some(kerberos_ticket_cache_path.to_string());
        self
    }

    /// Set an arbitrary hadoop Configuration key on the underlying hdfsBuilder
    /// (`hdfsBuilderConfSetStr`), applied before connect.
    ///
    /// Later calls override earlier calls for the same key. Distinct keys are all
    /// applied.
    ///
    /// Each connect applies these settings to its own Hadoop `FileSystem` instance.
    ///
    /// Useful when the process has no core-site.xml/hdfs-site.xml on its classpath,
    /// e.g. to supply HA nameservice definitions programmatically.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("hdfs://ns")
    ///     .with_config("dfs.nameservices", "ns")
    ///     .connect();
    /// ```
    pub fn with_config(mut self, key: &str, value: &str) -> ClientBuilder {
        self.config.push((key.to_string(), value.to_string()));
        self
    }

    /// Connect for existing ClientBuilder to get a hdfs client
    ///
    /// Returns an [`io::Result`] if any error happens.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let mut client = ClientBuilder::new("default").connect();
    /// ```
    pub fn connect(self) -> io::Result<Client> {
        set_errno(Errno(0));

        debug!("connect name node {}", self.name_node);

        // Validate and retain the strings before allocating the builder, which
        // borrows them until hdfsBuilderConnect consumes it.
        let name_node = CString::new(self.name_node.as_bytes())?;
        let user = self.user.map(CString::new).transpose()?;
        let ticket_cache_path = self
            .kerberos_ticket_cache_path
            .map(CString::new)
            .transpose()?;
        let config_pairs = self
            .config
            .iter()
            .map(|(key, value)| {
                Ok((
                    CString::new(key.as_bytes())?,
                    CString::new(value.as_bytes())?,
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;

        let builder = unsafe { hdfsNewBuilder() };
        if builder.is_null() {
            return Err(io::Error::last_os_error());
        }

        let fs = unsafe {
            // Disconnecting a cached FileSystem would also close its live peers.
            hdfsBuilderSetForceNewInstance(builder);
            hdfsBuilderSetNameNode(builder, name_node.as_ptr());
            if let Some(user) = &user {
                hdfsBuilderSetUserName(builder, user.as_ptr());
            }
            if let Some(ticket_cache_path) = &ticket_cache_path {
                hdfsBuilderSetKerbTicketCachePath(builder, ticket_cache_path.as_ptr());
            }

            // libhdfs prepends options. Insert them in reverse order so the
            // last with_config for a key is the last value applied.
            for (key, value) in config_pairs.iter().rev() {
                let error_code = hdfsBuilderConfSetStr(builder, key.as_ptr(), value.as_ptr());
                if error_code != 0 {
                    hdfsFreeBuilder(builder);
                    return Err(io::Error::from_raw_os_error(error_code.abs()));
                }
            }

            hdfsBuilderConnect(builder)
        };
        if fs.is_null() {
            return Err(io::Error::last_os_error());
        }

        let client = Client {
            fs: Arc::new(FileSystem(fs)),
        };
        debug!("name node {} connected", self.name_node);
        Ok(client)
    }
}

impl Client {
    /// Open will create a stream builder for later IO operations.
    ///
    /// The returned options keep the connection alive after the client is dropped.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let open_options = fs.open_file();
    /// ```
    pub fn open_file(&self) -> OpenOptions {
        OpenOptions::new(Arc::clone(&self.fs))
    }

    /// Delete a file.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.remove_file("/tmp/hello.txt");
    /// ```
    pub fn remove_file(&self, path: &str) -> io::Result<()> {
        debug!("remove file {}", path);

        let n = unsafe {
            let p = CString::new(path)?;
            hdfsDelete(self.fs.as_raw(), p.as_ptr(), false.into())
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        debug!("delete file {} finished", path);
        Ok(())
    }

    /// Rename a file.
    ///
    /// **ATTENTION**: the destination directory must exist.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.rename_file("/tmp/hello.txt._COPY_", "/tmp/hello.txt");
    /// ```
    pub fn rename_file(&self, old_path: &str, new_path: &str) -> io::Result<()> {
        debug!("rename file {} -> {}", old_path, new_path);

        let n = {
            let old_path = CString::new(old_path)?;
            let new_path = CString::new(new_path)?;
            unsafe { hdfsRename(self.fs.as_raw(), old_path.as_ptr(), new_path.as_ptr()) }
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        debug!("rename file {} -> {} finished", old_path, new_path);
        Ok(())
    }

    /// Copy a file.
    ///
    /// **ATTENTION**: `dst_path` must be the full path of the destination file,
    /// and its parent directory must already exist.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.copy_file("/tmp/hello.txt", "/tmp/hello-copy.txt");
    /// ```
    pub fn copy_file(&self, src_path: &str, dst_path: &str) -> io::Result<()> {
        debug!("copy file {} -> {}", src_path, dst_path);

        let n = {
            let src_path = CString::new(src_path)?;
            let dst_path = CString::new(dst_path)?;
            let fs = self.fs.as_raw();
            unsafe { hdfsCopy(fs, src_path.as_ptr(), fs, dst_path.as_ptr()) }
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        debug!("copy file {} -> {} finished", src_path, dst_path);
        Ok(())
    }

    /// Truncate a file to the given length.
    ///
    /// Returns `true` when the truncation has completed and the file is
    /// immediately available for further writes. Returns `false` while HDFS
    /// still has to recover the last block, including a recovery that is
    /// already in progress from an earlier call.
    ///
    /// `false` does not necessarily mean that the file still reports its old
    /// length: HDFS updates the visible length before the last block finishes
    /// recovering, in particular when it recovers the block using
    /// copy-on-truncate. The reported file length is therefore not a
    /// completion signal.
    ///
    /// The caller must wait for recovery to finish before updating the file
    /// again. Hadoop exposes the completion state through
    /// `DistributedFileSystem.isFileClosed`; hdrs does not wrap that API.
    /// Retrying `truncate_file` with the same length is not a reliable wait:
    /// on Hadoop 3.1.3 and 3.2.1, a retry during copy-on-truncate recovery can
    /// fail with Hadoop's `AlreadyBeingCreatedException` instead of returning
    /// `false`.
    ///
    /// Truncating to a larger length, or truncating a path that does not
    /// exist, is an error.
    ///
    /// # Notes
    ///
    /// This API requires Hadoop 2.7 or later and is only available with the
    /// `hdfs_2_7` feature enabled.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::io;
    ///
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let fs = ClientBuilder::new("default")
    ///         .with_user("default")
    ///         .connect()?;
    ///
    ///     if !fs.truncate_file("/tmp/hello.txt", 5)? {
    ///         // HDFS is still recovering the last block. The file may already
    ///         // report the new length, but it is not ready for writes until
    ///         // recovery finishes.
    ///         return Err(io::Error::new(
    ///             io::ErrorKind::WouldBlock,
    ///             "HDFS is still recovering the truncated block",
    ///         )
    ///         .into());
    ///     }
    ///
    ///     Ok(())
    /// }
    /// ```
    #[cfg(feature = "hdfs_2_7")]
    pub fn truncate_file(&self, path: &str, length: u64) -> io::Result<bool> {
        debug!("truncate file {} to {}", path, length);

        let length = i64::try_from(length).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "file length exceeds the i64 range supported by HDFS",
            )
        })?;
        let path = CString::new(path)?;

        // hdfsTruncateFile returns 1 if the truncation completed, 0 if a
        // background block recovery is still pending, and -1 on error.
        let n = unsafe { hdfsTruncateFile(self.fs.as_raw(), path.as_ptr(), length) };

        match n {
            1 => {
                debug!("truncate file finished");
                Ok(true)
            }
            0 => {
                debug!("truncate file last block recovery pending");
                Ok(false)
            }
            _ => Err(io::Error::last_os_error()),
        }
    }

    /// Delete a dir.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.remove_dir("/tmp/xxx");
    /// ```
    pub fn remove_dir(&self, path: &str) -> io::Result<()> {
        debug!("remove dir {}", path);

        let n = unsafe {
            let p = CString::new(path)?;
            hdfsDelete(self.fs.as_raw(), p.as_ptr(), false.into())
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        debug!("delete dir {} finished", path);
        Ok(())
    }

    /// Delete a dir recursively.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.remove_dir_all("/tmp/xxx/");
    /// ```
    pub fn remove_dir_all(&self, path: &str) -> io::Result<()> {
        debug!("remove dir all {}", path);

        let n = unsafe {
            let p = CString::new(path)?;
            hdfsDelete(self.fs.as_raw(), p.as_ptr(), true.into())
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        debug!("delete dir all {} finished", path);
        Ok(())
    }

    /// Stat a path to get file info.
    ///
    /// # Examples
    ///
    /// ## Stat a path to file info
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let fi = fs.metadata("/tmp/hello.txt");
    /// ```
    ///
    /// ## Stat a non-exist path
    ///
    /// ```no_run
    /// use std::io;
    ///
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let fi = fs.metadata("/tmp/not-exist.txt");
    /// assert!(fi.is_err());
    /// assert_eq!(fi.unwrap_err().kind(), io::ErrorKind::NotFound)
    /// ```
    pub fn metadata(&self, path: &str) -> io::Result<Metadata> {
        self.fs.metadata(path)
    }

    /// readdir will read file entries from a file.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let fis = fs.read_dir("/tmp/hello/");
    /// ```
    pub fn read_dir(&self, path: &str) -> io::Result<Readdir> {
        set_errno(Errno(0));

        let mut entries = 0;
        let hfis = unsafe {
            let p = CString::new(path)?;
            hdfsListDirectory(self.fs.as_raw(), p.as_ptr(), &mut entries)
        };

        // hfis will be NULL on error or empty directory.
        // We will try to check last_os_error's code.
        // - If there is no error, return empty vec directly.
        // - If errno == 0, there is no error, return empty vec directly.
        // - If errno != 0, return the last os error.
        if hfis.is_null() {
            let e = io::Error::last_os_error();

            return match e.raw_os_error() {
                None => Ok(Vec::new().into()),
                Some(0) => Ok(Vec::new().into()),
                Some(_) => Err(e),
            };
        }

        let mut fis = Vec::with_capacity(entries as usize);

        for i in 0..entries {
            let m = unsafe { Metadata::from(*hfis.offset(i as isize)) };

            fis.push(m)
        }

        // Make sure hfis has been freed.
        unsafe { hdfsFreeFileInfo(hfis, entries) };

        Ok(fis.into())
    }

    /// mkdir create dir and all it's parent directories.
    ///
    /// The behavior is similar to `mkdir -p /path/to/dir`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use hdrs::{Client, ClientBuilder};
    ///
    /// let fs = ClientBuilder::new("default")
    ///     .with_user("default")
    ///     .connect()
    ///     .expect("client connect succeed");
    /// let _ = fs.create_dir("/tmp");
    /// ```
    pub fn create_dir(&self, path: &str) -> io::Result<()> {
        let n = unsafe {
            let p = CString::new(path)?;
            hdfsCreateDirectory(self.fs.as_raw(), p.as_ptr())
        };

        if n == -1 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use log::debug;

    use crate::client::ClientBuilder;

    #[test]
    fn test_client_connect() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");
        assert!(!fs.fs.as_raw().is_null())
    }

    #[test]
    fn test_client_open() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");

        let path = uuid::Uuid::new_v4().to_string();

        let _ = fs.open_file().read(true).open(&format!("/tmp/{path}"));
    }

    #[test]
    fn test_client_stat() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");
        debug!("Client: {:?}", fs);

        let path = uuid::Uuid::new_v4().to_string();

        let f = fs.metadata(&format!("/tmp/{path}"));
        assert!(f.is_err());
        assert_eq!(f.unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn test_client_readdir() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");
        debug!("Client: {:?}", fs);

        let f = fs.read_dir("/tmp").expect("open file success");
        debug!("Metadata: {:?}", f);
        assert!(f.len() > 0)
    }

    #[test]
    fn test_client_mkdir() {
        let _ = env_logger::try_init();

        let fs = ClientBuilder::new("default")
            .connect()
            .expect("init success");
        debug!("Client: {:?}", fs);

        fs.create_dir("/tmp")
            .expect("mkdir on exist dir should succeed");
    }
}
