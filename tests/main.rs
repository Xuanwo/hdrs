use std::{env, io};

use anyhow::Result;
use hdrs::ClientBuilder;
use log::debug;

#[test]
fn test_connect() -> Result<()> {
    dotenv::from_filename(".env").ok();

    let name_node = env::var("HDRS_NAMENODE")?;

    let fs = ClientBuilder::new(&name_node).connect();
    assert!(fs.is_ok());

    Ok(())
}

#[test]
fn test_files_outlive_client() -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};

    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let client = ClientBuilder::new(&name_node).connect()?;
    let peer = ClientBuilder::new(&name_node).connect()?;
    let mut options = client.open_file();
    drop(client);

    let mut writer = options.clone().create(true).write(true).open(&path)?;
    writer.write_all(b"hello world")?;
    writer.try_close()?;

    let mut reader = options.read(true).open(&path)?;
    drop(options);
    assert_eq!(reader.seek(SeekFrom::End(-5))?, 6);
    let mut tail = Vec::new();
    reader.read_to_end(&mut tail)?;
    assert_eq!(tail, b"world");
    drop(reader);

    assert_eq!(peer.metadata(&path)?.len(), 11);
    peer.remove_file(&path)?;
    Ok(())
}

#[cfg(feature = "async_file")]
#[tokio::test]
async fn test_async_file_outlives_client() -> Result<()> {
    use futures::AsyncWriteExt;
    use std::io::Read;

    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let client = ClientBuilder::new(&name_node).connect()?;
    let peer = ClientBuilder::new(&name_node).connect()?;
    let mut options = client.open_file();
    drop(client);

    let mut writer = options.create(true).write(true).async_open(&path).await?;
    drop(options);
    writer.write_all(b"hello world").await?;
    writer.close().await?;
    drop(writer);

    let mut contents = Vec::new();
    peer.open_file()
        .read(true)
        .open(&path)?
        .read_to_end(&mut contents)?;
    assert_eq!(contents, b"hello world");
    peer.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_mkdir() -> Result<()> {
    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    fs.create_dir(&path).expect("mkdir should succeed");
    fs.remove_dir(&path).expect("rmdir should succeed");

    Ok(())
}

#[test]
fn test_read_dir() -> Result<()> {
    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    fs.create_dir(&path).expect("mkdir should succeed");
    debug!("read dir {}", path);
    let readdir = fs.read_dir(&path).expect("readdir should succeed");
    debug!("readdir: {:?}", readdir);
    assert_eq!(readdir.len(), 0);

    Ok(())
}

#[test]
fn test_rename() -> Result<()> {
    use std::io::{Read, Write};

    dotenv::from_filename(".env").ok();

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    {
        let mut f = fs.open_file().create(true).write(true).open(&path)?;
        f.write_all(b"test file content")?;
        f.flush()?;
    }
    let new_path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    fs.rename_file(&path, &new_path)?;

    {
        let maybe_metadata = fs.metadata(&path);
        assert!(maybe_metadata.is_err());
        let err = maybe_metadata.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }
    {
        let maybe_metadata = fs.metadata(&new_path);
        assert!(maybe_metadata.is_ok());
        let metadata = maybe_metadata.unwrap();
        assert!(metadata.is_file());
    }
    {
        let mut f = fs.open_file().read(true).open(&new_path)?;
        let mut content = String::new();
        f.read_to_string(&mut content)?;
        assert_eq!(content.as_str(), "test file content");
    }

    Ok(())
}

#[test]
fn test_copy_file() -> Result<()> {
    use std::io::{Read, Write};

    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let src_path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let dst_path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    {
        let mut f = fs.open_file().create(true).write(true).open(&src_path)?;
        f.write_all(b"test file content")?;
        f.flush()?;
    }

    fs.copy_file(&src_path, &dst_path)?;

    {
        let metadata = fs.metadata(&src_path)?;
        assert!(metadata.is_file());
    }
    {
        let metadata = fs.metadata(&dst_path)?;
        assert!(metadata.is_file());
    }
    {
        let mut f = fs.open_file().read(true).open(&dst_path)?;
        let mut content = String::new();
        f.read_to_string(&mut content)?;
        assert_eq!(content.as_str(), "test file content");
    }

    fs.remove_file(&src_path)?;
    fs.remove_file(&dst_path)?;

    Ok(())
}

#[test]
fn test_create_new_is_unsupported() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    // A fresh path must not be created: create_new is rejected before the native open.
    let err = fs
        .open_file()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    assert_eq!(
        fs.metadata(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    // Ordinary create still works.
    let mut file = fs.open_file().create(true).write(true).open(&path)?;
    file.write_all(b"ordinary")?;
    file.try_close()?;

    // The rejected request must leave the existing file unchanged.
    let err = fs
        .open_file()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    let mut contents = String::new();
    fs.open_file()
        .read(true)
        .open(&path)?
        .read_to_string(&mut contents)?;
    assert_eq!(contents, "ordinary");

    // create_new(false) leaves an explicit create intact, so ordinary creation works.
    let mut file = fs
        .open_file()
        .write(true)
        .create(true)
        .create_new(false)
        .open(&path)?;
    file.write_all(b"replaced")?;
    file.try_close()?;
    let mut contents = String::new();
    fs.open_file()
        .read(true)
        .open(&path)?
        .read_to_string(&mut contents)?;
    assert_eq!(contents, "replaced");

    fs.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_create_new_option_independence() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let mut fixture = fs.open_file().create(true).write(true).open(&path)?;
    fixture.write_all(b"fixture")?;
    fixture.try_close()?;

    // create_new(false) must not clear an explicit create, so read + create
    // still fails validation instead of opening the file.
    assert_eq!(
        fs.open_file()
            .read(true)
            .create(true)
            .create_new(false)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // Repeated create_new toggles keep the explicit create as well.
    assert_eq!(
        fs.open_file()
            .read(true)
            .create(true)
            .create_new(true)
            .create_new(false)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // create(false) must not clear create_new, so the guarded rejection still runs.
    assert_eq!(
        fs.open_file()
            .write(true)
            .create_new(true)
            .create(false)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );

    // Disabling create_new without an explicit create keeps a read-only open valid.
    let mut contents = String::new();
    fs.open_file()
        .read(true)
        .create_new(true)
        .create_new(false)
        .open(&path)?
        .read_to_string(&mut contents)?;
    assert_eq!(contents, "fixture");

    // Defaults: no access mode is invalid, and read alone opens the fixture.
    assert_eq!(
        fs.open_file().open(&path).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(fs.open_file().read(true).open(&path).is_ok());

    fs.remove_file(&path)?;
    Ok(())
}

#[cfg(feature = "async_file")]
#[tokio::test]
async fn test_async_create_new_is_unsupported() -> Result<()> {
    use futures::AsyncWriteExt;

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let err = fs
        .open_file()
        .write(true)
        .create_new(true)
        .async_open(&path)
        .await
        .err()
        .expect("create_new must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    assert_eq!(
        fs.metadata(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    let mut file = fs
        .open_file()
        .create(true)
        .write(true)
        .async_open(&path)
        .await?;
    file.write_all(b"fixture").await?;
    file.close().await?;

    // The async path shares the options: create_new(false) keeps explicit create.
    let err = fs
        .open_file()
        .read(true)
        .create(true)
        .create_new(false)
        .async_open(&path)
        .await
        .err()
        .expect("read + create must fail validation");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // Disabling create_new without an explicit create keeps a read-only open valid.
    fs.open_file()
        .read(true)
        .create_new(true)
        .create_new(false)
        .async_open(&path)
        .await?;

    fs.remove_file(&path)?;
    Ok(())
}

#[cfg(not(feature = "hdfs_2_9"))]
#[test]
fn test_large_blocksize_requires_hdfs_2_9() -> Result<()> {
    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let err = fs
        .open_file()
        .create(true)
        .write(true)
        .with_blocksize(i32::MAX as usize + 1)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        fs.metadata(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    Ok(())
}

#[cfg(feature = "hdfs_2_9")]
#[test]
fn test_large_blocksize() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let blocksize = i32::MAX as usize + 1;

    // create_new is still rejected before the native open.
    let err = fs
        .open_file()
        .write(true)
        .create_new(true)
        .with_blocksize(blocksize)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    assert_eq!(
        fs.metadata(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    // Creation records a block size that does not fit the legacy i32 parameter.
    let mut writer = fs
        .open_file()
        .create(true)
        .write(true)
        .with_blocksize(blocksize)
        .open(&path)?;
    writer.write_all(b"large block size")?;
    writer.try_close()?;
    assert_eq!(fs.metadata(&path)?.block_size(), blocksize as i64);

    // Overwrite goes through the same path and updates the block size.
    // HDFS requires block sizes to be a multiple of the checksum size.
    let new_blocksize = blocksize + 512;
    let mut writer = fs
        .open_file()
        .create(true)
        .write(true)
        .with_blocksize(new_blocksize)
        .open(&path)?;
    writer.write_all(b"overwritten")?;
    writer.try_close()?;
    let metadata = fs.metadata(&path)?;
    assert_eq!(metadata.block_size(), new_blocksize as i64);
    assert_eq!(metadata.len(), 11);

    let mut contents = Vec::new();
    fs.open_file()
        .read(true)
        .open(&path)?
        .read_to_end(&mut contents)?;
    assert_eq!(contents, b"overwritten");

    // Large block sizes are only meaningful for write-only streams.
    assert_eq!(
        fs.open_file()
            .read(true)
            .with_blocksize(blocksize)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        fs.open_file()
            .read(true)
            .write(true)
            .with_blocksize(blocksize)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // Values that do not fit i64 fail before the native allocation.
    #[cfg(target_pointer_width = "64")]
    assert_eq!(
        fs.open_file()
            .create(true)
            .write(true)
            .with_blocksize(usize::MAX)
            .open(&path)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    fs.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_large_blocksize_append_is_rejected() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    // Single-node fixtures often keep the default replication of 3. Set the
    // fixture file's replication explicitly so appending does not require
    // replacing unavailable datanodes.
    let mut fixture = fs
        .open_file()
        .create(true)
        .write(true)
        .with_replication(1)
        .open(&path)?;
    fixture.write_all(b"before")?;
    fixture.try_close()?;
    assert_eq!(fs.metadata(&path)?.replication(), 1);

    let blocksize = i32::MAX as usize + 1;

    // create_new keeps its existing error precedence.
    let err = fs
        .open_file()
        .append(true)
        .create_new(true)
        .with_blocksize(blocksize)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);

    // libhdfs append has no block-size parameter, so a large request must fail
    // before the native open and leave the existing contents untouched.
    let err = fs
        .open_file()
        .append(true)
        .with_blocksize(blocksize)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let mut contents = Vec::new();
    fs.open_file()
        .read(true)
        .open(&path)?
        .read_to_end(&mut contents)?;
    assert_eq!(contents, b"before");

    // Ordinary append still works on an integrated cluster. The local
    // ChecksumFileSystem used by the default CI job rejects append.
    if env::var("HDRS_INTEGRATED_TEST").unwrap_or_default() == "on" {
        let mut appender = fs.open_file().append(true).open(&path)?;
        appender.write_all(b"-after")?;
        appender.try_close()?;

        let mut contents = Vec::new();
        fs.open_file()
            .read(true)
            .open(&path)?
            .read_to_end(&mut contents)?;
        assert_eq!(contents, b"before-after");
    }

    fs.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_open_path_nul_is_rejected() -> Result<()> {
    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let fs = ClientBuilder::new(&name_node).connect()?;

    let err = fs
        .open_file()
        .read(true)
        .open("/tmp/invalid\0path")
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    Ok(())
}

#[test]
fn test_file() -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let mut content = vec![0_u8; rand::random_range(1024..4 * 1024 * 1024)];
    rand::fill(&mut content);

    {
        // Write file
        debug!("test file write");
        let mut f = fs.open_file().create(true).write(true).open(&path)?;
        f.write_all(&content)?;
        // Flush file
        debug!("test file flush");
        f.flush()?;
        f.try_close()?;
    }

    {
        // Read file
        debug!("test file read");
        let mut f = fs.open_file().read(true).open(&path)?;
        let mut buf = Vec::new();
        let n = f.read_to_end(&mut buf)?;
        assert_eq!(n, content.len());
        assert_eq!(buf, content);
    }

    {
        // Read not exist file
        debug!("test not exist file read");
        let f = fs
            .open_file()
            .read(true)
            .open(&format!("{work_dir}{}", uuid::Uuid::new_v4()));
        assert!(f.is_err());
        assert_eq!(f.unwrap_err().kind(), io::ErrorKind::NotFound)
    }

    {
        // Stat file.
        debug!("test file stat");
        let fi = fs.metadata(&path)?;
        assert!(fi.is_file());
        assert_eq!(&path, fi.path());
        assert_eq!(fi.len(), content.len() as u64);
    }

    {
        // Seek file.
        debug!("test file seek");
        let mut f = fs.open_file().read(true).open(&path)?;
        let offset = content.len() / 2;
        let size = content.len() - offset;
        let mut buf = Vec::new();
        let _ = f.seek(SeekFrom::Start(offset as u64))?;
        let n = f.read_to_end(&mut buf)?;
        assert_eq!(n, size);
        assert_eq!(buf, content[offset..]);
    }

    {
        // Remove file
        debug!("test file remove");
        let result = fs.remove_file(&path);
        assert!(result.is_ok());
    }

    {
        // Stat it again, we should get a NotFound.
        debug!("test file stat again");
        let fi = fs.metadata(&path);
        assert!(fi.is_err());
        assert_eq!(fi.unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    Ok(())
}

#[cfg(feature = "async_file")]
#[tokio::test]
async fn test_async_close_releases_file() -> Result<()> {
    use futures::AsyncWriteExt;
    use std::io::Read;

    dotenv::from_filename(".env").ok();
    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let mut file = fs
        .open_file()
        .create(true)
        .write(true)
        .async_open(&path)
        .await?;
    file.write_all(b"payload").await?;
    file.close().await?;
    file.close().await?;

    // A completed close must release the write lease while AsyncFile is still alive.
    // Use create/overwrite instead of append: local ChecksumFileSystem rejects append.
    let mut again = fs
        .open_file()
        .create(true)
        .write(true)
        .async_open(&path)
        .await?;
    again.write_all(b"replaced").await?;
    again.close().await?;

    let mut contents = Vec::new();
    fs.open_file()
        .read(true)
        .open(&path)?
        .read_to_end(&mut contents)?;
    assert_eq!(contents, b"replaced");
    drop(file);
    fs.remove_file(&path)?;
    Ok(())
}

#[cfg(feature = "async_file")]
#[tokio::test]
async fn test_tokio_file() -> Result<()> {
    use futures::io::*;

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let mut content = vec![0_u8; rand::random_range(1024..4 * 1024 * 1024)];
    rand::fill(&mut content);

    {
        // Write file
        debug!("test file write");
        let mut f = fs
            .open_file()
            .create(true)
            .write(true)
            .async_open(&path)
            .await?;
        f.write_all(&content).await?;
        // Flush file
        debug!("test file flush");
        f.flush().await?;
    }

    {
        // Read file
        debug!("test file read");
        let mut f = fs.open_file().read(true).async_open(&path).await?;
        let mut buf = Vec::new();
        let n = f.read_to_end(&mut buf).await?;
        assert_eq!(n, content.len());
        assert_eq!(buf, content);
    }

    {
        // Stat file.
        debug!("test file stat");
        let fi = fs.metadata(&path)?;
        assert!(fi.is_file());
        assert_eq!(&path, fi.path());
        assert_eq!(fi.len(), content.len() as u64);
    }

    {
        // Seek file.
        debug!("test file seek");
        let mut f = fs.open_file().read(true).async_open(&path).await?;
        let offset = content.len() / 2;
        let size = content.len() - offset;
        let mut buf = Vec::new();
        let _ = f.seek(SeekFrom::Start(offset as u64)).await?;
        let n = f.read_to_end(&mut buf).await?;
        assert_eq!(n, size);
        assert_eq!(buf, content[offset..]);
    }

    {
        // Remove file
        debug!("test file remove");
        let result = fs.remove_file(&path);
        assert!(result.is_ok());
    }

    {
        // Stat it again, we should get a NotFound.
        debug!("test file stat again");
        let fi = fs.metadata(&path);
        assert!(fi.is_err());
        assert_eq!(fi.unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    Ok(())
}

#[cfg(feature = "async_file")]
#[tokio::test]
async fn test_futures_file() -> Result<()> {
    use futures::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
    use tokio::io::*;

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;

    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let mut content = vec![0_u8; rand::random_range(1024..4 * 1024 * 1024)];
    rand::fill(&mut content);

    {
        // Write file
        debug!("test file write");
        let mut f = fs
            .open_file()
            .create(true)
            .write(true)
            .async_open(&path)
            .await?;
        f.write_all(&content).await?;
        // Flush file
        debug!("test file flush");
        f.flush().await?;
    }

    {
        // Read file
        debug!("test file read");
        let mut f = fs.open_file().read(true).async_open(&path).await?;
        let mut buf = Vec::new();
        let n = f.read_to_end(&mut buf).await?;
        assert_eq!(n, content.len());
        assert_eq!(buf, content);
    }

    {
        // Stat file.
        debug!("test file stat");
        let fi = fs.metadata(&path)?;
        assert!(fi.is_file());
        assert_eq!(&path, fi.path());
        assert_eq!(fi.len(), content.len() as u64);
    }

    {
        // Seek file.
        debug!("test file seek");
        let mut f = fs.open_file().read(true).async_open(&path).await?;
        let offset = content.len() / 2;
        let size = content.len() - offset;
        let mut buf = Vec::new();
        let _ = f.seek(SeekFrom::Start(offset as u64)).await?;
        let n = f.read_to_end(&mut buf).await?;
        assert_eq!(n, size);
        assert_eq!(buf, content[offset..]);
    }

    {
        // Remove file
        debug!("test file remove");
        let result = fs.remove_file(&path);
        assert!(result.is_ok());
    }

    {
        // Stat it again, we should get a NotFound.
        debug!("test file stat again");
        let fi = fs.metadata(&path);
        assert!(fi.is_err());
        assert_eq!(fi.unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    Ok(())
}

#[test]
fn test_client_with_user() -> Result<()> {
    let _ = env_logger::try_init();

    dotenv::from_filename(".env").ok();
    if std::env::var("HDRS_INTEGRATED_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }
    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node)
        .with_user("test_user")
        .connect()?;
    let test_dir = format!("{}/test_dir", work_dir);
    let _ = fs.create_dir(&test_dir);
    let meta = fs.metadata(&test_dir);
    assert!(meta.is_ok());
    assert_eq!(meta.unwrap().owner(), "test_user");

    Ok(())
}

#[cfg(feature = "hdfs_2_7")]
#[test]
fn test_truncate_file() -> Result<()> {
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_INTEGRATED_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let name_node = env::var("HDRS_NAMENODE")?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();

    let fs = ClientBuilder::new(&name_node).connect()?;
    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    let mut f = fs.open_file().create(true).write(true).open(&path)?;
    f.write_all(b"hello world")?;
    f.try_close()?;
    assert_eq!(fs.metadata(&path)?.len(), 11);

    // 5 is inside the last block, so HDFS must start recovery before the file
    // is ready for further writes.
    assert!(
        !fs.truncate_file(&path, 5)?,
        "truncating inside the last block must require block recovery"
    );

    // HDFS updates the visible length before recovery finishes (for example
    // with copy-on-truncate), so the length is not used to wait here. This
    // fixture has no snapshots and no rolling upgrade, so HDFS performs an
    // ordinary in-place truncate: on that path a repeated truncate to the
    // same target reports `false` while recovery is pending and `true` once
    // it has completed. This is specific to the tested fixture, not a general
    // API guarantee: copy-on-truncate recovery can instead make the retry
    // fail. The documented completion check is
    // DistributedFileSystem.isFileClosed, which hdrs does not wrap.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if fs.truncate_file(&path, 5)? {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "truncate recovery did not finish within 30s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    // The truncated length and contents are visible once recovery completes.
    assert_eq!(fs.metadata(&path)?.len(), 5);
    {
        let mut f = fs.open_file().read(true).open(&path)?;
        let mut buf = String::new();
        f.read_to_string(&mut buf)?;
        assert_eq!(buf, "hello");
    }

    // Removing the remaining block does not need recovery.
    assert!(fs.truncate_file(&path, 0)?);
    assert_eq!(fs.metadata(&path)?.len(), 0);

    // A reader reopened after truncating to zero sees EOF.
    let mut f = fs.open_file().read(true).open(&path)?;
    let mut buf = [0_u8; 1];
    assert_eq!(f.read(&mut buf)?, 0);

    // Truncating to a larger length must fail with the native errno and
    // leave the file untouched.
    let err = fs.truncate_file(&path, 1).unwrap_err();
    debug!("truncate to a larger length failed with {err:?}");
    assert!(err.raw_os_error().is_some(), "expected a native errno");
    assert_eq!(fs.metadata(&path)?.len(), 0);

    // A path with an interior NUL is rejected before reaching HDFS.
    let err = fs.truncate_file("/tmp/invalid\0path", 0).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // Lengths above i64::MAX are rejected before reaching HDFS.
    let err = fs.truncate_file(&path, u64::MAX).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // Truncating a nonexistent path must fail with the native errno.
    let missing = format!("{work_dir}{}", uuid::Uuid::new_v4());
    let err = fs.truncate_file(&missing, 0).unwrap_err();
    debug!("truncate a missing path failed with {err:?}");
    assert!(err.raw_os_error().is_some(), "expected a native errno");

    fs.remove_file(&path)?;
    Ok(())
}

fn zero_copy_client() -> Result<hdrs::Client> {
    let name_node = env::var("HDRS_NAMENODE")?;
    let mut builder =
        ClientBuilder::new(&name_node).with_config("dfs.client.read.shortcircuit", "true");
    if let Ok(socket) = env::var("HDRS_ZERO_COPY_SOCKET") {
        builder = builder.with_config("dfs.domain.socket.path", &socket);
    }
    Ok(builder.connect()?)
}

#[test]
fn test_zero_copy_read() -> Result<()> {
    use std::io::{Read, Seek, SeekFrom};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_ZERO_COPY_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let path = env::var("HDRS_ZERO_COPY_PATH")?;
    let fs = zero_copy_client()?;

    // The fixture creates and caches this file before the test runs. Read it
    // through ordinary reads first so the comparison does not use the
    // zero-copy path as its own reference.
    let content = {
        let mut reader = fs.open_file().read(true).open(&path)?;
        let mut content = Vec::new();
        reader.read_to_end(&mut content)?;
        content
    };
    assert!(!content.is_empty(), "zero-copy fixture must not be empty");

    let mut reader = fs.open_file().read(true).open(&path)?;
    let max_len = 1024 * 1024;
    let mut collected = Vec::with_capacity(content.len());
    let mut reads = 0;

    loop {
        let buffer = reader.read_zero_copy(max_len)?;
        if buffer.is_empty() {
            break;
        }
        assert!(buffer.len() <= max_len);
        collected.extend_from_slice(&buffer);
        drop(buffer);
        reads += 1;

        if reads == 1 {
            // Ordinary reads stay usable after a zero-copy buffer is released,
            // and the native stream position advanced past that buffer.
            let mut ordinary = [0_u8; 17];
            reader.read_exact(&mut ordinary)?;
            assert_eq!(
                ordinary.as_slice(),
                &content[collected.len()..collected.len() + 17]
            );
            collected.extend_from_slice(&ordinary);
        }
    }

    assert!(reads > 1, "zero-copy fixture must span multiple buffers");
    assert_eq!(collected, content);

    // EOF remains observable through both APIs, and an empty zero-copy buffer
    // can be released repeatedly without disturbing the stream.
    assert!(reader.read_zero_copy(max_len)?.is_empty());
    let mut tail = [0_u8; 16];
    assert_eq!(reader.read(&mut tail)?, 0);

    // Ordinary reads from the start are unchanged.
    reader.seek(SeekFrom::Start(0))?;
    let mut ordinary = Vec::new();
    reader.read_to_end(&mut ordinary)?;
    assert_eq!(ordinary, content);

    drop(reader);
    Ok(())
}

#[test]
fn test_zero_copy_uncached_is_unsupported() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_ZERO_COPY_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let fs = zero_copy_client()?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    {
        let mut writer = fs.open_file().create(true).write(true).open(&path)?;
        writer.write_all(b"not cached, so no checksum-safe direct buffer")?;
        writer.try_close()?;
    }

    let mut reader = fs.open_file().read(true).open(&path)?;
    let err = reader.read_zero_copy(1024).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);

    // The failed zero-copy attempt must not consume data or break ordinary
    // reads.
    let mut content = Vec::new();
    reader.read_to_end(&mut content)?;
    assert_eq!(content, b"not cached, so no checksum-safe direct buffer");

    drop(reader);
    fs.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_zero_copy_empty_file() -> Result<()> {
    use std::io::Read;

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_ZERO_COPY_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    let fs = zero_copy_client()?;
    let work_dir = env::var("HDRS_WORKDIR").unwrap_or_default();
    let path = format!("{work_dir}{}", uuid::Uuid::new_v4());

    fs.open_file()
        .create(true)
        .write(true)
        .open(&path)?
        .try_close()?;

    let mut reader = fs.open_file().read(true).open(&path)?;
    let buffer = reader.read_zero_copy(1024)?;
    assert!(buffer.is_empty());
    drop(buffer);

    let mut content = Vec::new();
    assert_eq!(reader.read_to_end(&mut content)?, 0);

    drop(reader);
    fs.remove_file(&path)?;
    Ok(())
}

#[test]
fn test_zero_copy_unsupported() -> Result<()> {
    use std::io::{Read, Write};

    let _ = env_logger::try_init();
    dotenv::from_filename(".env").ok();

    if env::var("HDRS_TEST").unwrap_or_default() != "on" {
        return Ok(());
    }

    // A local file stream has no direct-buffer read support. The call must
    // report Unsupported instead of using a ByteBufferPool fallback.
    let fs = ClientBuilder::new("file:///").connect()?;
    let path = format!("/tmp/hdrs-zero-copy-{}", uuid::Uuid::new_v4());

    {
        let mut writer = fs.open_file().create(true).write(true).open(&path)?;
        writer.write_all(b"zero copy is unavailable here")?;
        writer.try_close()?;
    }

    let mut reader = fs.open_file().read(true).open(&path)?;

    let err = reader.read_zero_copy(0).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let err = reader.read_zero_copy(64).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);

    let mut content = Vec::new();
    reader.read_to_end(&mut content)?;
    assert_eq!(content, b"zero copy is unavailable here");

    drop(reader);
    fs.remove_file(&path)?;
    Ok(())
}
