//! Iceberg storage backed by OpenDAL operators.

use std::{ops::Range, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use iceberg::{
    Error, ErrorKind, Result,
    io::{
        FileMetadata, FileRead, FileWrite, InputFile, OutputFile, S3Config, Storage, StorageConfig,
        StorageFactory,
    },
};
use opendal::{
    Operator, Reader, Writer, layers::RetryLayer, services::S3Config as OpendalS3Config,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectStoreStorageFactory;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ObjectStoreStorage {
    config: S3Config,
}

struct ObjectStoreReader(Reader);

struct ObjectStoreWriter {
    writer: Writer,
    written: u64,
}

#[typetag::serde(name = "se.object_store_storage_factory")]
impl StorageFactory for ObjectStoreStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(ObjectStoreStorage {
            config: S3Config::try_from(config)?,
        }))
    }
}

#[typetag::serde(name = "se.object_store_storage")]
#[async_trait]
impl Storage for ObjectStoreStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (operator, key) = self.operator(path)?;
        operator.exists(key).await.map_err(io_error)
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (operator, key) = self.operator(path)?;
        let metadata = operator.stat(key).await.map_err(io_error)?;
        Ok(FileMetadata {
            size: metadata.content_length(),
        })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (operator, key) = self.operator(path)?;
        Ok(operator.read(key).await.map_err(io_error)?.to_bytes())
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (operator, key) = self.operator(path)?;
        let reader = operator.reader(key).await.map_err(io_error)?;
        Ok(Box::new(ObjectStoreReader(reader)))
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<()> {
        let (operator, key) = self.operator(path)?;
        operator.write(key, bytes).await.map_err(io_error)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (operator, key) = self.operator(path)?;
        let writer = operator.writer(key).await.map_err(io_error)?;
        Ok(Box::new(ObjectStoreWriter { writer, written: 0 }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (operator, key) = self.operator(path)?;
        operator.delete(key).await.map_err(io_error)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (operator, key) = self.operator(path)?;
        let trimmed = key.trim_end_matches('/');
        let prefix = if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        };
        operator
            .delete_with(&prefix)
            .recursive(true)
            .await
            .map_err(io_error)
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        while let Some(path) = paths.next().await {
            self.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

impl ObjectStoreStorage {
    fn operator<'a>(&self, path: &'a str) -> Result<(Operator, &'a str)> {
        let (scheme, location) = path.split_once("://").ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                "expected an S3 URL with bucket and path",
            )
        })?;
        let (bucket, key) = location
            .split_once('/')
            .filter(|(bucket, _)| !bucket.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "expected an S3 URL with bucket and path",
                )
            })?;
        if scheme != "s3" && scheme != "s3a" {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "only S3 table storage is supported",
            ));
        }

        let config = &self.config;
        let mut s3_config = OpendalS3Config::default();
        s3_config.bucket = bucket.to_owned();
        s3_config.endpoint = config.endpoint.clone();
        s3_config.region = config.region.clone();
        s3_config.access_key_id = config.access_key_id.clone();
        s3_config.secret_access_key = config.secret_access_key.clone();
        s3_config.session_token = config.session_token.clone();
        s3_config.enable_virtual_host_style = config.enable_virtual_host_style;
        s3_config.server_side_encryption = config.server_side_encryption.clone();
        s3_config.server_side_encryption_aws_kms_key_id =
            config.server_side_encryption_aws_kms_key_id.clone();
        s3_config.server_side_encryption_customer_algorithm =
            config.server_side_encryption_customer_algorithm.clone();
        s3_config.server_side_encryption_customer_key =
            config.server_side_encryption_customer_key.clone();
        s3_config.server_side_encryption_customer_key_md5 =
            config.server_side_encryption_customer_key_md5.clone();
        s3_config.role_arn = config.role_arn.clone();
        s3_config.external_id = config.external_id.clone();
        s3_config.role_session_name = config.role_session_name.clone();
        s3_config.skip_signature = config.allow_anonymous;
        s3_config.disable_ec2_metadata = config.disable_ec2_metadata;
        s3_config.disable_config_load = config.disable_config_load;

        let operator = Operator::from_config(s3_config)
            .map_err(io_error)?
            .layer(RetryLayer::new());

        Ok((operator, key))
    }
}

#[async_trait]
impl FileRead for ObjectStoreReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        Ok(self.0.read(range).await.map_err(io_error)?.to_bytes())
    }
}

#[async_trait]
impl FileWrite for ObjectStoreWriter {
    async fn write(&mut self, bytes: Bytes) -> Result<()> {
        let len = bytes.len() as u64;
        self.writer.write(bytes).await.map_err(io_error)?;
        self.written += len;
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        self.writer.close().await.map_err(io_error)?;
        Ok(FileMetadata { size: self.written })
    }
}

fn io_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(ErrorKind::Unexpected, "object store operation failed").with_source(error)
}
