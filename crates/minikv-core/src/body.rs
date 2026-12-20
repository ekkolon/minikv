//! Replayable request bodies. File transfers use bounded buffers on every replica.

use crate::{Error, remote_put};
use bytes::Bytes;
use reqwest::{Client, StatusCode};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;

/// A small request or a verified, seekable staging file.
pub(crate) enum Body {
    Small(Bytes),
    File {
        file: tokio::fs::File,
        length: u64,
        digest: blake3::Hash,
    },
}

impl Body {
    pub fn digest(&self) -> blake3::Hash {
        match self {
            Self::Small(bytes) => blake3::hash(bytes),
            Self::File { digest, .. } => *digest,
        }
    }

    pub async fn put(&self, client: &Client, url: &str) -> Result<(), Error> {
        match self {
            Self::Small(bytes) => remote_put(client, url, bytes.clone()).await,
            Self::File { file, length, .. } => {
                // Transfers are sequential. A failed transfer ends this attempt.
                let mut reader = file.try_clone().await?;
                reader.rewind().await?;
                let resp = client
                    .put(url)
                    .header(reqwest::header::CONTENT_LENGTH, *length)
                    .body(reqwest::Body::wrap_stream(ReaderStream::with_capacity(
                        reader,
                        128 * 1024,
                    )))
                    .timeout(std::time::Duration::from_secs(3600))
                    .send()
                    .await?;
                match resp.status() {
                    StatusCode::CREATED | StatusCode::NO_CONTENT => Ok(()),
                    status => Err(Error::RemoteStatus {
                        status: status.as_u16(),
                        url: url.into(),
                    }),
                }
            }
        }
    }
}

/// Read and hash a replica, optionally staging the bytes for a subsequent copy.
pub(crate) async fn download(
    client: &Client,
    url: &str,
    mut file: Option<&mut tokio::fs::File>,
) -> Result<(u64, blake3::Hash), Error> {
    let mut response = client
        .get(url)
        .timeout(std::time::Duration::from_secs(3600))
        .send()
        .await?;
    if response.status() != StatusCode::OK {
        return Err(Error::RemoteStatus {
            status: response.status().as_u16(),
            url: url.into(),
        });
    }
    let mut length = 0u64;
    let mut hasher = blake3::Hasher::new();
    while let Some(chunk) = response.chunk().await? {
        length += chunk.len() as u64;
        if length > MAX_OBJECT_BYTES {
            return Err(Error::TooLarge);
        }
        hasher.update(&chunk);
        if let Some(out) = file.as_mut() {
            out.write_all(&chunk).await?;
        }
    }
    if let Some(out) = file {
        out.flush().await?;
    }
    if length == 0 {
        return Err(Error::Integrity("empty replica"));
    }
    Ok((length, hasher.finalize()))
}

/// 10,000 parts at the HTTP request limit of 2 MiB.
pub const MAX_OBJECT_BYTES: u64 = 10_000 * 2 * 1024 * 1024;
