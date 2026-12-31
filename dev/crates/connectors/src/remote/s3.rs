//! Amazon S3 and servers that speak the same language.

use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use futures::{stream, StreamExt, TryStreamExt};
use ir::{FileServer, FileServerKind};
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey};
use object_store::path::Path as Key;
use object_store::{
    Certificate, ClientOptions, GetOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload, RetryConfig,
};

/// Parts of this size are sent and fetched side by side.
const PART: u64 = 8 << 20;
const AT_ONCE: usize = 4;
/// The most parts S3 allows for one file.
const MAX_PARTS: u64 = 10_000;

pub struct Bucket {
    store: Arc<AmazonS3>,
}

impl Bucket {
    pub fn open(server: &FileServer) -> Result<Self> {
        let FileServerKind::S3 { bucket, region, endpoint } = &server.kind else { bail!("not an S3 connection") };
        let mut b = match &server.user {
            Some(id) => AmazonS3Builder::new().with_access_key_id(id).with_secret_access_key(super::secret(server)?),
            // The usual AWS variables, or the role of the machine this runs on.
            None => AmazonS3Builder::from_env(),
        };
        let from_env = ["AWS_REGION", "AWS_DEFAULT_REGION"].iter().find_map(|v| std::env::var(v).ok());
        let region = match (region.clone().or(from_env), endpoint) {
            (Some(r), _) => r,
            (None, Some(_)) => "us-east-1".to_string(),
            (None, None) => bail!("set 'region', such as \"ap-northeast-1\""),
        };
        let mut options = ClientOptions::new()
            .with_connect_timeout(Duration::from_secs(15))
            .with_timeout(Duration::from_secs(300));
        if let Some(e) = endpoint {
            super::check_encrypted(server, e)?;
            b = b.with_endpoint(e.trim_end_matches('/')).with_config(AmazonS3ConfigKey::VirtualHostedStyleRequest, "false");
            options = options.with_allow_http(e.starts_with("http://"));
        }
        if let Some(pem) = super::read_ca(server)? {
            for c in Certificate::from_pem_bundle(&pem)? {
                options = options.with_root_certificate(c);
            }
        }
        let retry = RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(60), ..Default::default() };
        let store = b.with_bucket_name(bucket).with_region(region).with_client_options(options).with_retry(retry).build()?;
        Ok(Self { store: Arc::new(store) })
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        self.store.delete(&key(path)?).await.map_err(explain)
    }

    pub async fn put_empty(&self, path: &str) -> Result<()> {
        self.store.put(&key(path)?, Vec::new().into()).await.map(|_| ()).map_err(explain)
    }

    pub async fn is_file(&self, path: &str) -> Result<bool> {
        match self.store.head(&key(path)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(explain(e)),
        }
    }

    /// `None` when nothing is there; S3 has no empty folders.
    pub async fn list(&self, folder: &str) -> Result<Option<Vec<String>>> {
        let folder = folder.trim_matches('/');
        let prefix = if folder.is_empty() { None } else { Some(key(folder)?) };
        let found = self.store.list_with_delimiter(prefix.as_ref()).await.map_err(explain)?;
        if found.objects.is_empty() && found.common_prefixes.is_empty() {
            return Ok(None);
        }
        Ok(Some(found.objects.iter().filter_map(|o| o.location.filename()).map(String::from).collect()))
    }

    pub async fn download(&self, path: &str, to: &Path) -> Result<()> {
        let key = key(path)?;
        let about = self.store.head(&key).await.map_err(explain)?;
        let mut file = File::create(to)?;
        let mut parts = stream::iter((0..about.size).step_by(PART as usize))
            .map(|from| {
                let range = from..(from + PART).min(about.size);
                // All parts must come from the same version of the file.
                let options =
                    GetOptions { range: Some(range.clone().into()), if_match: about.e_tag.clone(), ..Default::default() };
                let (store, key) = (&self.store, &key);
                async move {
                    let part = match store.get_opts(key, options).await {
                        Err(object_store::Error::Precondition { .. }) => bail!("the file was replaced while it was read"),
                        got => got?.bytes().await?,
                    };
                    if part.len() as u64 != range.end - range.start {
                        bail!("the server sent {} bytes instead of {}", part.len(), range.end - range.start);
                    }
                    Ok(part)
                }
            })
            .buffered(AT_ONCE);
        while let Some(part) = parts.try_next().await? {
            file.write_all(&part)?;
        }
        Ok(())
    }

    /// The file appears when the upload is completed, not before.
    pub async fn upload(&self, from: &Path, path: &str) -> Result<Box<dyn MultipartUpload>> {
        let mut upload = self.store.put_multipart(&key(path)?).await.map_err(explain)?;
        match send_parts(from, upload.as_mut()).await {
            Ok(()) => Ok(upload),
            Err(e) => {
                let _ = upload.abort().await;
                Err(e)
            }
        }
    }
}

/// Says what to look at, before what the server said.
fn explain(e: object_store::Error) -> anyhow::Error {
    use object_store::Error::{NotFound, PermissionDenied, Unauthenticated};
    let hint = match &e {
        PermissionDenied { .. } | Unauthenticated { .. } => {
            "LOGIN_REFUSED: the server does not accept 'user' with this secret, or the user may not do this here"
        }
        NotFound { .. } => "there is no such bucket",
        _ if super::is_bad_certificate(&e) => super::BAD_CERTIFICATE,
        _ => return e.into(),
    };
    anyhow::Error::from(e).context(hint)
}

async fn send_parts(from: &Path, upload: &mut dyn MultipartUpload) -> Result<()> {
    let mut file = File::open(from)?;
    let part = PART.max(file.metadata()?.len().div_ceil(MAX_PARTS));
    let mut waiting = stream::FuturesUnordered::new();
    let mut first = true;
    loop {
        let mut buf = Vec::new();
        (&mut file).take(part).read_to_end(&mut buf)?;
        // A file without content still needs one part.
        if buf.is_empty() && !first {
            break;
        }
        first = false;
        let last = (buf.len() as u64) < part;
        waiting.push(upload.put_part(PutPayload::from(buf)));
        if waiting.len() >= AT_ONCE {
            waiting.try_next().await?;
        }
        if last {
            break;
        }
    }
    while waiting.try_next().await?.is_some() {}
    Ok(())
}

fn key(path: &str) -> Result<Key> {
    Key::parse(path.trim_start_matches('/')).with_context(|| format!("'{path}' cannot be the name of a file on S3"))
}
