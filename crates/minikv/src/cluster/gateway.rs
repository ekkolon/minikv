//! Small etcd v3 JSON gateway client. Every catalog operation, including
//! reads and readiness checks, compares the current incarnation in etcd.

use super::Options;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use minikv_core::Error;
use reqwest::{Client, Url};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use uuid::Uuid;

const OWNER: &[u8] = b"/minikv/v1/owner";
const TTL: u64 = 12;

pub(super) struct Gateway {
    client: Client,
    urls: Vec<Url>,
    preferred: AtomicUsize,
    token: String,
    cluster_id: String,
    lost: AtomicBool,
}

fn encode(bytes: impl AsRef<[u8]>) -> String {
    STANDARD.encode(bytes)
}

fn decode(field: &Value) -> Result<Vec<u8>, Error> {
    STANDARD
        .decode(
            field
                .as_str()
                .ok_or(Error::Integrity("missing etcd field"))?,
        )
        .map_err(|_| Error::Integrity("invalid etcd field"))
}

pub(super) fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Value {
    json!({"request_put":{"key":encode(key),"value":encode(value)}})
}

pub(super) fn delete(key: impl AsRef<[u8]>) -> Value {
    json!({"request_delete_range":{"key":encode(key)}})
}

pub(super) fn delete_prefix(prefix: &[u8]) -> Value {
    json!({"request_delete_range":{"key":encode(prefix),"range_end":end(prefix)}})
}

fn end(prefix: &[u8]) -> String {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if let Some(next) = last.checked_add(1) {
            end.push(next);
            return encode(end);
        }
    }
    encode([0])
}

impl Gateway {
    pub fn new(opts: &Options) -> Result<Self, Error> {
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(750))
            .timeout(Duration::from_secs(3));
        if let Some(path) = &opts.etcd_ca {
            builder = builder.tls_certs_only(reqwest::Certificate::from_pem_bundle(
                &std::fs::read(path)?,
            )?);
        }
        if let Some(path) = &opts.etcd_identity {
            builder = builder.identity(reqwest::Identity::from_pem(&std::fs::read(path)?)?);
        }
        let mut urls = Vec::new();
        for url in &opts.etcd {
            let loopback = url
                .host_str()
                .is_some_and(|host| matches!(host, "127.0.0.1" | "[::1]" | "localhost"));
            if !(url.scheme() == "https"
                || (loopback
                    && url.scheme() == "http"
                    && opts.etcd_identity.is_none()
                    && opts.etcd_ca.is_none()))
                || url.path() != "/"
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || url.query().is_some()
                || urls.contains(url)
            {
                return Err(Error::Configuration("provide distinct etcd HTTPS origins without credentials (HTTP is limited to loopback)".into()));
            }
            urls.push(url.clone());
        }
        if urls.is_empty() {
            return Err(Error::Configuration("missing etcd endpoint".into()));
        }
        Ok(Self {
            cluster_id: opts
                .etcd_cluster_id
                .ok_or(Error::Configuration("missing cluster id".into()))?
                .to_string(),
            client: builder.build()?,
            urls,
            preferred: AtomicUsize::new(0),
            token: encode(Uuid::new_v4().as_bytes()),
            lost: AtomicBool::new(false),
        })
    }

    // Only retry a request if the connection failed before a request was sent.
    // On an ambiguous transaction outcome retire the incarnation. A late commit
    // must not overtake another mutation from this same coordinator.
    async fn request(&self, path: &str, body: Value) -> Result<Value, Error> {
        if self.lost.load(Ordering::Acquire) {
            return Err(Error::Quorum);
        }
        let start = self.preferred.load(Ordering::Relaxed);
        for offset in 0..self.urls.len() {
            let index = (start + offset) % self.urls.len();
            let mut url = self.urls[index].clone();
            url.set_path(path);
            let mut response = match self.client.post(url).json(&body).send().await {
                Err(e) if e.is_connect() => continue,
                Err(e) => {
                    tracing::warn!(error=%e, "etcd request failed");
                    break;
                }
                Ok(response) if response.status().is_success() => response,
                Ok(response) => {
                    tracing::warn!(status=%response.status(),"etcd request rejected");
                    break;
                }
            };
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| Error::Quorum)? {
                if bytes.len() + chunk.len() > 16 * 1024 * 1024 {
                    return Err(Error::TooLarge);
                }
                bytes.extend_from_slice(&chunk);
            }
            let value: Value = serde_json::from_slice(&bytes)?;
            if value["header"]["cluster_id"] != self.cluster_id {
                return Err(Error::Integrity("unexpected etcd cluster ID"));
            }
            self.preferred.store(index, Ordering::Relaxed);
            return Ok(value);
        }
        Err(Error::Quorum)
    }

    fn owner(&self) -> Value {
        json!({"key":encode(OWNER),"target":"VALUE","result":"EQUAL","value":self.token})
    }

    // Swap to a fresh server-timed lease while the old one is still valid.
    // A suspended process cannot renew an expired incarnation.
    pub async fn claim(&self, renew: bool) -> Result<bool, Error> {
        if !renew {
            let owner = self
                .request("v3/kv/range", json!({"key":encode(OWNER),"keys_only":true}))
                .await?;
            if !owner["kvs"].is_null() {
                return Ok(false);
            }
        }
        let grant = self.request("v3/lease/grant", json!({"TTL":TTL})).await?;
        let lease = grant["ID"].as_str().ok_or(Error::Quorum)?;
        let condition = if renew {
            self.owner()
        } else {
            json!({"key":encode(OWNER),"target":"CREATE","result":"EQUAL","create_revision":"0"})
        };
        let result = self.request("v3/kv/txn",json!({
            "compare":[condition],
            "success":[{"request_put":{"key":encode(OWNER),"value":self.token,"lease":lease}}]
        })).await?;
        Ok(result["succeeded"] == true)
    }

    pub async fn txn(&self, ops: &[Value]) -> Result<Vec<Value>, Error> {
        let reply = self
            .request("v3/kv/txn", json!({"compare":[self.owner()],"success":ops}))
            .await;
        if let Ok(mut reply) = reply
            && reply["succeeded"] == true
            && let Some(results) = reply["responses"].as_array_mut()
            && results.len() == ops.len()
        {
            return Ok(std::mem::take(results));
        }
        self.lost.store(true, Ordering::Release);
        Err(Error::Quorum)
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let result = self
            .txn(&[json!({"request_range":{"key":encode(key)}})])
            .await?;
        let range = &result[0]["response_range"];
        if !range["header"]["revision"].is_string() {
            return Err(Error::Integrity("invalid etcd response"));
        }
        if range["kvs"].is_null() && range["count"].is_null() {
            return Ok(None);
        }
        let item = &range["kvs"][0];
        if decode(&item["key"])? != key {
            return Err(Error::Integrity("unexpected etcd key"));
        }
        Ok(Some(decode(&item["value"])?))
    }

    pub async fn page(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<minikv_core::KeyValuePair>, Error> {
        let result = self
            .txn(&[json!({"request_range":{
                "key":encode(start),"range_end":end(prefix),"limit":limit,
                "sort_order":"ASCEND","sort_target":"KEY"
            }})])
            .await?;
        let range = &result[0]["response_range"];
        if !range["header"]["revision"].is_string() {
            return Err(Error::Integrity("invalid etcd page"));
        }
        if range["kvs"].is_null() && range["count"].is_null() {
            return Ok(Vec::new());
        }
        range["kvs"]
            .as_array()
            .ok_or(Error::Integrity("missing etcd rows"))?
            .iter()
            .map(|item| {
                let key = decode(&item["key"])?;
                if !key.starts_with(prefix) {
                    return Err(Error::Integrity("unexpected etcd prefix"));
                }
                Ok((key, decode(&item["value"])?))
            })
            .collect()
    }
}
