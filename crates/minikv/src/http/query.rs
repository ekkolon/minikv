//! Bounded JSON and XML prefix listings with inclusive cursors.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use minikv_core::{AppState, Deleted, Record};
use serde::Serialize;
use std::{collections::HashMap, ops::Deref};

use super::{status, xml};

const BAD: StatusCode = StatusCode::BAD_REQUEST;
const PAGE: usize = 128;
const MAX_KEYS: usize = 1000;

pub(super) struct Params(HashMap<String, String>);

impl Deref for Params {
    type Target = HashMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Params {
    pub fn parse(raw: &str) -> Result<Self, StatusCode> {
        let mut values = HashMap::new();
        for (key, value) in form_urlencoded::parse(raw.as_bytes()) {
            if values
                .insert(key.into_owned(), value.into_owned())
                .is_some()
            {
                return Err(BAD);
            }
        }
        if !raw.is_empty() && values.is_empty() {
            return Err(BAD);
        }
        Ok(Self(values))
    }

    pub fn flag(&self, name: &str) -> bool {
        self.len() == 1 && self.get(name).is_some_and(String::is_empty)
    }
}

#[derive(Serialize)]
struct Page {
    keys: Vec<String>,
    next: String,
}

pub(super) async fn list(
    state: &AppState,
    path: &str,
    params: &Params,
) -> Result<Response, StatusCode> {
    let xml_mode = params.get("list-type").is_some_and(|v| v == "2");
    let (prefix, target, cursor, count) = if xml_mode {
        if params.keys().any(|k| {
            !matches!(
                k.as_str(),
                "list-type" | "prefix" | "max-keys" | "continuation-token"
            )
        }) {
            return Err(BAD);
        }
        (
            format!("{path}{}", params.get("prefix").map_or("", String::as_str)),
            Deleted::No,
            "continuation-token",
            "max-keys",
        )
    } else {
        let name = match (params.contains_key("list"), params.contains_key("unlinked")) {
            (true, false) => "list",
            (false, true) => "unlinked",
            _ => return Err(BAD),
        };
        if !params[name].is_empty()
            || params
                .keys()
                .any(|k| k != name && k != "start" && k != "limit")
        {
            return Err(BAD);
        }
        (
            path.to_owned(),
            if name == "list" {
                Deleted::No
            } else {
                Deleted::Soft
            },
            "start",
            "limit",
        )
    };
    let limit = params
        .get(count)
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| BAD)?
        .unwrap_or(MAX_KEYS);
    if !(1..=MAX_KEYS).contains(&limit) {
        return Err(BAD);
    }
    let mut start = params
        .get(cursor)
        .map_or_else(Vec::new, |s| s.as_bytes().to_vec());
    let mut page = Page {
        keys: Vec::new(),
        next: String::new(),
    };
    'scan: loop {
        let rows = state
            .scan_page(prefix.as_bytes(), &start, PAGE)
            .await
            .map_err(status)?;
        let done = rows.len() < PAGE;
        for (key, bytes) in rows {
            start.clone_from(&key);
            start.push(0);
            if Record::decode(&bytes).map_err(status)?.deleted != target {
                continue;
            }
            let key = String::from_utf8(key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if page.keys.len() == limit {
                page.next = key;
                break 'scan;
            }
            page.keys.push(key);
        }
        if done {
            break;
        }
    }
    if !xml_mode {
        return Ok(Json(page).into_response());
    }
    use quick_xml::escape::escape;
    let mut out = String::from("<ListBucketResult>");
    for key in page.keys {
        out.push_str("<Contents><Key>");
        out.push_str(&escape(
            key.strip_prefix(path)
                .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
        ));
        out.push_str("</Key></Contents>");
    }
    if page.next.is_empty() {
        out.push_str("<IsTruncated>false</IsTruncated>");
    } else {
        out.push_str("<IsTruncated>true</IsTruncated><NextContinuationToken>");
        out.push_str(&escape(&page.next));
        out.push_str("</NextContinuationToken>");
    }
    out.push_str("</ListBucketResult>");
    Ok(xml(StatusCode::OK, out))
}
