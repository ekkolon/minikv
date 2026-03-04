//! S3-compatible XML request body parsing.
//!
//! Handles two S3 API shapes:
//! - `CompleteMultipartUpload`     finalize a multipart upload.
//! - `Delete`                      batch-delete multiple objects.
//!
//! Uses `quick-xml` with serde for zero-copy XML deserialization.

use serde::Deserialize;

use crate::error::Error;

// ── CompleteMultipartUpload ────────────────────────────────────────────────

/// A single part in a CompleteMultipartUpload body.
#[derive(Debug, Deserialize)]
pub struct UploadPart {
    #[serde(rename = "PartNumber")]
    pub part_number: u32,
}

/// Body of `POST /<key>?uploadId=<id>`.
///
/// ```xml
/// <CompleteMultipartUpload>
///   <Part><PartNumber>1</PartNumber></Part>
///   <Part><PartNumber>2</PartNumber></Part>
/// </CompleteMultipartUpload>
/// ```
#[derive(Debug, Deserialize)]
#[serde(rename = "CompleteMultipartUpload")]
pub struct CompleteMultipartUpload {
    #[serde(rename = "Part", default)]
    pub parts: Vec<UploadPart>,
}

impl CompleteMultipartUpload {
    pub fn parse(xml: &str) -> Result<Self, Error> {
        quick_xml::de::from_str(xml)
            .map_err(|e| Error::XmlParse(format!("CompleteMultipartUpload: {e}")))
    }

    /// Return part numbers in the order they appear in the XML.
    pub fn part_numbers(&self) -> Vec<u32> {
        self.parts.iter().map(|p| p.part_number).collect()
    }
}

// ── Delete ─────────────────────────────────────────────────────────────────

/// A single object key in a `Delete` body.
#[derive(Debug, Deserialize)]
pub struct DeleteObject {
    #[serde(rename = "Key")]
    pub key: String,
}

/// Body of `POST /<prefix>?delete`.
///
/// ```xml
/// <Delete>
///   <Object><Key>key1</Key></Object>
///   <Object><Key>key2</Key></Object>
/// </Delete>
/// ```
#[derive(Debug, Deserialize)]
#[serde(rename = "Delete")]
pub struct Delete {
    #[serde(rename = "Object", default)]
    pub objects: Vec<DeleteObject>,
}

impl Delete {
    pub fn parse(xml: &str) -> Result<Self, Error> {
        quick_xml::de::from_str(xml).map_err(|e| Error::XmlParse(format!("Delete: {e}")))
    }

    pub fn keys(&self) -> Vec<&str> {
        self.objects.iter().map(|o| o.key.as_str()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_complete_multipart_upload() {
        let xml = r#"<CompleteMultipartUpload>
            <Part><PartNumber>1</PartNumber></Part>
            <Part><PartNumber>2</PartNumber></Part>
            <Part><PartNumber>3</PartNumber></Part>
        </CompleteMultipartUpload>"#;

        let cmu = CompleteMultipartUpload::parse(xml).unwrap();
        assert_eq!(cmu.part_numbers(), vec![1, 2, 3]);
    }

    #[test]
    fn parse_complete_multipart_upload_empty() {
        let xml = "<CompleteMultipartUpload></CompleteMultipartUpload>";
        let cmu = CompleteMultipartUpload::parse(xml).unwrap();
        assert!(cmu.part_numbers().is_empty());
    }

    #[test]
    fn parse_delete() {
        let xml = r#"<Delete>
            <Object><Key>key1</Key></Object>
            <Object><Key>key2</Key></Object>
        </Delete>"#;

        let del = Delete::parse(xml).unwrap();
        assert_eq!(del.keys(), vec!["key1", "key2"]);
    }

    #[test]
    fn parse_delete_empty() {
        let xml = "<Delete></Delete>";
        let del = Delete::parse(xml).unwrap();
        assert!(del.keys().is_empty());
    }

    #[test]
    fn parse_invalid_xml_is_error() {
        assert!(CompleteMultipartUpload::parse("<not valid xml").is_err());
        assert!(Delete::parse("<not valid xml").is_err());
    }
}
