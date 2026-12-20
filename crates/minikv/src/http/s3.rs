//! S3-style XML request body parsing.
//!
//! Handles two S3 API shapes:
//! - `CompleteMultipartUpload`     finalize a multipart upload.
//! - `Delete`                      batch-delete multiple objects.
//!
//! Uses `quick-xml` with serde for XML deserialization.

use serde::Deserialize;

use crate::error::Error;

// Serde struct names alone do not enforce an XML root or reject trailing documents.
fn check_document(xml: &str, root: &str) -> Result<(), Error> {
    use quick_xml::{Reader, events::Event};
    let mut reader = Reader::from_str(xml);
    let mut depth = 0usize;
    let mut seen = false;
    let invalid = || Error::XmlParse("invalid document structure".into());
    loop {
        let event = reader.read_event().map_err(|_| invalid())?;
        match &event {
            Event::Start(tag) | Event::Empty(tag) => {
                if depth == 0 {
                    if seen || tag.name().as_ref() != root {
                        return Err(invalid());
                    }
                    seen = true;
                }
                if matches!(event, Event::Start(_)) {
                    depth += 1;
                }
                if depth > 4 {
                    return Err(invalid());
                }
            }
            Event::End(_) => depth = depth.checked_sub(1).ok_or_else(invalid)?,
            Event::Eof if seen && depth == 0 => return Ok(()),
            Event::Decl(_) if !seen => {}
            Event::Comment(_) => {}
            Event::Text(text) if depth > 0 || text.trim().is_empty() => {}
            Event::CData(_) | Event::GeneralRef(_) if depth > 0 => {}
            _ => return Err(invalid()),
        }
    }
}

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
        check_document(xml, "CompleteMultipartUpload")?;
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
        check_document(xml, "Delete")?;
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
