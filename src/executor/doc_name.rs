use crate::error::{FireqlError, Result};
use crate::output::DocOutput;
use crate::value::FireqlValue;

pub(super) struct DocNameParts<'a> {
    pub(super) id: &'a str,
    pub(super) path: &'a str,
}

pub(super) fn parse_doc_name(name: &str) -> Result<DocNameParts<'_>> {
    let invalid = || FireqlError::InvalidDocName(name.to_string());

    let (_, path) = name.split_once("/documents/").ok_or_else(invalid)?;

    let segments = path.split('/').count();
    if segments < 2 || segments % 2 != 0 {
        return Err(invalid());
    }
    let (_, id) = path.rsplit_once('/').ok_or_else(invalid)?;

    Ok(DocNameParts { id, path })
}

pub(super) fn doc_to_output(doc: gcloud_sdk::google::firestore::v1::Document) -> Result<DocOutput> {
    let parts = parse_doc_name(&doc.name)?;

    Ok(DocOutput {
        id: parts.id.to_string(),
        path: parts.path.to_string(),
        data: FireqlValue::from_document_fields(doc.fields)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_doc_name_returns_id_and_relative_path() {
        let parts =
            parse_doc_name("projects/p/databases/(default)/documents/users/u1/orders/o1").unwrap();
        assert_eq!(parts.id, "o1");
        assert_eq!(parts.path, "users/u1/orders/o1");
    }

    #[test]
    fn parse_doc_name_rejects_non_document_names() {
        for name in [
            "",
            "users/u1",
            "projects/p/databases/(default)/documents/users",
            "projects/p/databases/(default)/documents/users/u1/orders",
        ] {
            assert!(matches!(
                parse_doc_name(name),
                Err(FireqlError::InvalidDocName(_))
            ));
        }
    }
}
