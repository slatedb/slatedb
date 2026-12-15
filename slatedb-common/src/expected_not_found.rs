//! Marks object store reads whose `NotFound` is a normal answer.

use object_store::Extensions;

/// Marks a read where `NotFound` is a normal answer, such as a probe for an object
/// that may not exist yet, so that object store metrics don't count it as an error.
///
/// Insert it in the read's [`object_store::GetOptions::extensions`].
#[derive(Debug, Clone, Copy)]
pub struct ExpectedNotFound;

impl From<ExpectedNotFound> for Extensions {
    fn from(marker: ExpectedNotFound) -> Self {
        let mut extensions = Extensions::new();
        extensions.insert(marker);
        extensions
    }
}
