//! Marks object store reads whose `NotFound` is a normal answer.

/// Marks a read where `NotFound` is a normal answer, such as a probe for an object
/// that may not exist yet, so that object store metrics do not count it as an error.
///
/// Insert it with `options.extensions.insert(ExpectedNotFound)`, where `options` is the
/// read's [`object_store::GetOptions`].
#[derive(Debug, Clone, Copy)]
pub struct ExpectedNotFound;
