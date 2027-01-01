//! A bounded estimate for ordinary PDF attachments with a visible page tree.
//! Never inflate streams or interpret contents. Opaque, ambiguous or invalid
//! documents stay on the original conservative wire-counting path.

use std::collections::HashMap;

use base64::Engine as _;
use serde::Serialize;

use super::PdfBudget;
use crate::wire::{ConversationState, KiroDocument, Message};

/// Only store offset information for media actually measured. None is current.
#[derive(Default)]
pub(super) struct Documents {
    rows: HashMap<Option<usize>, Row>,
    total: PdfBudget,
}

#[derive(Default)]
pub(super) struct Row {
    offsets: Vec<usize>,
    pub(super) tokens: u64,
}

impl Documents {
    pub(super) fn measure(state: &ConversationState) -> Self {
        let mut counts = Self::default();
        counts.add(None, &state.current_message.user_input_message.documents);
        for (index, message) in state.history.iter().enumerate() {
            if let Message::User(user) = message {
                counts.add(Some(index), &user.user_input_message.documents);
            }
        }
        counts
    }

    pub(super) fn row(&self, index: Option<usize>) -> Option<&Row> {
        self.rows.get(&index)
    }

    pub(super) fn total(&self) -> Option<PdfBudget> {
        (self.total.documents != 0).then_some(self.total)
    }

    fn add(&mut self, index: Option<usize>, documents: &[KiroDocument]) {
        for (offset, doc) in documents.iter().enumerate() {
            let Some((bytes, pages)) = measure_pdf(doc) else { continue };
            // A local, deliberately conservative reserve for both scanned and
            // text-dense files. It is not a claim about upstream billing.
            let reserve = bytes.div_ceil(2).max(pages.saturating_mul(4096));
            let row = self.rows.entry(index).or_default();
            row.offsets.push(offset);
            row.tokens = row.tokens.saturating_add(reserve);
            self.total.documents = self.total.documents.saturating_add(1);
            self.total.bytes = self.total.bytes.saturating_add(bytes);
            self.total.pages = self.total.pages.saturating_add(pages);
            self.total.estimated_tokens = self.total.estimated_tokens.saturating_add(reserve);
        }
    }
}

// Match PDF name tokens, including /Type/Page and /Type /Page, without a
// lossy conversion of the binary payload to UTF-8.
fn first_token(part: &[u8]) -> &[u8] {
    let part = part.trim_ascii_start();
    part.split(|c| c.is_ascii_whitespace() || b"[]<>()%\0".contains(c))
        .next()
        .unwrap_or_default()
}

fn measure_pdf(doc: &KiroDocument) -> Option<(u64, u64)> {
    if doc.format != "pdf" || doc.source.bytes.len() > 8 * 1024 * 1024 {
        return None;
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&doc.source.bytes)
        .ok()?;
    if !bytes.starts_with(b"%PDF-") || !bytes.trim_ascii_end().ends_with(b"%%EOF") {
        return None;
    }
    let mut pages = 0_u64;
    let mut declared = 0_u64;
    let mut tree = false;
    let mut after_type = false;
    for part in bytes.split(|&c| c == b'/').skip(1) {
        match first_token(part) {
            b"Encrypt" | b"ObjStm" => return None,
            b"Page" if after_type => pages += 1,
            b"Pages" if after_type => tree = true,
            b"Count" => {
                let raw = first_token(part.strip_prefix(b"Count")?);
                let count = std::str::from_utf8(raw).ok()?.parse::<i64>().ok()?;
                declared = declared.max(count.unsigned_abs());
            },
            _ => {},
        }
        after_type = part.trim_ascii_end() == b"Type";
    }
    (tree && pages > 0 && pages == declared).then_some((bytes.len() as u64, pages))
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum DocumentView<'a> {
    Full(&'a KiroDocument),
    Measured { name: &'a str, format: &'a str, source: super::tokens::MediaSourceView },
}

impl<'a> DocumentView<'a> {
    pub(super) fn views(docs: &'a [KiroDocument], row: Option<&Row>) -> Vec<Self> {
        docs.iter()
            .enumerate()
            .map(|(i, doc)| {
                if row.is_some_and(|row| row.offsets.binary_search(&i).is_ok()) {
                    Self::Measured {
                        name: &doc.name,
                        format: &doc.format,
                        source: super::tokens::MediaSourceView {
                            bytes: "",
                        },
                    }
                } else {
                    Self::Full(doc)
                }
            })
            .collect()
    }
}
