//! The part of `go/common/payload` that the history builder and mutable state need.
// TODO(shared): replace with `temporal_common::payload` (M2).

use std::collections::BTreeMap;

use temporal_proto::temporal::api::common::v1::{Memo, Payload, SearchAttributes};

/// `payload.isNilPayload`: values that delete a memo field or search attribute.
pub(crate) fn is_nil(payload: &Payload) -> bool {
    matches!(payload.data.as_ref(), b"" | b"null" | b"[]")
}

/// `payload.MergeMapOfPayload`: adds `src` to `dst`; nil payloads delete the key.
#[allow(dead_code)] // Used by mutable state.
pub(crate) fn merge(dst: &mut BTreeMap<String, Payload>, src: &BTreeMap<String, Payload>) {
    for (key, payload) in src {
        if is_nil(payload) {
            dst.remove(key);
        } else {
            dst.insert(key.clone(), payload.clone());
        }
    }
}

pub(crate) fn filter_nil_memo(memo: Option<Memo>) -> Option<Memo> {
    let mut memo = memo?;
    memo.fields.retain(|_, payload| !is_nil(payload));
    (!memo.fields.is_empty()).then_some(memo)
}

pub(crate) fn filter_nil_search_attributes(
    attributes: Option<SearchAttributes>,
) -> Option<SearchAttributes> {
    let mut attributes = attributes?;
    attributes
        .indexed_fields
        .retain(|_, payload| !is_nil(payload));
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(data: &'static str) -> Payload {
        Payload {
            data: data.into(),
            ..Default::default()
        }
    }

    #[test]
    fn nil_payloads_are_filtered() {
        let fields = |entries: &[(&str, &'static str)]| SearchAttributes {
            indexed_fields: entries
                .iter()
                .map(|(key, data)| ((*key).to_owned(), payload(data)))
                .collect(),
        };
        let all_nil = fields(&[("a", ""), ("b", "null"), ("c", "[]")]);
        assert_eq!(filter_nil_search_attributes(Some(all_nil)), None);
        assert_eq!(filter_nil_search_attributes(Some(fields(&[]))), None);
        assert_eq!(
            filter_nil_search_attributes(Some(fields(&[("a", ""), ("d", "1")]))),
            Some(fields(&[("d", "1")]))
        );
    }

    #[test]
    fn nil_payloads_delete_fields() {
        let map = |entries: &[(&str, &'static str)]| -> BTreeMap<String, Payload> {
            let entry = |(key, data): &(&str, &'static str)| ((*key).to_owned(), payload(data));
            entries.iter().map(entry).collect()
        };
        let mut fields = map(&[("a", "1"), ("b", "2")]);
        merge(
            &mut fields,
            &map(&[("a", "null"), ("b", "3"), ("c", "4"), ("d", "")]),
        );
        assert_eq!(fields, map(&[("b", "3"), ("c", "4")]));
    }
}
