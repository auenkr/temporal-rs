//! Header keys that operators want to count or reject (`common/nexus/header_prefixes.go`).

use std::collections::{BTreeMap, BTreeSet};

/// A prefix and the header keys that start with it.
#[derive(Debug, PartialEq)]
pub struct Match<'a> {
    pub prefix: &'a str,
    pub keys: Vec<&'a str>,
}

/// The prefixes that at least one key starts with. Keys and prefixes must be in lower case.
pub fn matches<'a>(header: &'a BTreeMap<String, String>, prefixes: &'a [String]) -> Vec<Match<'a>> {
    let keys = |prefix: &str| -> Vec<&'a str> {
        let keys = header.keys().map(String::as_str);
        keys.filter(|key| key.starts_with(prefix)).collect()
    };
    let matches = prefixes.iter().map(|prefix| Match {
        prefix,
        keys: keys(prefix),
    });
    matches.filter(|found| !found.keys.is_empty()).collect()
}

/// The keys of all matches in order, each once.
pub fn keys<'a>(matches: &[Match<'a>]) -> Vec<&'a str> {
    let keys: BTreeSet<_> = matches
        .iter()
        .flat_map(|m| m.keys.iter().copied())
        .collect();
    keys.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_in_the_order_of_the_prefixes() {
        let header = ["b-1", "a-2", "a-1", "c"].map(|key| (key.to_owned(), String::new()));
        let header = BTreeMap::from(header);
        let prefixes = ["b", "x", "a-", "a-1"].map(str::to_owned);
        let found = matches(&header, &prefixes);
        let expected = [
            ("b", vec!["b-1"]),
            ("a-", vec!["a-1", "a-2"]),
            ("a-1", vec!["a-1"]),
        ];
        assert_eq!(found, expected.map(|(prefix, keys)| Match { prefix, keys }));
        assert_eq!(keys(&found), ["a-1", "a-2", "b-1"]);
        assert!(matches(&header, &[]).is_empty());
    }
}
