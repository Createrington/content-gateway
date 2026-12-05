use std::{collections::HashSet, hash::Hash};

pub const SHA1_LENGTH: usize = 40;

/// A lowercase SHA-1, or none when the text is not one.
pub fn sha1_of(text: &str) -> Option<String> {
    (text.len() == SHA1_LENGTH && text.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| text.to_ascii_lowercase())
}

/// The items in their first order, each once, or `None` when more than `most` different ones are listed.
pub fn distinct<T: Eq + Hash + Clone>(
    items: impl IntoIterator<Item = T>,
    most: usize,
) -> Option<Vec<T>> {
    let mut seen = HashSet::new();
    let mut kept = Vec::new();
    for item in items {
        if seen.insert(item.clone()) {
            if kept.len() == most {
                return None;
            }
            kept.push(item);
        }
    }
    Some(kept)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_keeps_the_first_order_and_refuses_more_than_the_most() {
        assert_eq!(distinct([3, 1, 3, 2, 1], 3), Some(vec![3, 1, 2]));
        assert_eq!(distinct([3, 1, 3, 2, 1, 2, 3], 3), Some(vec![3, 1, 2]));
        assert_eq!(distinct([3, 1, 3, 2, 4], 3), None);
        assert_eq!(distinct(Vec::<u64>::new(), 3), Some(vec![]));
    }
}
