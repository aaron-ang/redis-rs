//! A map keyed by the command table's names.

use std::ptr;

/// Sorted by name.
pub struct ByName<T> {
    entries: Vec<(&'static str, T)>,
    /// Index of the last name used. Clients repeat commands, and a repeated
    /// name is the same string in memory, so comparing pointers finds it.
    last: usize,
}

impl<T> Default for ByName<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            last: 0,
        }
    }
}

impl<T: Default> ByName<T> {
    #[inline]
    pub fn entry(&mut self, name: &'static str) -> &mut T {
        let repeated = self
            .entries
            .get(self.last)
            .is_some_and(|(last, _)| ptr::eq(*last, name));
        if !repeated {
            self.last = self.find_or_insert(name);
        }
        &mut self.entries[self.last].1
    }

    #[cold]
    fn find_or_insert(&mut self, name: &'static str) -> usize {
        self.entries
            .binary_search_by_key(&name, |(name, _)| name)
            .unwrap_or_else(|index| {
                self.entries.insert(index, (name, T::default()));
                index
            })
    }
}

impl<T> ByName<T> {
    pub fn get(&self, name: &str) -> Option<&T> {
        let index = self.entries.binary_search_by_key(&name, |(name, _)| name);
        index.ok().map(|index| &self.entries[index].1)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &T)> {
        self.entries.iter().map(|(name, value)| (*name, value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_each_name_apart_and_in_order() {
        let mut counts = ByName::<u32>::default();
        // Each insertion before the last name moves it.
        for name in ["set", "set", "get", "get", "set", "del", "get", "set"] {
            *counts.entry(name) += 1;
        }
        let all: Vec<_> = counts.iter().map(|(name, &count)| (name, count)).collect();
        assert_eq!(all, [("del", 1), ("get", 3), ("set", 4)]);
        assert_eq!(counts.get("get"), Some(&3));
        assert_eq!(counts.get("mget"), None);
    }

    #[test]
    fn equal_names_at_other_addresses_share_an_entry() {
        let mut counts = ByName::<u32>::default();
        *counts.entry("get") += 1;
        *counts.entry(String::from("get").leak()) += 1;
        assert_eq!(counts.get("get"), Some(&2));
    }
}
