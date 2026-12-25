//! An ordered set kept as a B+tree of shared nodes that count their
//! subtrees, so a clone costs one pointer and a write to it copies only the
//! nodes on the path to the item written, while rank queries and walks
//! from an index stay logarithmic. A removal that leaves a node too small
//! also copies the neighbour it merges with, so it copies at most two
//! nodes per level.
//!
//! ```text
//! branch    keys             K1      K2     ...     Kn
//!           children     C0      C1      C2   ...      Cn
//!           counts       N0      N1      N2   ...      Nn
//!                        |       |       |             |
//!                        v       v       v             v
//! leaf or branch       items   items   items         items
//!                      < K1    >= K1   >= K2         >= Kn
//! ```
//!
//! The rank of an item under `Ci` is `N0 + ... + N(i-1)`, plus its rank within
//! `Ci`. Finding the item at an index subtracts the same counts on the way down.
//!
//! A write to a tree that a clone shares copies the nodes marked `'`:
//!
//! ```text
//! clone     root       map     root'
//!          / |  \             / |  \
//!         A  B   C           A  B'  C
//! ```

use std::sync::Arc;

/// The most items a leaf holds and the most children a branch holds. A
/// write to a shared tree copies one node per level, so this balances the
/// size of each copy against the depth.
const MAX: usize = 64;

/// The fewest items or children a node other than the root holds. It is
/// well below half of `MAX`, so a node that just split does not merge
/// again at the next removal.
const MIN: usize = MAX / 4;

#[derive(Clone)]
enum Node<T> {
    Leaf(Vec<T>),
    Branch(Branch<T>),
}

/// `keys[i]` is the first item under `children[i + 1]`, so the items of
/// `children[i]` are all below it. Removing that item replaces the key,
/// so the tree keeps no copy of an item it no longer holds.
#[derive(Clone)]
struct Branch<T> {
    keys: Vec<T>,
    children: Vec<Arc<Node<T>>>,
    /// The number of items under each child.
    counts: Vec<usize>,
}

impl<T: Ord + Clone> Node<T> {
    fn len(&self) -> usize {
        match self {
            Node::Leaf(items) => items.len(),
            Node::Branch(branch) => branch.counts.iter().sum(),
        }
    }

    /// The first item. Only the root may be empty, and it has no parent
    /// to ask for its first item.
    fn first(&self) -> &T {
        let mut node = self;
        loop {
            match node {
                Node::Leaf(items) => return &items[0],
                Node::Branch(branch) => node = &branch.children[0],
            }
        }
    }

    /// The number of items in a leaf or children in a branch.
    fn width(&self) -> usize {
        match self {
            Node::Leaf(items) => items.len(),
            Node::Branch(branch) => branch.children.len(),
        }
    }

    /// Inserts `item`, which must not be in the tree. A node that grows
    /// past `MAX` splits, and returns the key and the node to add to its
    /// right in the parent.
    fn insert(&mut self, item: T) -> Option<(T, Node<T>)> {
        match self {
            Node::Leaf(items) => {
                let at = items.partition_point(|x| *x < item);
                items.insert(at, item);
            }
            Node::Branch(branch) => {
                let i = branch.keys.partition_point(|key| *key <= item);
                branch.counts[i] += 1;
                if let Some((key, right)) = Arc::make_mut(&mut branch.children[i]).insert(item) {
                    branch.add_right_of(i, key, right);
                }
            }
        }
        (self.width() > MAX).then(|| self.split())
    }

    /// Removes `item`, returning whether it was there. A child left with
    /// fewer than `MIN` items or children takes some from, or merges with,
    /// a neighbour.
    fn remove(&mut self, item: &T) -> bool {
        match self {
            Node::Leaf(items) => {
                let Ok(at) = items.binary_search(item) else {
                    return false;
                };
                items.remove(at);
            }
            Node::Branch(branch) => {
                let i = branch.keys.partition_point(|key| key <= item);
                let child = Arc::make_mut(&mut branch.children[i]);
                if !child.remove(item) {
                    return false;
                }
                branch.counts[i] -= 1;
                if i > 0 && branch.keys[i - 1] == *item {
                    branch.keys[i - 1] = child.first().clone();
                }
                if child.width() < MIN {
                    branch.rebalance(i);
                }
            }
        }
        true
    }

    /// Splits off the upper half, returning the key between the halves.
    fn split(&mut self) -> (T, Node<T>) {
        match self {
            Node::Leaf(items) => {
                let right = items.split_off(items.len() / 2);
                (right[0].clone(), Node::Leaf(right))
            }
            Node::Branch(branch) => {
                let mid = branch.children.len() / 2;
                let children = branch.children.split_off(mid);
                let counts = branch.counts.split_off(mid);
                let keys = branch.keys.split_off(mid);
                let key = branch.keys.pop().expect("a branch splits with keys");
                let right = Branch {
                    keys,
                    children,
                    counts,
                };
                (key, Node::Branch(right))
            }
        }
    }

    /// Appends `right`, which `key` separates from this node and which is
    /// at the same depth.
    fn append(&mut self, key: T, right: Node<T>) {
        match (self, right) {
            (Node::Leaf(items), Node::Leaf(right)) => items.extend(right),
            (Node::Branch(branch), Node::Branch(right)) => {
                branch.keys.push(key);
                branch.keys.extend(right.keys);
                branch.children.extend(right.children);
                branch.counts.extend(right.counts);
            }
            _ => unreachable!("siblings are at the same depth"),
        }
    }
}

impl<T: Ord + Clone> Branch<T> {
    /// Adds `node` as the child right of `children[i]`, whose items it
    /// took, with `key` between them.
    fn add_right_of(&mut self, i: usize, key: T, node: Node<T>) {
        let moved = node.len();
        self.counts[i] -= moved;
        self.keys.insert(i, key);
        self.children.insert(i + 1, Arc::new(node));
        self.counts.insert(i + 1, moved);
    }

    /// Merges `children[i]` with a neighbour, then splits the result
    /// evenly if it is too wide, which leaves both halves at least `MIN`
    /// wide.
    fn rebalance(&mut self, i: usize) {
        let left = i.saturating_sub(1);
        let right = Arc::unwrap_or_clone(self.children.remove(left + 1));
        let key = self.keys.remove(left);
        self.counts[left] += self.counts.remove(left + 1);
        let node = Arc::make_mut(&mut self.children[left]);
        node.append(key, right);
        if node.width() > MAX {
            let (key, right) = node.split();
            self.add_right_of(left, key, right);
        }
    }
}

/// An ordered set of distinct items, which clones share until one writes.
#[derive(Clone)]
pub struct RankTree<T> {
    root: Arc<Node<T>>,
    len: usize,
}

impl<T> Default for RankTree<T> {
    fn default() -> Self {
        Self {
            root: Arc::new(Node::Leaf(Vec::new())),
            len: 0,
        }
    }
}

impl<T: Ord + Clone> RankTree<T> {
    pub fn len(&self) -> usize {
        self.len
    }

    /// Inserts `item`, which must not be in the set.
    pub fn insert(&mut self, item: T) {
        let root = Arc::make_mut(&mut self.root);
        if let Some((key, right)) = root.insert(item) {
            let left = std::mem::replace(root, Node::Leaf(Vec::new()));
            let counts = vec![left.len(), right.len()];
            *root = Node::Branch(Branch {
                keys: vec![key],
                children: vec![Arc::new(left), Arc::new(right)],
                counts,
            });
        }
        self.len += 1;
    }

    /// Removes `item`, returning whether it was there. It should be: an
    /// absent item still copies the path to where it would be.
    pub fn remove(&mut self, item: &T) -> bool {
        let root = Arc::make_mut(&mut self.root);
        if !root.remove(item) {
            return false;
        }
        if let Node::Branch(branch) = root {
            if branch.children.len() == 1 {
                let child = branch.children.pop().expect("a branch has a child");
                self.root = child;
            }
        }
        self.len -= 1;
        true
    }

    /// The number of items for which `below` holds. `below` must hold for
    /// every item under some bound and for none above it, as `|x| x < y`
    /// does.
    pub fn count_below(&self, below: impl Fn(&T) -> bool) -> usize {
        let mut node = &*self.root;
        let mut count = 0;
        loop {
            match node {
                Node::Leaf(items) => return count + items.partition_point(&below),
                Node::Branch(branch) => {
                    let i = branch.keys.partition_point(&below);
                    count += branch.counts[..i].iter().sum::<usize>();
                    node = &branch.children[i];
                }
            }
        }
    }

    /// The items in order, starting from the one at index `start`.
    pub fn iter_from(&self, start: usize) -> Iter<'_, T> {
        let mut stack = Vec::new();
        let mut node = &*self.root;
        let mut skip = start;
        loop {
            match node {
                Node::Leaf(items) => {
                    let leaf = items[skip.min(items.len())..].iter();
                    return Iter { stack, leaf };
                }
                Node::Branch(branch) => {
                    let mut i = 0;
                    while i + 1 < branch.children.len() && skip >= branch.counts[i] {
                        skip -= branch.counts[i];
                        i += 1;
                    }
                    stack.push(&branch.children[i + 1..]);
                    node = &branch.children[i];
                }
            }
        }
    }
}

/// The items of a `RankTree` in order.
pub struct Iter<'a, T> {
    /// For each branch above the leaf, the children still to visit.
    stack: Vec<&'a [Arc<Node<T>>]>,
    leaf: std::slice::Iter<'a, T>,
}

impl<'a, T> Iterator for Iter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<&'a T> {
        loop {
            if let Some(item) = self.leaf.next() {
                return Some(item);
            }
            loop {
                let siblings = self.stack.last_mut()?;
                if let Some((node, rest)) = siblings.split_first() {
                    *siblings = rest;
                    match &**node {
                        Node::Leaf(items) => {
                            self.leaf = items.iter();
                            break;
                        }
                        Node::Branch(branch) => self.stack.push(&branch.children),
                    }
                } else {
                    self.stack.pop();
                }
            }
        }
    }
}

#[cfg(test)]
impl<T: Ord + Clone> RankTree<T> {
    /// Checks the counts, widths, depth and key bounds of every node.
    pub fn check(&self) {
        fn walk<T: Ord + Clone>(
            node: &Node<T>,
            is_root: bool,
            low: Option<&T>,
            high: Option<&T>,
        ) -> (usize, usize) {
            assert!(node.width() <= MAX);
            assert!(is_root || node.width() >= MIN);
            match node {
                Node::Leaf(items) => {
                    assert!(items.windows(2).all(|w| w[0] < w[1]));
                    assert!(low.is_none_or(|low| items.iter().all(|x| x >= low)));
                    assert!(high.is_none_or(|high| items.iter().all(|x| x < high)));
                    (items.len(), 0)
                }
                Node::Branch(branch) => {
                    assert!(!is_root || branch.children.len() >= 2);
                    assert_eq!(branch.keys.len() + 1, branch.children.len());
                    assert_eq!(branch.counts.len(), branch.children.len());
                    assert!(branch.keys.windows(2).all(|w| w[0] < w[1]));
                    let mut depths = Vec::new();
                    for (i, child) in branch.children.iter().enumerate() {
                        let low = if i == 0 {
                            low
                        } else {
                            Some(&branch.keys[i - 1])
                        };
                        let high = branch.keys.get(i).or(high);
                        let (len, depth) = walk(child, false, low, high);
                        assert_eq!(len, branch.counts[i]);
                        assert!(i == 0 || *child.first() == branch.keys[i - 1]);
                        depths.push(depth);
                    }
                    assert!(depths.windows(2).all(|w| w[0] == w[1]));
                    (branch.counts.iter().sum(), depths[0] + 1)
                }
            }
        }
        assert_eq!(walk(&self.root, true, None, None).0, self.len);
    }

    /// The number of nodes in this tree that `other` does not share.
    pub fn nodes_not_shared_with(&self, other: &Self) -> usize {
        fn pointers<T>(node: &Arc<Node<T>>, out: &mut Vec<*const Node<T>>) {
            out.push(Arc::as_ptr(node));
            if let Node::Branch(branch) = &**node {
                for child in &branch.children {
                    pointers(child, out);
                }
            }
        }
        let (mut mine, mut theirs) = (Vec::new(), Vec::new());
        pointers(&self.root, &mut mine);
        pointers(&other.root, &mut theirs);
        let theirs: std::collections::HashSet<_> = theirs.into_iter().collect();
        mine.iter().filter(|node| !theirs.contains(node)).count()
    }

    /// The number of levels.
    pub fn depth(&self) -> usize {
        let mut node = &*self.root;
        let mut depth = 1;
        while let Node::Branch(branch) = node {
            node = &branch.children[0];
            depth += 1;
        }
        depth
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn behaves_like_an_ordered_set() {
        let mut tree = RankTree::default();
        let mut model = BTreeSet::new();
        // A fixed pseudo-random mix of inserts and removes over a small
        // range of values, so removes often hit and the tree both grows
        // through several levels and shrinks back.
        let mut seed: u32 = 7;
        for step in 0..60_000 {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let value = (seed >> 8) % 20_000;
            let removing = (step / 20_000) % 2 == 1;
            if removing {
                if model.remove(&value) {
                    tree.remove(&value);
                }
            } else if model.insert(value) {
                tree.insert(value);
            }
            assert_eq!(tree.len(), model.len());
            if step % 1_000 == 0 {
                tree.check();
                assert!(tree.iter_from(0).eq(model.iter()));
            }
        }
        tree.check();
        for bound in (0..20_000).step_by(97) {
            let below = model.range(..bound).count();
            assert_eq!(tree.count_below(|&x| x < bound), below);
            assert!(tree
                .iter_from(below)
                .take(50)
                .eq(model.range(bound..).take(50)));
        }
        while let Some(value) = model.pop_first() {
            tree.remove(&value);
        }
        tree.check();
        assert_eq!(tree.depth(), 1);
        assert_eq!(tree.iter_from(0).count(), 0);
    }

    #[test]
    fn a_removed_item_leaves_no_copy_behind() {
        let items: Vec<Arc<str>> = (0..5_000).map(|i| Arc::from(format!("{i:05}"))).collect();
        let mut tree = RankTree::default();
        for item in &items {
            tree.insert(Arc::clone(item));
        }
        // Remove in a scattered order, so many removed items were keys.
        for i in (0..5_000).map(|i| (i * 7_919) % 5_000) {
            assert!(tree.remove(&items[i]));
            assert_eq!(Arc::strong_count(&items[i]), 1);
        }
        tree.check();
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn a_write_copies_one_path_of_a_shared_tree() {
        let mut tree = RankTree::default();
        for value in 0..100_000 {
            tree.insert(value);
        }
        let shared = tree.clone();
        assert_eq!(tree.nodes_not_shared_with(&shared), 0);
        tree.insert(-1);
        assert!(tree.nodes_not_shared_with(&shared) <= tree.depth());
        assert!(tree.remove(&50_000));
        assert!(!tree.remove(&50_000));
        // Each write copies at most a path, plus a neighbour and a split
        // node per level when a removal rebalances.
        assert!(tree.nodes_not_shared_with(&shared) <= 4 * tree.depth());
        assert_eq!(shared.len(), 100_000);
        assert!(shared.iter_from(0).copied().eq(0..100_000));
        shared.check();
        tree.check();
    }
}
