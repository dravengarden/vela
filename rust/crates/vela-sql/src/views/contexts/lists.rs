//! The lists of message ids of all requests of a query. Written out, they grow
//! with the square of the length of a run. As most requests only append, they
//! are kept as paths of one tree, and a list is the node where it ends.

use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::Arc;

/// Where a list ends. The empty one ends at the root.
pub(super) type List = u32;
pub(super) const EMPTY: List = 0;

/// What is new in a tree takes about this, with the maps growing.
const NODE_BYTES: usize = 80;

#[derive(Clone, Copy)]
struct Node {
    parent: List,
    depth: u32,
    id: u128,
}

pub(super) struct Lists {
    nodes: Vec<Node>,
    next: HashMap<(List, u128), List>,
    /// For each part, the list that was added last. The next one is often like it.
    last: [Vec<List>; 3],
    memory: MemoryReservation,
}

/// The number that an id of 32 hex digits is.
pub(super) fn number(id: &str) -> u128 {
    let hex = u128::from_str_radix(id, 16).ok();
    // No id that Vela wrote.
    let other = || {
        let half = |salt: u8| {
            let mut hasher = DefaultHasher::new();
            (salt, id).hash(&mut hasher);
            u128::from(hasher.finish())
        };
        half(0) << 64 | half(1)
    };
    hex.filter(|_| id.len() == 32).unwrap_or_else(other)
}

impl Lists {
    pub(super) fn new(memory: &Arc<dyn MemoryPool>) -> Self {
        let root = Node {
            parent: EMPTY,
            depth: 0,
            id: 0,
        };
        Self {
            nodes: vec![root],
            next: HashMap::new(),
            last: Default::default(),
            memory: MemoryConsumer::new("contexts").register(memory),
        }
    }

    pub(super) fn add(&mut self, part: usize, ids: &[&str]) -> Result<List> {
        let known = self.nodes.len();
        let before = &mut self.last[part];
        let mut list = EMPTY;
        let mut same = true;
        for (at, id) in ids.iter().enumerate() {
            let id = number(id);
            if same
                && let Some(&node) = before.get(at)
                && self.nodes[node as usize].id == id
            {
                list = node;
                continue;
            }
            if same {
                same = false;
                before.truncate(at);
            }
            let new = self.nodes.len() as List;
            let depth = at as u32 + 1;
            list = *self
                .next
                .entry((list, id))
                .or_insert_with_key(|&(parent, id)| {
                    self.nodes.push(Node { parent, depth, id });
                    new
                });
            before.push(list);
        }
        self.memory
            .try_grow((self.nodes.len() - known) * NODE_BYTES)?;
        Ok(list)
    }

    /// How many ids are in both of the contexts, each as often as both have it,
    /// how many only in the second, and how many only in the first.
    pub(super) fn compare(&self, before: &[List], now: &[List]) -> [i64; 3] {
        let (mut kept, mut added, mut removed) = (0, 0, 0);
        let mut left = HashMap::new();
        for (&before, &now) in before.iter().zip(now) {
            let (mut before, mut now) = (before, now);
            while before != now {
                let (a, b) = (self.nodes[before as usize], self.nodes[now as usize]);
                if a.depth >= b.depth {
                    *left.entry(a.id).or_insert(0_i64) -= 1;
                    before = a.parent;
                }
                if b.depth >= a.depth {
                    *left.entry(b.id).or_insert(0) += 1;
                    now = b.parent;
                }
                // Those that both have are taken off below.
                kept += i64::from(a.depth >= b.depth);
            }
            kept += i64::from(self.nodes[now as usize].depth);
        }
        for more in left.into_values() {
            added += more.max(0);
            removed += (-more).max(0);
        }
        [kept - removed, added, removed]
    }
}
