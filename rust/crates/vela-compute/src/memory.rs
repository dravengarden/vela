//! Optional collection hook for the executable that owns the allocator.
use std::cell::Cell;
use std::sync::OnceLock;

static RELEASE: OnceLock<fn()> = OnceLock::new();

pub fn install(collect: fn()) {
    let _ = RELEASE.set(collect);
}

pub fn release() {
    if let Some(collect) = RELEASE.get() {
        collect();
    }
}

/// Account on exit, including early rejection. Small requests share a
/// collection so the next batch can reuse the blocking thread's pages.
pub struct Request(pub usize);

const BATCH: usize = 2 << 20;

fn due(pending: &Cell<usize>, bytes: usize) -> bool {
    let total = pending.get().saturating_add(bytes);
    pending.set(if total >= BATCH { 0 } else { total });
    total >= BATCH
}

impl Drop for Request {
    fn drop(&mut self) {
        thread_local! {
            static PENDING: Cell<usize> = const { Cell::new(0) };
        }
        if let Some(collect) = RELEASE.get()
            && PENDING.with(|pending| due(pending, self.0))
        {
            collect();
        }
    }
}

#[test]
fn small_requests_share_a_collection() {
    let pending = Cell::new(0);
    assert!(!due(&pending, BATCH - 1));
    assert!(due(&pending, 1));
    assert!(!due(&pending, 1));
    assert!(due(&pending, usize::MAX));
    assert_eq!(pending.get(), 0);
}
