#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Naming the routines makes the linker take them, and with them their
/// `memcpy`, `memmove`, `memset`, `memcmp` and `bcmp` symbols, before it would
/// pull the slower ones of musl from libc. Release acceptance checks that the
/// binary has this module.
#[cfg(all(
    target_arch = "x86_64",
    target_os = "linux",
    target_env = "musl",
    target_feature = "crt-static"
))]
mod fast_memory {
    use std::ffi::{c_int, c_void};
    use vela_mem::exported as m;
    type Copy = unsafe extern "C" fn(*mut c_void, *const c_void, usize) -> *mut c_void;
    type Compare = unsafe extern "C" fn(*const c_void, *const c_void, usize) -> c_int;
    #[used]
    static COPY: [Copy; 2] = [m::memcpy, m::memmove];
    #[used]
    static FILL: unsafe extern "C" fn(*mut c_void, c_int, usize) -> *mut c_void = m::memset;
    #[used]
    static COMPARE: [Compare; 2] = [m::memcmp, m::bcmp];
}

/// Commit arenas on demand. Retain free pages for a few milliseconds so
/// adjacent column reads can reuse them without refaulting every buffer,
/// while bounding how long sealing workspaces contribute to resident memory.
/// An explicit MIMALLOC_* setting for either option takes precedence.
#[cfg(all(target_os = "linux", target_env = "musl"))]
pub(crate) fn tune_allocator() {
    unsafe extern "C" {
        fn mi_option_set(option: std::ffi::c_int, value: std::ffi::c_long);
    }
    // Values of `mi_option_t`, the same in mimalloc 2 and 3.
    const ARENA_EAGER_COMMIT: std::ffi::c_int = 4;
    const PURGE_DELAY: std::ffi::c_int = 15;
    for (option, name, value) in [
        (ARENA_EAGER_COMMIT, "MIMALLOC_ARENA_EAGER_COMMIT", 0),
        (PURGE_DELAY, "MIMALLOC_PURGE_DELAY", 4),
    ] {
        if std::env::var_os(name).is_none() {
            // SAFETY: setting a documented option is always allowed; it only
            // changes how later allocations obtain and return memory.
            unsafe { mi_option_set(option, value) };
        }
    }
}
