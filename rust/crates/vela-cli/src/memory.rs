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

/// The CLI owns the allocator. Library users keep their own policy.
#[cfg(all(target_os = "linux", target_env = "musl"))]
pub(crate) fn tune_allocator() {
    unsafe extern "C" {
        fn mi_option_set_default(option: std::ffi::c_int, value: std::ffi::c_long);
    }
    // mi_option_t in libmimalloc-sys. Explicit environment options win.
    const ARENA_EAGER_COMMIT: std::ffi::c_int = 4;
    const PURGE_DELAY: std::ffi::c_int = 15;
    // SAFETY: both are documented options and affect future allocations only.
    unsafe {
        mi_option_set_default(ARENA_EAGER_COMMIT, 0);
        mi_option_set_default(PURGE_DELAY, 1000);
    }
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none()
        && std::env::var_os("MIMALLOC_RESET_DELAY").is_none()
    {
        vela_compute::memory::install(collect);
    }
}

#[cfg(all(target_os = "linux", target_env = "musl"))]
fn collect() {
    unsafe extern "C" {
        fn mi_collect(force: bool);
    }
    // SAFETY: mimalloc operates on the current thread's heap and synchronizes
    // the process-wide purge of free arena slices internally.
    unsafe { mi_collect(true) };
}
