//! Optional driver API for registered NVIDIA buffers. The CPU wheel does not
//! require a CUDA runtime, and classification works on non-Python I/O threads.
use super::{load_symbol, DynamicLibrary};
use std::ffi::{c_int, c_void};
use std::sync::OnceLock;

type Context = *mut c_void;
type Status = c_int;
struct Driver {
    attributes: unsafe extern "C" fn(u32, *const c_int, *mut *mut c_void, u64) -> Status,
    push: unsafe extern "C" fn(Context) -> Status,
    pop: unsafe extern "C" fn(*mut Context) -> Status,
    synchronize: unsafe extern "C" fn() -> Status,
    copy_to_host: unsafe extern "C" fn(*mut c_void, u64, usize) -> Status,
}

fn driver() -> Result<Option<&'static Driver>, String> {
    static DRIVER: OnceLock<Result<Option<Driver>, String>> = OnceLock::new();
    DRIVER
        .get_or_init(|| unsafe {
            let handle = libc::dlopen(c"libcuda.so.1".as_ptr(), libc::RTLD_LOCAL | libc::RTLD_NOW);
            if handle.is_null() {
                return Ok(None);
            }
            let lib = DynamicLibrary(handle);
            macro_rules! symbol {
                ($name:literal) => {
                    load_symbol(lib, $name)
                        .ok_or_else(|| format!("CUDA driver missing {}", $name))?
                };
            }
            Ok(Some(Driver {
                attributes: symbol!("cuPointerGetAttributes"),
                push: symbol!("cuCtxPushCurrent_v2"),
                pop: symbol!("cuCtxPopCurrent_v2"),
                synchronize: symbol!("cuCtxSynchronize"),
                copy_to_host: symbol!("cuMemcpyDtoH_v2"),
            }))
        })
        .as_ref()
        .map(|d| d.as_ref())
        .map_err(Clone::clone)
}

fn check(name: &str, rc: Status) -> Result<(), String> {
    if rc == 0 {
        Ok(())
    } else {
        Err(format!("{name} returned CUDA error {rc}"))
    }
}

pub fn pointer_context(addr: usize) -> Result<Option<usize>, String> {
    let Some(d) = driver()? else { return Ok(None) };
    let mut context: Context = std::ptr::null_mut();
    let mut kind: c_int = 0;
    // cuPointerGetAttributes sets defaults for ordinary unregistered host pointers.
    let attributes = [1, 2]; // CONTEXT, MEMORY_TYPE
    let mut outputs = [
        (&mut context as *mut Context).cast(),
        (&mut kind as *mut c_int).cast(),
    ];
    let status =
        unsafe { (d.attributes)(2, attributes.as_ptr(), outputs.as_mut_ptr(), addr as u64) };
    // A live device allocation requires an initialized driver. Looking up
    // ordinary host memory must not initialize CUDA in a CPU-only client.
    if matches!(status, 3 | 100) {
        return Ok(None);
    }
    check("cuPointerGetAttributes", status)?;
    match kind {
        0 | 1 => Ok(None),
        2 | 4 if !context.is_null() => Ok(Some(context as usize)),
        _ => Err(format!(
            "unsupported CUDA allocation type {kind} or missing context"
        )),
    }
}

/// Wait for producers in a registered allocation's CUDA context.
pub fn synchronize_context(context: usize) -> Result<(), String> {
    let d = driver()?.ok_or("CUDA driver unavailable")?;
    unsafe {
        check("cuCtxPushCurrent", (d.push)(context as Context))?;
        let wait = check("cuCtxSynchronize", (d.synchronize)());
        let mut previous = std::ptr::null_mut();
        wait.and(check("cuCtxPopCurrent", (d.pop)(&mut previous)))?;
    }
    Ok(())
}

/// # Safety
/// Both ranges cover `len` live bytes; the destination is CPU memory.
pub unsafe fn copy_to_host(
    context: usize,
    source: usize,
    dst: *mut c_void,
    len: usize,
) -> Result<(), String> {
    let d = driver()?.ok_or("CUDA driver unavailable")?;
    check("cuCtxPushCurrent", (d.push)(context as Context))?;
    let copy = check("cuMemcpyDtoH", (d.copy_to_host)(dst, source as u64, len));
    let mut previous = std::ptr::null_mut();
    let pop = check("cuCtxPopCurrent", (d.pop)(&mut previous));
    copy.and(pop)
}
