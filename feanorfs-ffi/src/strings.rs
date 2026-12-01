use feanorfs_agent_core::{Runtime, Workspace};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::CString;
use std::os::raw::c_char;
use std::panic;
use std::path::Path;
use std::ptr;
use std::sync::{Arc, LazyLock, Mutex};

thread_local! {
    pub(crate) static LAST_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
}

pub(crate) static RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);
pub(crate) static RETURNED_STRINGS: LazyLock<Mutex<HashMap<usize, Box<[u8]>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
pub(crate) const MAX_FFI_INPUT_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_FFI_OUTPUT_BYTES: usize = 1024 * 1024;

pub(crate) fn set_error(msg: impl Into<String>) {
    let msg = msg.into();
    let mut safe = String::new();
    for character in msg.chars().take(4096) {
        if character.is_control() {
            safe.extend(character.escape_default());
        } else {
            safe.push(character);
        }
    }
    LAST_ERROR.with(|error| *error.borrow_mut() = Some(safe));
}

pub(crate) fn clear_error() {
    LAST_ERROR.with(|e| *e.borrow_mut() = None);
}

pub(crate) fn return_string(value: impl Into<Vec<u8>>) -> *const c_char {
    let cstring = match CString::new(value) {
        Ok(value) => value,
        Err(error) => {
            set_error(error.to_string());
            return ptr::null();
        }
    };
    let mut allocation = cstring.into_bytes_with_nul().into_boxed_slice();
    let pointer = allocation.as_mut_ptr().cast::<c_char>() as *const c_char;
    RETURNED_STRINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(pointer as usize, allocation);
    pointer
}

/// `serde_json` writes incrementally, so an over-bound result fails closed
/// with a typed overflow error instead of building an unbounded buffer.
pub(crate) struct BoundedJsonWriter {
    buffer: Vec<u8>,
    limit: usize,
    overflowed: bool,
}

impl std::io::Write for BoundedJsonWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buffer.len().saturating_add(bytes.len()) > self.limit {
            self.overflowed = true;
            return Err(std::io::Error::other(
                "serialized output exceeds the FFI bound",
            ));
        }
        self.buffer.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn ok_json<T: serde::Serialize>(value: &T) -> *const c_char {
    let mut writer = BoundedJsonWriter {
        buffer: Vec::with_capacity(MAX_FFI_OUTPUT_BYTES.min(64 * 1024)),
        limit: MAX_FFI_OUTPUT_BYTES,
        overflowed: false,
    };
    match serde_json::to_writer(&mut writer, value) {
        Ok(()) if !writer.overflowed => return_string(writer.buffer),
        Ok(()) => {
            set_error(format!(
                "serialized output exceeds {MAX_FFI_OUTPUT_BYTES} bytes"
            ));
            ptr::null()
        }
        Err(error) => {
            set_error(error.to_string());
            ptr::null()
        }
    }
}

pub(crate) fn ok_string(value: impl Into<Vec<u8>>) -> *const c_char {
    return_string(value)
}

pub(crate) fn runtime() -> Result<Arc<Runtime>, String> {
    RUNTIME
        .lock()
        .map_err(|e| e.to_string())?
        .clone()
        .ok_or_else(|| "call ffs_runtime_init first".to_string())
}

/// Each agent call opens the workspace fresh (new cache DB pool + transport).
/// This is intentional: callers pass `root` every time; no handle API yet.
pub(crate) fn workspace(root: *const c_char) -> Result<Workspace, String> {
    let root = cstr_req(root)?;
    let rt = runtime()?;
    Workspace::open(&rt, Path::new(&root)).map_err(|e| e.to_string())
}

pub(crate) fn bounded_cstr(ptr: *const c_char) -> Result<String, String> {
    if ptr.is_null() {
        return Err("required string argument is null".to_string());
    }
    for length in 0..=MAX_FFI_INPUT_BYTES {
        let byte = unsafe { ptr.add(length).read() };
        if byte == 0 {
            let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), length) };
            return std::str::from_utf8(bytes)
                .map(str::to_string)
                .map_err(|error| error.to_string());
        }
    }
    Err(format!(
        "string argument exceeds {MAX_FFI_INPUT_BYTES} bytes"
    ))
}

pub(crate) fn cstr_opt(ptr: *const c_char) -> Result<Option<String>, String> {
    if ptr.is_null() {
        return Ok(None);
    }
    bounded_cstr(ptr).map(Some)
}

/// Read a required bounded UTF-8 C string argument. Exported callers declare
/// the pointer validity requirement in their `# Safety` contract.
pub(crate) fn cstr_req(ptr: *const c_char) -> Result<String, String> {
    bounded_cstr(ptr)
}

pub(crate) fn catch_ptr(f: impl FnOnce() -> *const c_char + panic::UnwindSafe) -> *const c_char {
    match panic::catch_unwind(f) {
        Ok(ptr) => ptr,
        Err(_) => {
            set_error("internal panic");
            ptr::null()
        }
    }
}

pub(crate) fn catch_i32(f: impl FnOnce() -> i32 + panic::UnwindSafe) -> i32 {
    match panic::catch_unwind(f) {
        Ok(code) => code,
        Err(_) => {
            set_error("internal panic");
            -1
        }
    }
}

/// Parses one required JSON input and runs `op` against the workspace.
pub(crate) fn run_json_op<I, O>(
    root: *const c_char,
    input_json: *const c_char,
    label: &str,
    op: impl FnOnce(&Workspace, I) -> anyhow::Result<O>,
) -> *const c_char
where
    I: serde::de::DeserializeOwned,
    O: serde::Serialize,
{
    clear_error();
    let input_json = match cstr_req(input_json) {
        Ok(value) => value,
        Err(error) => {
            set_error(error);
            return ptr::null();
        }
    };
    let input: I = match serde_json::from_str(&input_json) {
        Ok(value) => value,
        Err(error) => {
            set_error(format!("invalid {label} input: {error}"));
            return ptr::null();
        }
    };
    match workspace(root).and_then(|ws| op(&ws, input).map_err(|error| error.to_string())) {
        Ok(result) => ok_json(&result),
        Err(error) => {
            set_error(error);
            ptr::null()
        }
    }
}

pub(crate) fn imp_runtime_init() -> i32 {
    catch_i32(|| {
        let mut guard = match RUNTIME.lock() {
            Ok(guard) => guard,
            Err(error) => {
                set_error(error.to_string());
                return -1;
            }
        };
        if guard.is_some() {
            clear_error();
            return 0;
        }
        match Runtime::new() {
            Ok(runtime) => {
                *guard = Some(runtime);
                clear_error();
                0
            }
            Err(error) => {
                set_error(error.to_string());
                -1
            }
        }
    })
}

pub(crate) unsafe fn imp_string_free(s: *const c_char) {
    if s.is_null() {
        return;
    }
    let allocation = RETURNED_STRINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&(s as usize));
    drop(allocation);
}

pub(crate) fn imp_last_error() -> *const c_char {
    catch_ptr(|| {
        let msg = LAST_ERROR.with(|e| e.borrow().clone()).unwrap_or_default();
        return_string(msg.into_bytes())
    })
}
