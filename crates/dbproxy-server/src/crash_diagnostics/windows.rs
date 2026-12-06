//! Windows：未处理异常过滤器。异常线程只登记请求并等待，转储和文本记录由预先创建的 `crash-dump` 线程完成，
//! 这样栈溢出等栈空间不足的情况也能写出转储。写完后交回原过滤器（或系统默认处理），进程照常以原异常码结束。
//! Windows: unhandled-exception filter. The faulting thread only records the request and waits; a pre-spawned
//! `crash-dump` thread writes the dump and text record, so it also works when the faulting stack is nearly exhausted.
//! Afterwards the previous filter (or the system default) runs and the process ends with the original exception code.

use std::{
    fs, io,
    os::windows::io::AsRawHandle,
    sync::{
        Mutex, MutexGuard, OnceLock, TryLockError,
        atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU32, Ordering},
    },
    thread::{self, Thread},
    time::{Duration, Instant},
};

use windows_sys::Win32::System::{
    Diagnostics::Debug::{
        CONTEXT, EXCEPTION_POINTERS, EXCEPTION_RECORD, LPTOP_LEVEL_EXCEPTION_FILTER,
        MINIDUMP_EXCEPTION_INFORMATION, MINIDUMP_TYPE, MiniDumpNormal, MiniDumpWithHandleData,
        MiniDumpWithIndirectlyReferencedMemory, MiniDumpWithThreadInfo,
        MiniDumpWithUnloadedModules, MiniDumpWriteDump, SetUnhandledExceptionFilter,
    },
    Threading::{GetCurrentProcess, GetCurrentThreadId},
};

use super::report::access_operation;

const EXCEPTION_CONTINUE_SEARCH: i32 = 0;
const EXCEPTION_ACCESS_VIOLATION: u32 = 0xC000_0005;
/// 异常线程最多等待转储线程多久；超时后照常交回系统处理。
/// How long the faulting thread waits for the dump thread before handing over to the system anyway.
const DUMP_WAIT: Duration = Duration::from_secs(120);
/// 等待其他线程释放 `dbghelp` 串行锁的最长时长；若持锁者正是异常线程本身则立刻放弃转储。
/// Maximum wait for another thread to finish a `dbghelp` call; skipped immediately if the faulting thread holds it.
const DBGHELP_WAIT: Duration = Duration::from_secs(5);

/// 小型转储：线程、栈、间接引用内存、句柄和卸载模块；不含完整堆，体积通常为几 MB。
/// Mini dump: threads, stacks, indirectly referenced memory, handles and unloaded modules; no full heap.
const DUMP_TYPE: MINIDUMP_TYPE = MiniDumpNormal
    | MiniDumpWithThreadInfo
    | MiniDumpWithIndirectlyReferencedMemory
    | MiniDumpWithUnloadedModules
    | MiniDumpWithHandleData;

const IDLE: u8 = 0;
const REQUESTED: u8 = 1;
const COPYING: u8 = 2;
const COPIED: u8 = 3;
const DONE: u8 = 4;
const TIMED_OUT: u8 = 5;

static ENTERED: AtomicBool = AtomicBool::new(false);
static PHASE: AtomicU8 = AtomicU8::new(IDLE);
static REQUEST: AtomicPtr<EXCEPTION_POINTERS> = AtomicPtr::new(std::ptr::null_mut());
static THREAD_ID: AtomicU32 = AtomicU32::new(0);
static WORKER: OnceLock<Thread> = OnceLock::new();
static PREVIOUS: OnceLock<LPTOP_LEVEL_EXCEPTION_FILTER> = OnceLock::new();

/// `dbghelp.dll` 非线程安全，统一串行化进程内 `Backtrace` 符号化与 `MiniDumpWriteDump` 调用。
/// `dbghelp.dll` is single-threaded; serialize in-process backtrace symbolization and `MiniDumpWriteDump`.
static DBGHELP_LOCK: Mutex<()> = Mutex::new(());
static DBGHELP_OWNER: AtomicU32 = AtomicU32::new(0);

struct DbgHelpOwnerGuard<'a> {
    _guard: MutexGuard<'a, ()>,
}

impl Drop for DbgHelpOwnerGuard<'_> {
    fn drop(&mut self) {
        DBGHELP_OWNER.store(0, Ordering::Release);
    }
}

/// 在进程级 `dbghelp` 串行锁保护下执行回调（用于 Windows 下的 panic 回溯符号化）。
/// Runs `f` under the process-wide `dbghelp` lock (used for Windows panic backtrace symbolization).
pub(crate) fn with_dbghelp_lock<T>(f: impl FnOnce() -> T) -> T {
    let guard = DBGHELP_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // SAFETY: 无参数的系统调用。 / Parameterless system call.
    DBGHELP_OWNER.store(unsafe { GetCurrentThreadId() }, Ordering::Release);
    let _owner = DbgHelpOwnerGuard { _guard: guard };
    f()
}

fn try_lock_dbghelp_for_faulting_thread(
    faulting_thread_id: u32,
    wait: Duration,
) -> io::Result<DbgHelpOwnerGuard<'static>> {
    let deadline = Instant::now() + wait;
    loop {
        if faulting_thread_id != 0 && DBGHELP_OWNER.load(Ordering::Acquire) == faulting_thread_id {
            return Err(io::Error::other(
                "dbghelp lock is held by the faulting thread; skipping minidump to avoid reentrant deadlock",
            ));
        }
        match DBGHELP_LOCK.try_lock() {
            Ok(guard) => {
                // SAFETY: 无参数的系统调用。 / Parameterless system call.
                DBGHELP_OWNER.store(unsafe { GetCurrentThreadId() }, Ordering::Release);
                return Ok(DbgHelpOwnerGuard { _guard: guard });
            }
            Err(TryLockError::Poisoned(poisoned)) => {
                let guard = poisoned.into_inner();
                // SAFETY: 无参数的系统调用。 / Parameterless system call.
                DBGHELP_OWNER.store(unsafe { GetCurrentThreadId() }, Ordering::Release);
                return Ok(DbgHelpOwnerGuard { _guard: guard });
            }
            Err(TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Err(io::Error::other(
                        "timed out waiting for dbghelp lock; skipping minidump",
                    ));
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

struct OwnedExceptionData {
    record: Option<Box<EXCEPTION_RECORD>>,
    context: Option<Box<CONTEXT>>,
}

/// 一次未处理异常的自有副本摘要；拷贝完成后不再依赖异常线程栈，即使 120 秒等待超时也不会悬空。
/// Owned summary of one unhandled exception; once copied, it never references the faulting thread's stack even if the 120s wait expires.
pub struct NativeException {
    pub thread_id: u32,
    pub code: u32,
    pub address: usize,
    pub access: Option<(&'static str, usize)>,
    owned: Option<OwnedExceptionData>,
}

impl NativeException {
    /// # Safety
    /// `pointers` 为空或指向异常线程仍在 `COPYING` 阶段冻结等待的有效 `EXCEPTION_POINTERS`。
    /// `pointers` is null or points to valid `EXCEPTION_POINTERS` while the faulting thread stays blocked in `COPYING`.
    unsafe fn from_pointers(pointers: *mut EXCEPTION_POINTERS, thread_id: u32) -> Self {
        // SAFETY: 见函数说明。 / See the function contract.
        let Some(pointers_ref) = (unsafe { pointers.as_ref() }) else {
            return Self {
                thread_id,
                code: 0,
                address: 0,
                access: None,
                owned: None,
            };
        };
        // SAFETY: 异常线程尚未离开过滤器，深拷贝后切断链式 ExceptionRecord 指针以防悬空。
        // Faulting thread is still blocked in filter; deep-copy and clear chained ExceptionRecord pointer so nothing dangles.
        let record = unsafe { pointers_ref.ExceptionRecord.as_ref() }.map(|record| {
            let mut copied = Box::new(*record);
            copied.ExceptionRecord = std::ptr::null_mut();
            copied
        });
        // SAFETY: 同上；深拷贝 CONTEXT 到堆上，对齐由 Box 按 align_of::<CONTEXT>() 保证。
        // Same contract; deep-copy CONTEXT onto the heap with proper alignment via Box.
        let context = unsafe { pointers_ref.ContextRecord.as_ref() }.map(|ctx| Box::new(*ctx));

        let (code, address, access) = match record.as_deref() {
            Some(record) => {
                let code = record.ExceptionCode as u32;
                let access = (code == EXCEPTION_ACCESS_VIOLATION && record.NumberParameters >= 2)
                    .then(|| {
                        (
                            access_operation(record.ExceptionInformation[0]),
                            record.ExceptionInformation[1],
                        )
                    });
                (code, record.ExceptionAddress as usize, access)
            }
            None => (0, 0, None),
        };
        Self {
            thread_id,
            code,
            address,
            access,
            owned: Some(OwnedExceptionData { record, context }),
        }
    }

    /// 用 `MiniDumpWriteDump` 把本进程写入 `file`（受进程级 `dbghelp` 串行锁保护）。
    /// Write this process to `file` with `MiniDumpWriteDump` under the process-wide `dbghelp` lock.
    pub fn write_minidump(&self, file: &fs::File) -> io::Result<()> {
        let _dbghelp = try_lock_dbghelp_for_faulting_thread(self.thread_id, DBGHELP_WAIT)?;
        let mut record_copy = self
            .owned
            .as_ref()
            .and_then(|data| data.record.as_deref().copied());
        let mut context_copy = self
            .owned
            .as_ref()
            .and_then(|data| data.context.as_deref().copied());
        let mut exception_pointers = EXCEPTION_POINTERS {
            ExceptionRecord: record_copy.as_mut().map_or(std::ptr::null_mut(), |record| {
                record as *mut EXCEPTION_RECORD
            }),
            ContextRecord: context_copy
                .as_mut()
                .map_or(std::ptr::null_mut(), |context| context as *mut CONTEXT),
        };
        let has_pointers = !exception_pointers.ExceptionRecord.is_null()
            || !exception_pointers.ContextRecord.is_null();
        let information = MINIDUMP_EXCEPTION_INFORMATION {
            ThreadId: self.thread_id,
            ExceptionPointers: &raw mut exception_pointers,
            ClientPointers: 0,
        };
        let exception = if has_pointers {
            &information as *const MINIDUMP_EXCEPTION_INFORMATION
        } else {
            std::ptr::null()
        };
        // SAFETY: 句柄来自打开的可写文件；`exception_pointers` 指向本线程栈上的自有副本且已持有 `dbghelp` 串行锁。
        // Handle comes from an open writable file; `exception_pointers` points to owned copies on this thread and `dbghelp` is locked.
        let written = unsafe {
            MiniDumpWriteDump(
                GetCurrentProcess(),
                std::process::id(),
                file.as_raw_handle(),
                DUMP_TYPE,
                exception,
                std::ptr::null(),
                std::ptr::null(),
            )
        };
        if written == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

/// 预先创建转储线程并安装过滤器；只处理第一次未处理异常。
/// Spawn the dump thread and install the filter; only the first unhandled exception is handled.
pub fn install(handler: impl FnOnce(&NativeException) + Send + 'static) -> io::Result<()> {
    let worker = thread::Builder::new()
        .name("crash-dump".into())
        .spawn(move || {
            loop {
                let phase = PHASE.load(Ordering::Acquire);
                if phase == REQUESTED {
                    if PHASE
                        .compare_exchange(REQUESTED, COPYING, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                    continue;
                }
                if phase == TIMED_OUT {
                    return;
                }
                thread::park();
            }
            let pointers = REQUEST.swap(std::ptr::null_mut(), Ordering::AcqRel);
            // SAFETY: 当前处于 `COPYING` 阶段，异常线程在 `PHASE != COPYING` 前不会离开过滤器。
            // During `COPYING`, the faulting thread will not leave the filter until `PHASE` advances to `COPIED`.
            let exception = unsafe {
                NativeException::from_pointers(pointers, THREAD_ID.load(Ordering::Acquire))
            };
            PHASE.store(COPIED, Ordering::Release);
            handler(&exception);
            PHASE.store(DONE, Ordering::Release);
        })?;
    if WORKER.set(worker.thread().clone()).is_err() {
        return Err(io::Error::other(
            "the Windows crash filter is already installed",
        ));
    }
    // SAFETY: 过滤器是满足签名的 extern "system" 函数。 / The filter is an extern "system" function of the right type.
    let previous = unsafe { SetUnhandledExceptionFilter(Some(filter)) };
    let _ = PREVIOUS.set(previous);
    Ok(())
}

unsafe extern "system" fn filter(pointers: *const EXCEPTION_POINTERS) -> i32 {
    if !ENTERED.swap(true, Ordering::AcqRel)
        && let Some(worker) = WORKER.get()
    {
        REQUEST.store(pointers.cast_mut(), Ordering::Release);
        // SAFETY: 无参数的系统调用。 / Parameterless system call.
        THREAD_ID.store(unsafe { GetCurrentThreadId() }, Ordering::Release);
        PHASE.store(REQUESTED, Ordering::Release);
        worker.unpark();
        let deadline = Instant::now() + DUMP_WAIT;
        while PHASE.load(Ordering::Acquire) != DONE && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if PHASE.load(Ordering::Acquire) != DONE {
            // 若转储线程尚未开始拷贝则原子标记超时以阻止其解引用栈指针；若正在拷贝则等待微秒级拷贝完成。
            // Atomically cancel before copy starts, or wait out the microsecond-scale copy so stack pointers never dangle.
            if PHASE
                .compare_exchange(REQUESTED, TIMED_OUT, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                while PHASE.load(Ordering::Acquire) == COPYING {
                    thread::yield_now();
                }
            }
            // 只写固定文本，不分配内存。转储线程可能仍在用自有副本写文件，文件可能不完整。
            // Fixed text only, no allocation. The dump thread may still be writing from its owned copy; files may be incomplete.
            let _ = io::Write::write_all(
                &mut io::stderr(),
                b"TiangZ DBProxy crash dump timed out after 120 s; the minidump and native record may be missing or incomplete\n",
            );
        }
    }
    match PREVIOUS.get().copied().flatten() {
        // SAFETY: 原过滤器由系统返回，按原约定调用。 / The previous filter came from the system; call it as intended.
        Some(previous) => unsafe { previous(pointers) },
        None => EXCEPTION_CONTINUE_SEARCH,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_pointers_copies_exception_and_context_independently_of_source_stack() {
        let mut chained = unsafe { std::mem::zeroed::<EXCEPTION_RECORD>() };
        let mut record = unsafe { std::mem::zeroed::<EXCEPTION_RECORD>() };
        record.ExceptionCode = EXCEPTION_ACCESS_VIOLATION as i32;
        record.ExceptionAddress = 0x1234_5678usize as *mut core::ffi::c_void;
        record.ExceptionRecord = &raw mut chained;
        record.NumberParameters = 2;
        record.ExceptionInformation[0] = 1;
        record.ExceptionInformation[1] = 0xdead_beef;
        let mut context = unsafe { std::mem::zeroed::<CONTEXT>() };
        context.ContextFlags = 0x0010_0001;
        let mut pointers = EXCEPTION_POINTERS {
            ExceptionRecord: &raw mut record,
            ContextRecord: &raw mut context,
        };

        // SAFETY: pointers and its targets are valid for the duration of from_pointers.
        let copied = unsafe { NativeException::from_pointers(&raw mut pointers, 42) };
        // Clobber source stack structs to prove NativeException owns independent copies.
        record.ExceptionCode = 0;
        record.ExceptionInformation[1] = 0;
        context.ContextFlags = 0;
        std::hint::black_box((&record, &context));

        assert_eq!(copied.thread_id, 42);
        assert_eq!(copied.code, EXCEPTION_ACCESS_VIOLATION);
        assert_eq!(copied.address, 0x1234_5678);
        assert_eq!(copied.access, Some(("write", 0xdead_beef)));
        let owned = copied.owned.as_ref().expect("owned copy must be present");
        let owned_record = owned.record.as_ref().expect("record copy must be present");
        assert!(
            owned_record.ExceptionRecord.is_null(),
            "chained stack pointer must be cleared"
        );
        assert_eq!(
            owned_record.ExceptionCode as u32,
            EXCEPTION_ACCESS_VIOLATION
        );
        let owned_context = owned
            .context
            .as_ref()
            .expect("context copy must be present");
        assert_eq!(owned_context.ContextFlags, 0x0010_0001);
    }

    #[test]
    fn dbghelp_lock_detects_faulting_thread_ownership_and_serializes_other_threads() {
        let current_tid = unsafe { GetCurrentThreadId() };
        let err = with_dbghelp_lock(|| {
            try_lock_dbghelp_for_faulting_thread(current_tid, Duration::from_millis(50))
                .err()
                .expect("faulting thread holding dbghelp lock must bail immediately")
        });
        assert!(err.to_string().contains("faulting thread"));

        // After releasing the lock, acquiring for another thread id succeeds immediately.
        let guard = try_lock_dbghelp_for_faulting_thread(
            current_tid.wrapping_add(1),
            Duration::from_millis(50),
        );
        assert!(guard.is_ok());
    }
}
