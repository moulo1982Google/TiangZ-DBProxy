//! Windows：未处理异常过滤器。异常线程只登记请求并等待，转储和文本记录由预先创建的 `crash-dump` 线程完成，
//! 这样栈溢出等栈空间不足的情况也能写出转储。写完后交回原过滤器（或系统默认处理），进程照常以原异常码结束。
//! Windows: unhandled-exception filter. The faulting thread only records the request and waits; a pre-spawned
//! `crash-dump` thread writes the dump and text record, so it also works when the faulting stack is nearly exhausted.
//! Afterwards the previous filter (or the system default) runs and the process ends with the original exception code.

use std::{
    cell::UnsafeCell,
    fs, io,
    mem::MaybeUninit,
    os::windows::io::AsRawHandle,
    sync::{
        Mutex, MutexGuard, OnceLock, TryLockError,
        atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering},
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
const DONE: u8 = 2;

static ENTERED: AtomicBool = AtomicBool::new(false);
static PHASE: AtomicU8 = AtomicU8::new(IDLE);
static THREAD_ID: AtomicU32 = AtomicU32::new(0);
static EXCEPTION_STORAGE: StaticExceptionStorage = StaticExceptionStorage::new();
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

/// 静态零分配异常存储区；异常过滤器在发布 `PHASE = REQUESTED` 前直接用两次 `ptr::copy_nonoverlapping`
/// 写入此处，零堆分配、零大栈帧，转储线程永不解引用异常线程栈上的指针。
/// Static zero-allocation exception storage populated directly inside `filter()` via two
/// `ptr::copy_nonoverlapping` calls (zero heap allocation, zero large stack temporaries) before
/// publishing `PHASE = REQUESTED`, so the dump worker never touches faulting-thread stack pointers.
#[repr(C)]
struct StaticExceptionStorage {
    record: UnsafeCell<MaybeUninit<EXCEPTION_RECORD>>,
    context: UnsafeCell<MaybeUninit<CONTEXT>>,
    has_record: AtomicBool,
    has_context: AtomicBool,
}

// SAFETY: Access is strictly synchronized by the one-shot `ENTERED` + `PHASE` protocol:
// only the single faulting thread that wins `ENTERED.swap(true, AcqRel)` writes into
// `record`/`context` before publishing `PHASE.store(REQUESTED, Release)`; the dedicated
// `crash-dump` thread only reads after observing `PHASE.load(Acquire) == REQUESTED`.
unsafe impl Sync for StaticExceptionStorage {}

impl StaticExceptionStorage {
    const fn new() -> Self {
        Self {
            record: UnsafeCell::new(MaybeUninit::uninit()),
            context: UnsafeCell::new(MaybeUninit::uninit()),
            has_record: AtomicBool::new(false),
            has_context: AtomicBool::new(false),
        }
    }

    /// # Safety
    /// Caller must ensure `copy_into_storage` has completed and been synchronized before calling,
    /// with no concurrent or subsequent writes to `self`.
    unsafe fn record(&self) -> Option<&EXCEPTION_RECORD> {
        // SAFETY: `has_record` is true only after `self.record` was fully initialized via `copy_nonoverlapping`.
        self.has_record
            .load(Ordering::Acquire)
            .then(|| unsafe { (*self.record.get()).assume_init_ref() })
    }

    /// # Safety
    /// Caller must ensure `copy_into_storage` has completed and been synchronized before calling,
    /// with no concurrent or subsequent writes to `self`.
    unsafe fn context(&self) -> Option<&CONTEXT> {
        // SAFETY: `has_context` is true only after `self.context` was fully initialized via `copy_nonoverlapping`.
        self.has_context
            .load(Ordering::Acquire)
            .then(|| unsafe { (*self.context.get()).assume_init_ref() })
    }
}

/// 一次未处理异常的自有副本摘要；所有数据均由异常过滤器提前拷入静态缓冲区，
/// 转储线程永不接触异常线程栈，即使 120 秒等待超时也不会悬空。
/// Owned summary of one unhandled exception copied from static storage; the dump worker never
/// dereferences faulting-thread stack pointers even if the 120s wait expires.
pub struct NativeException {
    pub thread_id: u32,
    pub code: u32,
    pub address: usize,
    pub access: Option<(&'static str, usize)>,
    record: Option<EXCEPTION_RECORD>,
    context: Option<CONTEXT>,
}

impl NativeException {
    /// 直接在异常过滤器内把 `EXCEPTION_RECORD` 与 `CONTEXT` 拷入静态存储区（零堆分配、零大栈帧）。
    /// Copy `EXCEPTION_RECORD` and `CONTEXT` directly into static storage inside `filter()`
    /// with zero heap allocation and zero large stack temporaries (stack-overflow safe).
    ///
    /// # Safety
    /// - Caller must hold exclusive write access to `storage` (no concurrent reader or writer).
    /// - `pointers` must be null or point to a valid `EXCEPTION_POINTERS` whose non-null
    ///   `ExceptionRecord` / `ContextRecord` fields point to valid structs for the duration of this call.
    unsafe fn copy_into_storage(
        pointers: *const EXCEPTION_POINTERS,
        storage: &StaticExceptionStorage,
    ) {
        // SAFETY: caller guarantees `pointers` is null or readable.
        let Some(pointers_ref) = (unsafe { pointers.as_ref() }) else {
            storage.has_record.store(false, Ordering::Release);
            storage.has_context.store(false, Ordering::Release);
            return;
        };
        if !pointers_ref.ExceptionRecord.is_null() {
            // SAFETY: exclusive write access to `storage.record`; destination is properly aligned and
            // does not overlap with the OS exception record on the faulting stack.
            let dst = unsafe { (*storage.record.get()).as_mut_ptr() };
            unsafe {
                std::ptr::copy_nonoverlapping(pointers_ref.ExceptionRecord, dst, 1);
                // Clear chained stack pointer so nothing in static storage can dangle after `filter()` returns.
                (*dst).ExceptionRecord = std::ptr::null_mut();
            }
            storage.has_record.store(true, Ordering::Release);
        } else {
            storage.has_record.store(false, Ordering::Release);
        }
        if !pointers_ref.ContextRecord.is_null() {
            // SAFETY: exclusive write access to `storage.context`; destination has `CONTEXT` alignment
            // and does not overlap with the OS context record on the faulting stack.
            let dst = unsafe { (*storage.context.get()).as_mut_ptr() };
            unsafe {
                std::ptr::copy_nonoverlapping(pointers_ref.ContextRecord, dst, 1);
            }
            storage.has_context.store(true, Ordering::Release);
        } else {
            storage.has_context.store(false, Ordering::Release);
        }
    }

    /// 在独立转储线程上从静态存储区构造 `NativeException`。
    /// Construct `NativeException` on the dedicated dump worker thread from static storage.
    ///
    /// # Safety
    /// `copy_into_storage` must have finished and been synchronized before calling, with no further writes.
    unsafe fn from_storage(storage: &StaticExceptionStorage, thread_id: u32) -> Self {
        // SAFETY: synchronized by caller (e.g. `PHASE == REQUESTED` Acquire load).
        let record = unsafe { storage.record() }.copied();
        let context = unsafe { storage.context() }.copied();
        let (code, address, access) = match &record {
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
            record,
            context,
        }
    }

    /// 用 `MiniDumpWriteDump` 把本进程写入 `file`（受进程级 `dbghelp` 串行锁保护）。
    /// Write this process to `file` with `MiniDumpWriteDump` under the process-wide `dbghelp` lock.
    pub fn write_minidump(&self, file: &fs::File) -> io::Result<()> {
        let _dbghelp = try_lock_dbghelp_for_faulting_thread(self.thread_id, DBGHELP_WAIT)?;
        let mut record_copy = self.record;
        let mut context_copy = self.context;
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
            while PHASE.load(Ordering::Acquire) != REQUESTED {
                thread::park();
            }
            // SAFETY: `PHASE == REQUESTED` happens-after `filter()` finished writing
            // `EXCEPTION_STORAGE` and `THREAD_ID`, and `ENTERED` prevents any second write.
            let exception = unsafe {
                NativeException::from_storage(&EXCEPTION_STORAGE, THREAD_ID.load(Ordering::Acquire))
            };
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
        // SAFETY: `ENTERED` grants exclusive one-shot write access to `EXCEPTION_STORAGE`;
        // copying finishes completely before `PHASE = REQUESTED` wakes `worker`, so `worker`
        // never receives or dereferences any faulting-thread stack pointer.
        unsafe {
            NativeException::copy_into_storage(pointers, &EXCEPTION_STORAGE);
        }
        // SAFETY: 无参数的系统调用。 / Parameterless system call.
        THREAD_ID.store(unsafe { GetCurrentThreadId() }, Ordering::Release);
        PHASE.store(REQUESTED, Ordering::Release);
        worker.unpark();
        let deadline = Instant::now() + DUMP_WAIT;
        while PHASE.load(Ordering::Acquire) != DONE && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if PHASE.load(Ordering::Acquire) != DONE {
            // 只写固定文本，不分配内存。转储线程只读取静态副本，即使此处立即返回也不存在悬空指针。
            // Fixed text only, no allocation. The dump thread reads only from static storage,
            // so returning immediately after `DUMP_WAIT` is completely UAF-free and spin-free.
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
    fn copy_into_storage_copies_exception_and_context_independently_of_source_stack() {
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
        let pointers = EXCEPTION_POINTERS {
            ExceptionRecord: &raw mut record,
            ContextRecord: &raw mut context,
        };

        let storage = StaticExceptionStorage::new();
        let expected_record_ptr = unsafe { (*storage.record.get()).as_ptr() } as usize;
        let expected_context_ptr = unsafe { (*storage.context.get()).as_ptr() } as usize;

        // SAFETY: exclusive write access to `storage`; `pointers` is valid for this call.
        unsafe {
            NativeException::copy_into_storage(&raw const pointers, &storage);
        }

        // Clobber source stack structs immediately after `copy_into_storage` (simulating `filter()`
        // returning before `worker` even wakes up) to prove zero reliance on source stack.
        record.ExceptionCode = 0;
        record.ExceptionAddress = std::ptr::null_mut();
        record.ExceptionInformation[1] = 0;
        context.ContextFlags = 0;
        std::hint::black_box((&record, &context));

        // Verify storage holds independent in-place copies with cleared chained pointer.
        let stored_record = unsafe { storage.record() }.expect("record copy must be in storage");
        assert_eq!(
            stored_record as *const EXCEPTION_RECORD as usize, expected_record_ptr,
            "record must be copied in-place into StaticExceptionStorage without heap allocation"
        );
        assert!(
            stored_record.ExceptionRecord.is_null(),
            "chained stack pointer must be cleared"
        );
        let stored_context = unsafe { storage.context() }.expect("context copy must be in storage");
        assert_eq!(
            stored_context as *const CONTEXT as usize, expected_context_ptr,
            "context must be copied in-place into StaticExceptionStorage without heap allocation"
        );

        // Worker constructs NativeException solely from static storage after source stack is gone.
        let copied = unsafe { NativeException::from_storage(&storage, 42) };
        assert_eq!(copied.thread_id, 42);
        assert_eq!(copied.code, EXCEPTION_ACCESS_VIOLATION);
        assert_eq!(copied.address, 0x1234_5678);
        assert_eq!(copied.access, Some(("write", 0xdead_beef)));
        let copied_record = copied.record.expect("record copy must be present");
        assert!(copied_record.ExceptionRecord.is_null());
        assert_eq!(
            copied_record.ExceptionCode as u32,
            EXCEPTION_ACCESS_VIOLATION
        );
        let copied_context = copied.context.expect("context copy must be present");
        assert_eq!(copied_context.ContextFlags, 0x0010_0001);

        // Null pointers are handled safely without reading uninitialized storage.
        let null_storage = StaticExceptionStorage::new();
        unsafe {
            NativeException::copy_into_storage(std::ptr::null(), &null_storage);
        }
        let empty = unsafe { NativeException::from_storage(&null_storage, 7) };
        assert_eq!(empty.thread_id, 7);
        assert_eq!(empty.code, 0);
        assert!(empty.record.is_none());
        assert!(empty.context.is_none());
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
