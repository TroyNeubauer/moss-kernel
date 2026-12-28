use crate::fs::fops::FileOps;
use crate::fs::open_file::{FileCtx, OpenFile};
use crate::memory::uaccess::{copy_from_user, copy_to_user};
use crate::process::fd_table::FdFlags;
use crate::sched::syscall_ctx::ProcessCtx;
use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use libkernel::error::{KernelError, Result};
use libkernel::fs::OpenFlags;
use libkernel::memory::address::UA;
use libkernel::sync::waker_set::WakerSet;

const EVENTFD_MAX_VALUE: u64 = 0xFFFFFFFFFFFFFFFE;

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct EventfdFlags: u32 {
        const EFD_SEMAPHORE = 1 << 0;
        const EFD_NONBLOCK = OpenFlags::O_NONBLOCK.bits();
        const EFD_CLOEXEC = OpenFlags::O_CLOEXEC.bits();
    }
}

pub struct EventFd {
    value: AtomicU64,
    read_waiters: WakerSet,
    write_waiters: WakerSet,
}

impl EventFd {
    fn new(initval: u32) -> Self {
        Self {
            value: AtomicU64::new(initval as u64),
            read_waiters: WakerSet::new(),
            write_waiters: WakerSet::new(),
        }
    }

    async fn read_impl(&self, buf: UA, count: usize, nonblock: bool) -> Result<usize> {
        if count < size_of_val(&self.value) {
            return Err(KernelError::InvalidValue);
        }

        let mut value = self.value.load(Ordering::Acquire);
        loop {
            if value == 0 {
                if nonblock {
                    return Err(KernelError::TryAgain);
                }
                // Need &mut here, maybe we just use Condvar...
                // self.read_waiters.register(waker)
                todo!();
            }

            // TODO; implement semaphore mode
            let new_value = 0;
            match self.value.compare_exchange_weak(
                value,
                new_value,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Err(new_value) => {
                    value = new_value;
                    continue;
                }
                Ok(v) => {
                    log::info!("Took value {v} from eventfd");
                    copy_to_user(buf.cast::<u64>(), v).await?;
                    return Ok(8);
                }
            }
        }
    }

    async fn write_impl(&self, buf: UA, count: usize, nonblock: bool) -> Result<usize> {
        if count < size_of_val(&self.value) {
            return Err(KernelError::InvalidValue);
        }

        let to_add: u64 = copy_from_user(buf.cast()).await?;
        let mut value = self.value.load(Ordering::Acquire);
        loop {
            let Some(result) = Self::compute_new(value, to_add) else {
                if nonblock {
                    return Err(KernelError::TryAgain);
                } else {
                    panic!("Blocking not implemented yet");
                }
            };

            match self.value.compare_exchange_weak(
                value,
                result,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Err(new_value) => {
                    value = new_value;
                    continue;
                }
                Ok(_) => {
                    log::info!("Wrote {to_add} to eventfd. New value: {result}");
                    return Ok(8);
                }
            }
        }
    }

    fn compute_new(value: u64, to_add: u64) -> Option<u64> {
        value
            .checked_add(to_add)
            .filter(|v| *v <= EVENTFD_MAX_VALUE)
    }
}

#[async_trait::async_trait]
impl FileOps for EventFd {
    async fn read(&self, ctx: &mut FileCtx, buf: UA, count: usize) -> Result<usize> {
        self.read_impl(buf, count, ctx.flags().contains(OpenFlags::O_NONBLOCK))
            .await
    }

    async fn readat(&self, buf: UA, count: usize, _offset: u64) -> Result<usize> {
        self.read_impl(buf, count, false).await
    }

    async fn write(&self, ctx: &mut FileCtx, buf: UA, count: usize) -> Result<usize> {
        self.write_impl(buf, count, ctx.flags().contains(OpenFlags::O_NONBLOCK))
            .await
    }

    async fn writeat(&self, buf: UA, count: usize, _offset: u64) -> Result<usize> {
        self.write_impl(buf, count, false).await
    }

    fn poll_read_ready(&self) -> Pin<Box<dyn Future<Output = Result<()>> + 'static + Send>> {
        todo!()
    }

    // TODO: poll write ready

    fn as_eventfd(&self) -> Option<&EventFd> {
        Some(self)
    }
}

pub async fn sys_eventfd(ctx: &ProcessCtx, initval: u32, flags: u32) -> Result<usize> {
    let flags = EventfdFlags::from_bits(flags).ok_or(KernelError::InvalidValue)?;

    let file_flags = if flags.contains(EventfdFlags::EFD_NONBLOCK) {
        OpenFlags::O_NONBLOCK
    } else {
        OpenFlags::empty()
    };
    let fd_flags = if flags.contains(EventfdFlags::EFD_CLOEXEC) {
        FdFlags::CLOEXEC
    } else {
        FdFlags::empty()
    };

    let signalfd = EventFd::new(initval);
    let file = Arc::new(OpenFile::new(Box::new(signalfd), file_flags));
    let fd = ctx
        .shared()
        .fd_table
        .lock_save_irq()
        .insert_with_flags(file, fd_flags)?;
    Ok(fd.0 as usize)
}
