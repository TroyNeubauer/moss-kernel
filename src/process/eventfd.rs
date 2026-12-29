use crate::fs::fops::FileOps;
use crate::fs::open_file::{FileCtx, OpenFile};
use crate::memory::uaccess::{copy_from_user, copy_to_user};
use crate::process::fd_table::FdFlags;
use crate::process::thread_group::signal::Interruptable;
use crate::sched::syscall_ctx::ProcessCtx;
use crate::sync::CondVar;
use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::Future;
use core::pin::Pin;
use libkernel::error::{KernelError, Result};
use libkernel::fs::OpenFlags;
use libkernel::memory::address::UA;
use libkernel::sync::condvar::WakeupType;

const EVENTFD_MAX_VALUE: u64 = 0xFFFFFFFFFFFFFFFE;

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct EventfdFlags: u32 {
        const EFD_SEMAPHORE = 1 << 0;
        const EFD_NONBLOCK = OpenFlags::O_NONBLOCK.bits();
        const EFD_CLOEXEC = OpenFlags::O_CLOEXEC.bits();
    }
}

#[derive(Clone)]
pub struct EventFd {
    value: CondVar<u64>,
    is_semaphore: bool,
}

impl EventFd {
    fn new(initval: u32, flags: EventfdFlags) -> Self {
        let is_semaphore = flags.contains(EventfdFlags::EFD_SEMAPHORE);
        Self {
            value: CondVar::new(initval as u64),
            is_semaphore,
        }
    }

    async fn read_impl(&self, buf: UA, count: usize, nonblock: bool) -> Result<usize> {
        if count < size_of::<u64>() {
            return Err(KernelError::InvalidValue);
        }

        let value = self
            .value
            .wait_or_update(move |v| {
                if *v == 0 {
                    if nonblock {
                        return Some((Err(KernelError::TryAgain), WakeupType::None));
                    } else {
                        return None;
                    }
                }

                let ret = if self.is_semaphore {
                    *v -= 1;
                    1
                } else {
                    core::mem::replace(v, 0)
                };
                let wake_type = if Self::is_writable(*v) {
                    WakeupType::All
                } else {
                    WakeupType::None
                };
                Some((Ok(ret), wake_type))
            })
            .interruptable()
            .await
            .flatten()?;

        copy_to_user(buf.cast::<u64>(), value).await?;
        Ok(8)
    }

    async fn write_impl(&self, buf: UA, count: usize, nonblock: bool) -> Result<usize> {
        if count < size_of::<u64>() {
            return Err(KernelError::InvalidValue);
        }

        let to_add: u64 = copy_from_user(buf.cast()).await?;

        if to_add > EVENTFD_MAX_VALUE {
            return Err(KernelError::InvalidValue);
        }

        self.value
            .wait_or_update(|v| {
                let Some(result) = Self::compute_new(*v, to_add) else {
                    if nonblock {
                        return Some((Err(KernelError::TryAgain), WakeupType::None));
                    } else {
                        return None;
                    }
                };
                *v = result;
                let wake_type = if Self::is_readable(result) {
                    WakeupType::All
                } else {
                    WakeupType::None
                };
                Some((Ok(()), wake_type))
            })
            .interruptable()
            .await
            .flatten()?;

        Ok(8)
    }

    fn compute_new(value: u64, to_add: u64) -> Option<u64> {
        value
            .checked_add(to_add)
            .filter(|v| *v <= EVENTFD_MAX_VALUE)
    }

    fn is_writable(value: u64) -> bool {
        value < EVENTFD_MAX_VALUE
    }

    fn is_readable(value: u64) -> bool {
        value != 0
    }
}

#[async_trait::async_trait]
impl FileOps for EventFd {
    fn anonymous_name(&self) -> Option<&'static str> {
        Some("anon_inode:[eventfd]")
    }

    async fn read(&self, ctx: &mut FileCtx, buf: UA, count: usize) -> Result<usize> {
        self.read_impl(buf, count, ctx.flags().contains(OpenFlags::O_NONBLOCK))
            .await
    }

    async fn readat(&self, _buf: UA, _count: usize, _offset: u64) -> Result<usize> {
        Err(KernelError::SeekPipe)
    }

    async fn write(&self, ctx: &mut FileCtx, buf: UA, count: usize) -> Result<usize> {
        self.write_impl(buf, count, ctx.flags().contains(OpenFlags::O_NONBLOCK))
            .await
    }

    async fn writeat(&self, _buf: UA, _count: usize, _offset: u64) -> Result<usize> {
        Err(KernelError::SeekPipe)
    }

    fn poll_read_ready(&self) -> Pin<Box<dyn Future<Output = Result<()>> + 'static + Send>> {
        let eventfd = self.clone();

        Box::pin(async move {
            eventfd
                .value
                .wait_until(|v| {
                    if Self::is_readable(*v) {
                        Some(())
                    } else {
                        None
                    }
                })
                .await;
            Ok(())
        })
    }

    fn poll_write_ready(&self) -> Pin<Box<dyn Future<Output = Result<()>> + 'static + Send>> {
        let eventfd = self.clone();

        Box::pin(async move {
            eventfd
                .value
                .wait_until(|v| {
                    if Self::is_writable(*v) {
                        Some(())
                    } else {
                        None
                    }
                })
                .await;
            Ok(())
        })
    }

    fn has_cursor(&self) -> bool {
        false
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

    let eventfd = EventFd::new(initval, flags);
    let file = Arc::new(OpenFile::new(Box::new(eventfd), file_flags));
    let fd = ctx
        .shared()
        .fd_table
        .lock_save_irq()
        .insert_with_flags(file, fd_flags)?;
    Ok(fd.0 as usize)
}
