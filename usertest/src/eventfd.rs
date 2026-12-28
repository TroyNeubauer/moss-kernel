//! Ordered by implementation effort, easiest first.

use crate::register_test;
use libc::{EAGAIN, EFD_CLOEXEC, EFD_NONBLOCK, EFD_SEMAPHORE, EINVAL};
use std::{io, thread, time::Duration};

fn check(ret: isize) -> Result<isize, i32> {
    if ret < 0 {
        return Err(io::Error::last_os_error().raw_os_error().unwrap());
    }
    Ok(ret)
}

fn eventfd(initval: u32, flags: i32) -> i32 {
    // Die instead of hanging the suite if something blocks when it shouldn't.
    unsafe { libc::alarm(5) };
    check(unsafe { libc::eventfd(initval, flags) } as isize).unwrap() as i32
}

fn read(fd: i32) -> Result<u64, i32> {
    let mut value = 0u64;
    check(unsafe { libc::read(fd, (&raw mut value).cast(), 8) })?;
    Ok(value)
}

fn write(fd: i32, value: u64) -> Result<isize, i32> {
    check(unsafe { libc::write(fd, (&raw const value).cast(), 8) })
}

fn spawn_blocked<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> thread::JoinHandle<T> {
    let handle = thread::spawn(f);
    thread::sleep(Duration::from_millis(100));
    assert!(!handle.is_finished());
    handle
}

fn test_eventfd_counter() {
    let fd = eventfd(1, 0);
    assert_eq!(write(fd, 2), Ok(8));
    assert_eq!(write(fd, 4), Ok(8));
    assert_eq!(read(fd), Ok(7));
    assert_eq!(write(fd, 3), Ok(8));
    assert_eq!(read(fd), Ok(3));
}

register_test!(test_eventfd_counter);

fn test_eventfd_invalid_write() {
    let fd = eventfd(0, 0);
    assert_eq!(write(fd, u64::MAX), Err(EINVAL));
    let short = unsafe { libc::write(fd, [0u8; 7].as_ptr().cast(), 7) };
    assert_eq!(check(short), Err(EINVAL));
}

register_test!(test_eventfd_invalid_write);

fn test_eventfd_shared_with_child() {
    let fd = eventfd(0, 0);
    unsafe {
        let pid = libc::fork();
        if pid == 0 {
            write(fd, 7).unwrap();
            libc::_exit(0);
        }
        assert_eq!(libc::waitpid(pid, std::ptr::null_mut(), 0), pid);
    }
    assert_eq!(read(fd), Ok(7));
}

register_test!(test_eventfd_shared_with_child);

fn test_eventfd_cloexec() {
    let fd = eventfd(0, EFD_CLOEXEC);
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, libc::FD_CLOEXEC);
}

register_test!(test_eventfd_cloexec);

fn test_eventfd_nonblock() {
    let fd = eventfd(0, EFD_NONBLOCK);
    assert_eq!(read(fd), Err(EAGAIN));
}

register_test!(test_eventfd_nonblock);

fn test_eventfd_semaphore() {
    let fd = eventfd(2, EFD_SEMAPHORE | EFD_NONBLOCK);
    assert_eq!(read(fd), Ok(1));
    assert_eq!(read(fd), Ok(1));
    assert_eq!(read(fd), Err(EAGAIN));
}

register_test!(test_eventfd_semaphore);

fn test_eventfd_read_blocks_until_write() {
    let fd = eventfd(0, 0);
    let reader_thread = spawn_blocked(move || read(fd));
    write(fd, 5).unwrap();
    assert_eq!(reader_thread.join().unwrap(), Ok(5));
}

register_test!(test_eventfd_read_blocks_until_write);

fn test_eventfd_each_write_wakes_one_reader() {
    let fd = eventfd(0, 0);
    let reader_threads = [(); 2].map(|_| thread::spawn(move || read(fd).unwrap()));
    let num_finished = || reader_threads.iter().filter(|r| r.is_finished()).count();

    thread::sleep(Duration::from_secs(1));
    assert_eq!(num_finished(), 0);
    write(fd, 5).unwrap();
    thread::sleep(Duration::from_secs(1));
    assert_eq!(num_finished(), 1);
    write(fd, 6).unwrap();

    let mut values = reader_threads.map(|r| r.join().unwrap());
    values.sort();
    assert_eq!(values, [5, 6]);
}

// register_test!(test_eventfd_each_write_wakes_one_reader);

fn test_eventfd_write_blocks_until_read() {
    let max = u64::MAX - 1;
    let fd = eventfd(0, 0);
    write(fd, max).unwrap();
    let writer_thread = spawn_blocked(move || write(fd, 3));
    assert_eq!(read(fd), Ok(max));
    assert_eq!(writer_thread.join().unwrap(), Ok(8));
    assert_eq!(read(fd), Ok(3));
}

// register_test!(test_eventfd_write_blocks_until_read);

fn test_eventfd_wakes_epoll() {
    let fd = eventfd(0, 0);
    let mut event = libc::epoll_event {
        events: libc::EPOLLIN as u32,
        u64: 0,
    };
    let epfd = unsafe { libc::epoll_create1(0) };
    let rc = unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fd, &mut event) };
    assert_eq!(rc, 0);

    let waiter_thread = spawn_blocked(move || unsafe { libc::epoll_wait(epfd, &mut event, 1, -1) });
    write(fd, 1).unwrap();
    assert_eq!(waiter_thread.join().unwrap(), 1);
}

// register_test!(test_eventfd_wakes_epoll);
