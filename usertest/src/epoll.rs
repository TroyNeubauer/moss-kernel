use crate::register_test;
use std::{io, os::fd::AsRawFd, thread, time::Duration};

fn test_epoll_create() {
    unsafe {
        let fd = libc::epoll_create1(0);
        assert!(
            fd >= 0,
            "epoll_create1 failed: {}",
            std::io::Error::last_os_error()
        );
        libc::close(fd);
    }
}
register_test!(test_epoll_create);

fn test_epoll_add_wait() {
    unsafe {
        let epfd = libc::epoll_create1(0);
        assert!(epfd >= 0);

        let mut fds = [0; 2];
        let res = libc::pipe(fds.as_mut_ptr());
        assert_eq!(res, 0);

        let mut ev = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: 42,
        };

        let res = libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fds[0], &mut ev);
        assert_eq!(res, 0);

        // write to pipe
        let data = [1u8; 1];
        libc::write(fds[1], data.as_ptr() as *const libc::c_void, 1);

        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 1];
        let res = libc::epoll_wait(epfd, events.as_mut_ptr(), 1, 100);
        assert_eq!(res, 1);
        assert_eq!(events[0].u64, 42);

        libc::close(fds[0]);
        libc::close(fds[1]);
        libc::close(epfd);
    }
}
register_test!(test_epoll_add_wait);

fn test_epoll_wakes_on_pipe_write() {
    unsafe {
        // Die instead of hanging the suite if epoll_wait never wakes.
        libc::alarm(5);
        let epfd = libc::epoll_create1(0);
        let mut fds = [0; 2];
        assert_eq!(libc::pipe(fds.as_mut_ptr()), 0);

        let mut event = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: 0,
        };
        let res = libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fds[0], &mut event);
        assert_eq!(res, 0);

        // No timeout, since epoll_wait rechecks the pipe when one expires.
        let waiter = thread::spawn(move || libc::epoll_wait(epfd, &mut event, 1, -1));
        thread::sleep(Duration::from_millis(100));
        assert_eq!(libc::write(fds[1], [1u8].as_ptr().cast(), 1), 1);
        assert_eq!(waiter.join().unwrap(), 1);
    }
}
register_test!(test_epoll_wakes_on_pipe_write);

fn test_epoll_rejects_unpollable_file() {
    let dir = std::fs::File::open("/").unwrap();
    let mut event = libc::epoll_event {
        events: libc::EPOLLIN as u32,
        u64: 0,
    };
    let res = unsafe {
        let epfd = libc::epoll_create1(0);
        libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, dir.as_raw_fd(), &mut event)
    };
    assert_eq!(res, -1);
    assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
}
register_test!(test_epoll_rejects_unpollable_file);

fn test_epoll_ignores_unsupported_direction() {
    unsafe {
        let mut mask = std::mem::zeroed();
        libc::sigemptyset(&mut mask);
        libc::sigaddset(&mut mask, libc::SIGUSR1);
        libc::sigprocmask(libc::SIG_BLOCK, &mask, std::ptr::null_mut());
        // A signalfd can never be written to.
        let fd = libc::signalfd(-1, &mask, 0);

        let epfd = libc::epoll_create1(0);
        let mut event = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLOUT) as u32,
            u64: 0,
        };
        let res = libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fd, &mut event);
        assert_eq!(res, 0);
        assert_eq!(libc::epoll_wait(epfd, &mut event, 1, 0), 0);

        libc::kill(libc::getpid(), libc::SIGUSR1);
        assert_eq!(libc::epoll_wait(epfd, &mut event, 1, 100), 1);
        assert_eq!({ event.events }, libc::EPOLLIN as u32);
    }
}
register_test!(test_epoll_ignores_unsupported_direction);
