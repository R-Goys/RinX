use std::{
    collections::HashMap,
    io::{self, ErrorKind, Read, Write},
    net::{TcpListener, TcpStream},
    os::fd::{AsRawFd, RawFd},
    sync::mpsc::{self, Receiver, Sender, TryRecvError},
    thread,
    time::Duration,
};

use nix::{
    poll::PollTimeout, sys::epoll::{Epoll, EpollCreateFlags, EpollEvent, EpollFlags}
};

const MAX_EVENTS: usize = 128;
const LISTENER_TOKEN: u64 = u64::MAX;

pub struct RinX {
    listener: TcpListener,
    epoll: Epoll,
    timeout: PollTimeout,
    events: Vec<EpollEvent>,
    conns: HashMap<RawFd, Conn>,
    workers: Vec<Sender<WorkMessage>>,
    next_worker: usize,
    result_rx: Receiver<WorkResult>,
}

struct Conn {
    socket: TcpStream,
    out: Vec<u8>,
}

struct WorkItem {
    fd: RawFd,
    data: Vec<u8>,
}

struct WorkResult {
    fd: RawFd,
    data: Vec<u8>,
}

enum WorkMessage {
    Task(WorkItem),
    Shutdown,
}

impl RinX {
    pub fn new(addr: &str, timeout: Duration, worker_count: usize) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;

        let epoll = Epoll::new(EpollCreateFlags::EPOLL_CLOEXEC).map_err(io_from_nix)?;
        let timeout = PollTimeout::try_from(timeout)
            .map_err(|err| io::Error::new(ErrorKind::InvalidInput, err))?;

        let (result_tx, result_rx) = mpsc::channel();
        let workers = spawn_workers(worker_count.max(1), result_tx)?;

        let rinx = Self {
            listener,
            epoll,
            timeout,
            events: vec![EpollEvent::empty(); MAX_EVENTS],
            conns: HashMap::new(),
            workers,
            next_worker: 0,
            result_rx,
        };

        let event = EpollEvent::new(EpollFlags::EPOLLIN | EpollFlags::EPOLLET, LISTENER_TOKEN);
        rinx.epoll.add(&rinx.listener, event).map_err(io_from_nix)?;

        Ok(rinx)
    }

    pub fn run(&mut self) {
        loop {
            self.drain_worker_results();

            let ready = match self.epoll.wait(&mut self.events, self.timeout) {
                Ok(n) => n,
                Err(err) => {
                    eprintln!("epoll wait error: {err}");
                    continue;
                }
            };

            if ready == 0 {
                continue;
            }

            for idx in 0..ready {
                let (token, flags) = {
                    let event = &self.events[idx];
                    (event.data(), event.events())
                };

                if token == LISTENER_TOKEN {
                    self.accept_ready();
                    continue;
                }

                let fd = token as RawFd;
                if flags.intersects(
                    EpollFlags::EPOLLERR | EpollFlags::EPOLLHUP | EpollFlags::EPOLLRDHUP,
                ) {
                    self.drop_connection(fd);
                    continue;
                }

                if flags.contains(EpollFlags::EPOLLIN) {
                    self.on_readable(fd);
                }

                if flags.contains(EpollFlags::EPOLLOUT) {
                    self.on_writable(fd);
                }
            }

            self.drain_worker_results();
        }
    }

    /// 表示接受新的连接
    fn accept_ready(&mut self) {
        loop {
            match self.listener.accept() {
                Ok((socket, addr)) => {
                    if let Err(err) = socket.set_nonblocking(true) {
                        eprintln!("set nonblocking failed for {addr}: {err}");
                        continue;
                    }

                    let fd = socket.as_raw_fd();
                    let event = EpollEvent::new(
                        EpollFlags::EPOLLIN | EpollFlags::EPOLLET | EpollFlags::EPOLLRDHUP,
                        fd as u64,
                    );
                    if let Err(err) = self.epoll.add(&socket, event) {
                        eprintln!("add connection failed for {addr}: {err}");
                        continue;
                    }

                    self.conns.insert(
                        fd,
                        Conn {
                            socket,
                            out: Vec::new(),
                        },
                    );

                    println!("new connection: {addr}");
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => {
                    eprintln!("accept failed: {err}");
                    break;
                }
            }
        }
    }

    /// 表示事件可读，即客户端发来数据，此时我们可以读取。
    fn on_readable(&mut self, fd: RawFd) {
        let mut should_close = false;
        let mut data_chunks = Vec::new();
        let mut buf = [0_u8; 4096];

        if let Some(conn) = self.conns.get_mut(&fd) {
            loop {
                match conn.socket.read(&mut buf) {
                    Ok(0) => {
                        should_close = true;
                        break;
                    }
                    Ok(n) => data_chunks.push(buf[..n].to_vec()),
                    Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                    Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                    Err(err) => {
                        eprintln!("read failed on fd {fd}: {err}");
                        should_close = true;
                        break;
                    }
                }
            }
        }

        if should_close {
            self.drop_connection(fd);
            return;
        }

        for data in data_chunks {
            self.dispatch_work(WorkItem { fd, data });
        }
    }

    /// 事件可写，即告诉我们，缓冲区还有空间，我们可以往里面写东西
    fn on_writable(&mut self, fd: RawFd) {
        let mut should_close = false;
        let mut still_pending = false;

        if let Some(conn) = self.conns.get_mut(&fd) {
            while !conn.out.is_empty() {
                match conn.socket.write(&conn.out) {
                    Ok(0) => {
                        should_close = true;
                        break;
                    }
                    Ok(n) => {
                        conn.out.drain(..n);
                    }
                    Err(err) if err.kind() == ErrorKind::WouldBlock => {
                        // 内核缓冲区满了，我们需要监听 EPOLLOUT 事件
                        still_pending = true;
                        break;
                    }
                    Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                    Err(err) => {
                        eprintln!("write failed on fd {fd}: {err}");
                        should_close = true;
                        break;
                    }
                }
            }

            // 没有需要发送的数据了
            if conn.out.is_empty() {
                still_pending = false;
            }
        }

        if should_close {
            self.drop_connection(fd);
            return;
        }

        self.update_interest(fd, still_pending);
    }

    /// 更新监听 fd 的事件有哪些
    fn update_interest(&mut self, fd: RawFd, wants_write: bool) {
        if let Some(conn) = self.conns.get(&fd) {
            let mut flags = EpollFlags::EPOLLIN | EpollFlags::EPOLLET | EpollFlags::EPOLLRDHUP;
            if wants_write {
                flags |= EpollFlags::EPOLLOUT;
            }
            let mut event = EpollEvent::new(flags, fd as u64);
            if let Err(err) = self.epoll.modify(&conn.socket, &mut event) {
                eprintln!("modify interest failed on fd {fd}: {err}");
            }
        }
    }

    fn drop_connection(&mut self, fd: RawFd) {
        if let Some(conn) = self.conns.remove(&fd) {
            if let Err(err) = self.epoll.delete(&conn.socket) {
                eprintln!("delete fd {fd} failed: {err}");
            }
            println!("deleted conn: {}", fd)
        }
    }


    // 分发 task
    fn dispatch_work(&mut self, task: WorkItem) {
        if self.workers.is_empty() {
            self.enqueue_output(task.fd, task.data);
            return;
        }

        let len = self.workers.len();
        let idx = self.next_worker % len;
        self.next_worker = (idx + 1) % len;

        match self.workers[idx].send(WorkMessage::Task(task)) {
            Ok(_) => {}
            Err(err) => match err.0 {
                WorkMessage::Task(task) => self.enqueue_output(task.fd, task.data),
                WorkMessage::Shutdown => {}
            },
        }
    }

    fn enqueue_output(&mut self, fd: RawFd, mut data: Vec<u8>) {
        if data.is_empty() {
            return;
        }
        if let Some(conn) = self.conns.get_mut(&fd) {
            conn.out.append(&mut data);
            self.update_interest(fd, true);
        }
    }

    fn drain_worker_results(&mut self) {
        loop {
            match self.result_rx.try_recv() {
                Ok(result) => self.enqueue_output(result.fd, result.data),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    eprintln!("worker result channel disconnected");
                    break;
                }
            }
        }
    }
}

impl Drop for RinX {
    fn drop(&mut self) {
        for worker in &self.workers {
            let _ = worker.send(WorkMessage::Shutdown);
        }
    }
}

fn spawn_workers(
    count: usize,
    result_tx: Sender<WorkResult>,
) -> io::Result<Vec<Sender<WorkMessage>>> {
    let mut workers = Vec::with_capacity(count);

    // 启动指定数量的 worker
    for id in 0..count {
        let (task_tx, task_rx) = mpsc::channel();
        let result_tx = result_tx.clone();
        thread::Builder::new()
            .name(format!("rinx-worker-{id}"))
            .spawn(move || worker_loop(id, task_rx, result_tx))
            .map_err(|err| io::Error::new(ErrorKind::Other, err))?;
        workers.push(task_tx);
    }

    Ok(workers)
}

fn worker_loop(id: usize, rx: Receiver<WorkMessage>, tx: Sender<WorkResult>) {
    while let Ok(message) = rx.recv() {
        match message {
            WorkMessage::Task(task) => {
                let data = process_payload(task.data);
                if tx.send(WorkResult { fd: task.fd, data }).is_err() {
                    eprintln!("worker {id} failed to send result");
                    break;
                }
            }
            WorkMessage::Shutdown => break,
        }
    }
}

fn process_payload(data: Vec<u8>) -> Vec<u8> {
    println!("hello, accept: {}", String::from_utf8_lossy(&data));
    let s = format!("hello, you send: {}\n", String::from_utf8_lossy(&data));
    s.into_bytes()
}

fn io_from_nix(err: nix::Error) -> io::Error {
    io::Error::new(ErrorKind::Other, err)
}
