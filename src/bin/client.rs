use std::{
    env,
    io::{self, BufRead, Read, Write},
    net::TcpStream,
    thread,
    time::Duration,
};

fn main() -> anyhow::Result<()> {
    let addr = env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8081".to_string());

    let mut stream = TcpStream::connect(&addr)?;
    stream.set_nodelay(true)?;

    println!("connected to {addr}");

    let mut reader_stream = stream.try_clone()?;
    // 启动线程去读取信息
    let reader_handle = thread::spawn(move || reader_loop(&mut reader_stream));

    let stdin = io::stdin();
    // 读取终端输入，写入到连接中
    for line in stdin.lock().lines() {
        let mut line = line?;
        line.push('\n');
        stream.write_all(line.as_bytes())?;
    }

    drop(stream);
    let _ = reader_handle.join();
    Ok(())
}

fn reader_loop(stream: &mut TcpStream) {
    let mut buf = [0_u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                println!("connection closed by remote");
                break;
            }
            Ok(n) => {
                let text = String::from_utf8_lossy(&buf[..n]);
                print!("{text}");
                let _ = io::stdout().flush();
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                eprintln!("read error: {err}");
                break;
            }
        }
    }
}
