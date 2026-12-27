use crate::handlers::handle_request;
use crate::metadata::LogStore;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

pub fn serve(addr: &str, store: Arc<LogStore>) -> io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    serve_listener(listener, store)
}

pub fn serve_listener(listener: TcpListener, store: Arc<LogStore>) -> io::Result<()> {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let store = Arc::clone(&store);
                thread::spawn(move || {
                    let _ = handle_connection(stream, &store);
                });
            }
            Err(e) => {
                eprintln!("accept error: {}", e);
            }
        }
    }
    Ok(())
}

pub fn handle_connection(mut stream: TcpStream, store: &LogStore) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let mut size_buf = [0u8; 4];

    loop {
        match stream.read_exact(&mut size_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }

        let msg_size = i32::from_be_bytes(size_buf);
        if msg_size <= 0 || msg_size > 64 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid message size: {}", msg_size),
            ));
        }

        let mut payload = vec![0u8; msg_size as usize];
        stream.read_exact(&mut payload)?;

        let response = handle_request(&payload, store)?;
        let resp_len = (response.len() as i32).to_be_bytes();
        stream.write_all(&resp_len)?;
        stream.write_all(&response)?;
        stream.flush()?;
    }
}
