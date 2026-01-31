use std::collections::HashMap;
use std::fmt::Display;

use std::io::{Read, Write};
use std::net::{IpAddr, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, SystemTime};
use std::{net::TcpListener, result};
type Result<T> = result::Result<T, ()>;
const SAFE_MODE: bool = false;
const BAN_LIMIT: Duration = Duration::from_secs(10 * 60);
struct Sensitive<T>(T);
// impl<T> Sensitive<T> {
//     fn new(inner: T) -> Self {

//     }
// }
impl<T: Display> Display for Sensitive<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(inner) = self;
        if SAFE_MODE {
            writeln!(f, "[REDACTED]")?;
        } else {
            writeln!(f, "{inner}")?;
        }
        Ok(())
    }
}
enum Message {
    ClientConnected {
        author: Arc<TcpStream>,
    },
    ClientDisconnected {
        author: Arc<TcpStream>,
    },
    NewMessage {
        bytes: Vec<u8>,
        author: Arc<TcpStream>,
    },
}
struct Client {
    conn: Arc<TcpStream>,
    last_message: SystemTime,
    strike_count: usize,
}

fn server(messages: Receiver<Message>) -> Result<()> {
    let mut clients = HashMap::new();
    let mut banned_mfs = HashMap::<IpAddr, SystemTime>::new();
    
    loop {
        let msg = messages.recv().expect("The server receiver is not hung up");

        match msg {
            Message::ClientConnected { author } => {
                let author_addr = author
                    .peer_addr()
                    .expect("TODO: cache the peer addr of the conn");
                let banned_at = banned_mfs.remove(&author_addr.ip());
                let now = SystemTime::now();

                banned_at.and_then(|banned_at| {
                    let duration = now.duration_since(banned_at).expect("TODO: don't crash if clock went back");
                    if duration >= BAN_LIMIT {
                        None
                    } else {
                        Some(banned_at)
                    }
                });
                if let Some(banned_at) = banned_at {
                    
                }
                clients.insert(
                    author_addr.clone(),
                    Client {
                        conn: author.clone(),
                        last_message: now,
                        strike_count: 0
                    },
                );
            }
            Message::ClientDisconnected { author } => {
                let addr = author
                    .peer_addr()
                    .expect("TODO: cache the peer addr of the conn");
                clients.remove(&addr);
            }
            Message::NewMessage { bytes, author } => {
                let author_addr = author
                    .peer_addr()
                    .expect("TODO: cache the peer addr of the conn");

                for (addr, client) in clients.iter() {
                    if *addr != author_addr {
                        let _ = client.conn.as_ref().write(&bytes);
                    }
                }
            }
        }
    }
}
fn client(stream: Arc<TcpStream>, messages: Sender<Message>) -> Result<()> {
    messages
        .send(Message::ClientConnected {
            author: stream.clone(),
        })
        .map_err(|err| {
            eprintln!("Error: could not send message to the server thread: {err}");
        })?;
    // let _ = writeln!(stream, "Hello my friend").map_err(|err|{
    //     eprintln!("Error: could not write message to user: {err}");
    // })?;
    let mut buffer = Vec::new();
    buffer.resize(64, 0);
    loop {
        let n = stream.as_ref().read(&mut buffer).map_err(|err| {
            eprintln!("Error: could not read message from client: {err}");
            messages
                .send(Message::ClientDisconnected {
                    author: stream.clone(),
                })
                .ok();
        })?;
        messages
            .send(Message::NewMessage {
                author: stream.clone(),
                bytes: buffer[0..n].to_vec(),
            })
            .map_err(|err| {
                eprintln!("ERROR: could not send message to the server thread: {err}")
            })?;
    }
}
fn main() -> Result<()> {
    let address = "127.0.0.1:6969";
    let listener = TcpListener::bind(address).map_err(|err| {
        eprintln!("Error: couldn't bind to {address} : {}", Sensitive(err));
    })?;
    println!("Info: Listening to server: {address}");
    let (message_sender, message_receiver) = mpsc::channel();

    thread::spawn(|| server(message_receiver));
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let stream = Arc::new(stream);
                let message_sender = message_sender.clone();
                thread::spawn(|| {
                    client(stream, message_sender).ok();
                });
            }
            Err(err) => {
                eprintln!("Error: Couldn't accept connection:{err}");
            }
        }
    }
    Ok(())
}
