use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use types::{Change, error_chain};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const PING_INTERVAL: Duration = Duration::from_secs(5);
const MAX_PINGS: u32 = 3;
const SUBSCRIBE_PATH: &str = "/xrpc/town.cove.actor.subscribeChanges";
const MIN_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(300);
const BATCH_SIZE: usize = 200;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the frame is too short")]
    TooShort,
    #[error("the change can't be decoded")]
    Decode(#[source] store::Error),
    #[error("the url is invalid")]
    Url(#[source] tungstenite::Error),
    #[error("the replication reader stopped unexpectedly")]
    Stopped,
}

pub struct Subscription {
    queue: mpsc::Receiver<Result<(u64, Change), Error>>,
}

impl Subscription {
    pub async fn next(&mut self) -> Result<Vec<(u64, Change)>, Error> {
        let mut buffer = Vec::with_capacity(BATCH_SIZE);
        let count = self.queue.recv_many(&mut buffer, BATCH_SIZE).await;
        if count == 0 {
            return Err(Error::Stopped);
        }
        buffer.into_iter().collect()
    }

    pub fn queue_depth(&self) -> usize {
        self.queue.len()
    }
}

fn decode_frame(frame: &[u8]) -> Result<(u64, Change), Error> {
    let (first, rest) = frame.split_first_chunk::<8>().ok_or(Error::TooShort)?;
    let position = u64::from_be_bytes(*first);
    let change = store::codec::decode(rest).map_err(Error::Decode)?;
    Ok((position, change))
}

pub fn subscribe(base_url: String, cursor: u64, queue_size: usize) -> Subscription {
    spawn(Connection::new(base_url, cursor), queue_size)
}

fn spawn(mut connection: Connection, queue_size: usize) -> Subscription {
    let (sender, queue) = mpsc::channel(queue_size);
    tokio::spawn(async move {
        loop {
            let result = tokio::select! {
                () = sender.closed() => return,
                result = connection.next() => result,
            };
            let failed = result.is_err();
            if sender.send(result).await.is_err() || failed {
                return;
            }
        }
    });
    Subscription { queue }
}

struct Connection {
    base_url: String,
    cursor: u64,
    socket: Option<Socket>,
    ping_interval: Duration,
}

impl Connection {
    fn new(base_url: String, cursor: u64) -> Connection {
        Connection {
            base_url,
            cursor,
            socket: None,
            ping_interval: PING_INTERVAL,
        }
    }

    async fn next(&mut self) -> Result<(u64, Change), Error> {
        let mut retry_delay = Duration::ZERO;

        loop {
            if let Some((position, change)) = self.read_event().await? {
                if self.cursor > 0 && self.cursor + 1 != position {
                    tracing::warn!(
                        "Replication fell behind, previous cursor: {}, next cursor: {position}",
                        self.cursor
                    );
                }

                self.cursor = position;
                return Ok((position, change));
            }
            retry_delay = (retry_delay * 2).clamp(MIN_RETRY_DELAY, MAX_RETRY_DELAY);
            tokio::time::sleep(retry_delay).await;
        }
    }

    async fn read_event(&mut self) -> Result<Option<(u64, Change)>, Error> {
        let socket = match &mut self.socket {
            Some(socket) => socket,
            None => match self.connect().await? {
                Some(socket) => self.socket.insert(socket),
                None => return Ok(None),
            },
        };

        let mut pings_sent = 0;

        loop {
            let message = match timeout(self.ping_interval, socket.next()).await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(_) if pings_sent == MAX_PINGS => {
                    tracing::warn!("Replication went quiet, reconnecting");
                    break;
                }
                Err(_) => {
                    pings_sent += 1;
                    if socket
                        .send(Message::Ping(Default::default()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
            };
            pings_sent = 0;
            let bytes = match message {
                Ok(Message::Binary(bytes)) => bytes,
                Ok(_) => continue,
                Err(err) => {
                    tracing::warn!(error = %err, "Replication read failed");
                    break;
                }
            };
            match decode_frame(&bytes) {
                Ok(decoded) => return Ok(Some(decoded)),
                Err(err) => {
                    tracing::warn!(error = %error_chain(&err), "skipping replication frame");
                }
            }
        }

        self.socket = None;
        Ok(None)
    }

    async fn connect(&mut self) -> Result<Option<Socket>, Error> {
        let cursor = self.cursor;
        let url = format!("{}{SUBSCRIBE_PATH}?cursor={cursor}", self.base_url);

        let request = url.into_client_request().map_err(Error::Url)?;

        match tokio_tungstenite::connect_async(request).await {
            Ok((socket, _)) => {
                tracing::info!(cursor = ?self.cursor, "connected to replication");
                Ok(Some(socket))
            }
            Err(err) => {
                tracing::warn!(error = %err, "replication connection failed");
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures_util::SinkExt;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_hdr_async;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    use types::{ChangeKind, JobKey};

    use super::*;

    const SHORT_TIMEOUT: Duration = Duration::from_millis(50);

    fn change() -> Change {
        Change {
            key: JobKey([0; 9]),
            did: "did:plc:aliceaaaaaaaaaaaaaaaaaaa".parse().unwrap(),
            kind: ChangeKind::Labels(Vec::new()),
        }
    }

    fn frame(position: u64, change: &Change) -> Vec<u8> {
        let encoded = store::codec::encode(change).expect("change can be encoded");
        let mut frame = position.to_be_bytes().to_vec();
        frame.extend_from_slice(&encoded);
        frame
    }

    async fn listen() -> (TcpListener, String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        (listener, url, Arc::new(Mutex::new(Vec::new())))
    }

    async fn accept(
        listener: &TcpListener,
        urls: &Mutex<Vec<String>>,
    ) -> WebSocketStream<TcpStream> {
        let (stream, _) = listener.accept().await.unwrap();
        accept_hdr_async(stream, |request: &Request, response: Response| {
            urls.lock().unwrap().push(request.uri().to_string());
            Ok(response)
        })
        .await
        .unwrap()
    }

    fn subscribe_quickly(url: String, cursor: u64) -> Subscription {
        let mut connection = Connection::new(url, cursor);
        connection.ping_interval = SHORT_TIMEOUT;
        spawn(connection, 1)
    }

    #[test]
    fn decodes_a_valid_frame() {
        let expected_change = change();
        let expected_position = 1u64;
        let frame = frame(expected_position, &expected_change);

        let (position, change) = decode_frame(&frame).expect("frame can be decoded");
        assert_eq!(position, expected_position);
        assert_eq!(change, expected_change);
    }

    #[tokio::test]
    async fn accepts_connection_and_sends_frame() {
        let (listener, url, urls) = listen().await;
        let server_urls = Arc::clone(&urls);
        let change = change();
        let message = Message::binary(frame(1u64, &change));
        let server = tokio::spawn(async move {
            let mut first = accept(&listener, &server_urls).await;
            first.send(message).await.unwrap();
            first
        });

        let mut subscription = subscribe_quickly(url, 0);

        assert_eq!(subscription.next().await.unwrap(), vec![(1u64, change)]);
        let _sockets = server.await.unwrap();
    }

    #[tokio::test]
    async fn reconnecting_after_quiet_socket() {
        let (listener, url, urls) = listen().await;
        let server_urls = Arc::clone(&urls);
        let server = tokio::spawn(async move {
            let mut first = accept(&listener, &server_urls).await;
            first
                .send(Message::binary(frame(5, &change())))
                .await
                .unwrap();
            let mut second = accept(&listener, &server_urls).await;
            second
                .send(Message::binary(frame(6, &change())))
                .await
                .unwrap();
            (first, second)
        });

        let mut subscription = subscribe_quickly(url, 4);

        assert_eq!(subscription.next().await.unwrap(), vec![(5, change())]);
        assert_eq!(subscription.next().await.unwrap(), vec![(6, change())]);
        let _sockets = server.await.unwrap();
        let urls = urls.lock().unwrap();
        assert!(urls[0].ends_with("?cursor=4"), "{}", urls[0]);
        assert!(urls[1].ends_with("?cursor=5"), "{}", urls[1]);
    }
}
