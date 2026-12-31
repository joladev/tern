use std::sync::Arc;

use anyhow::Context;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use jiff::Timestamp;
use reqwest::header::{HOST, REFERER, USER_AGENT};
use tokio::net::UdpSocket;

use types::error_chain;

pub struct Line {
    time: Timestamp,
    status: u16,
    host: String,
    target: String,
    referrer: Option<String>,
    user_agent: Option<String>,
    ip: Option<String>,
}

pub struct Syslog {
    socket: UdpSocket,
    source_id: String,
    structured_data: String,
}

impl Syslog {
    pub async fn connect(
        destination: &str,
        source_id: Option<String>,
        token: Option<String>,
    ) -> anyhow::Result<Syslog> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .await
            .context("unable to bind udp socket")?;
        socket
            .connect(destination)
            .await
            .context("unable to connect to syslog destination")?;
        socket.writable().await.expect("socket not writable");

        let structured_data = token
            .as_deref()
            .map(|token| format!("[{}@32473]", token))
            .unwrap_or_else(|| "-".to_owned());
        let source_id = source_id
            .map(|source_id| source_id.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());

        Ok(Syslog {
            socket,
            source_id,
            structured_data,
        })
    }

    pub fn send(&self, line: Line) {
        let source_id = &self.source_id;
        let structured_data = &self.structured_data;
        let Line {
            time,
            status,
            host,
            target,
            ip,
            referrer,
            user_agent,
        } = line;
        let milliseconds = line.time.as_millisecond();
        let referrer = referrer
            .map(|referrer| referrer.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());
        let user_agent = user_agent
            .map(|user_agent| user_agent.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());
        let url = format!("https://{}{}", host, target).replace('|', "%7C");
        let ip = ip
            .map(|ip| ip.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());
        let line = format!(
            "<134>1 {time:.3} tern {source_id} - HTTP {structured_data} -|{status}|{milliseconds}|0|{source_id}|{ip}|{referrer}|{url}|-|{user_agent}|-|-"
        );
        let bytes = String::as_bytes(&line);
        match self.socket.try_send(bytes) {
            Ok(_) => {}
            Err(err) => {
                tracing::debug!(error = %error_chain(&err), "syslog send failed");
            }
        }
    }

    pub async fn log_request(
        State(syslog): State<Option<Arc<Syslog>>>,
        request: Request,
        next: Next,
    ) -> Response {
        if let Some(syslog) = syslog {
            let headers = request.headers();
            let host = headers
                .get(HOST)
                .and_then(|host| host.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let referrer = headers
                .get(REFERER)
                .and_then(|referrer| referrer.to_str().ok().map(str::to_owned));
            let user_agent = headers
                .get(USER_AGENT)
                .and_then(|user_agent| user_agent.to_str().ok().map(str::to_owned));
            let target = request
                .uri()
                .path_and_query()
                .map(|target| target.as_str().to_owned())
                .unwrap_or("/".to_owned());
            let ip = headers.get("x-forwarded-for").and_then(|forwarded| {
                forwarded.to_str().ok().and_then(|forwarded| {
                    forwarded.split(",").next().map(|ip| ip.trim().to_owned())
                })
            });

            let response = next.run(request).await;
            let status = response.status().as_u16();
            let time = Timestamp::now();

            syslog.send(Line {
                time,
                status,
                host,
                target,
                referrer,
                user_agent,
                ip,
            });

            response
        } else {
            next.run(request).await
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[tokio::test]
    async fn sends_valid_sylog_line() {
        let receiver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = receiver.local_addr().unwrap();
        let syslog = Syslog::connect(
            &addr.to_string(),
            Some("9".to_owned()),
            Some("secret".to_owned()),
        )
        .await
        .unwrap();
        let now: Timestamp = "2026-12-30T12:00:00.000Z".parse().unwrap();
        syslog.send(Line {
            time: now,
            status: 200,
            host: "typeahead.test".to_owned(),
            target: "/xrpc/app.bsky.actor.searchActorsTypeahead?q=jola&limit=10".to_owned(),
            referrer: None,
            user_agent: Some("curl/8.7.1".to_owned()),
            ip: Some("203.0.113.7".to_owned()),
        });

        let expected_line = "<134>1 2026-12-30T12:00:00.000Z tern 9 - HTTP [secret@32473] -|200|1798632000000|0|9|203.0.113.7|-|https://typeahead.test/xrpc/app.bsky.actor.searchActorsTypeahead?q=jola&limit=10|-|curl/8.7.1|-|-";

        let mut buffer = vec![0; 2048];
        let length = receiver.recv(&mut buffer).await.unwrap();
        let received_line = std::str::from_utf8(&buffer[..length]).unwrap();

        assert_eq!(expected_line, received_line);

        let syslog = Syslog::connect(&addr.to_string(), Some("9".to_owned()), None)
            .await
            .unwrap();
        syslog.send(Line {
            time: now,
            status: 200,
            host: "typeahead.test".to_owned(),
            target: "/xrpc/app.bsky.actor.searchActorsTypeahead?q=jo|la&limit=10".to_owned(),
            referrer: None,
            user_agent: None,
            ip: Some("203.0.113.7".to_owned()),
        });

        let expected_line = "<134>1 2026-12-30T12:00:00.000Z tern 9 - HTTP - -|200|1798632000000|0|9|203.0.113.7|-|https://typeahead.test/xrpc/app.bsky.actor.searchActorsTypeahead?q=jo%7Cla&limit=10|-|-|-|-";

        let mut buffer = vec![0; 2048];
        let length = receiver.recv(&mut buffer).await.unwrap();
        let received_line = std::str::from_utf8(&buffer[..length]).unwrap();

        assert_eq!(expected_line, received_line);
    }
}
