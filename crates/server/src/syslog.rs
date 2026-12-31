use std::sync::Arc;

use anyhow::Context;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use jiff::Timestamp;
use reqwest::header::{HOST, REFERER, USER_AGENT};
use tokio::net::UdpSocket;

use types::error_chain;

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

    pub fn send(
        &self,
        time: Timestamp,
        status: u16,
        host: String,
        target: String,
        referrer: Option<String>,
        user_agent: Option<String>,
    ) {
        let source_id = &self.source_id;
        let structured_data = &self.structured_data;
        let milliseconds = time.as_millisecond();
        let referrer = referrer
            .map(|referrer| referrer.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());
        let user_agent = user_agent
            .map(|user_agent| user_agent.replace('|', "%7C"))
            .unwrap_or_else(|| "-".to_owned());
        let url = format!("https://{host}{target}").replace('|', "%7C");

        let line = format!(
            "<134>1 {time:.3} tern {source_id} - HTTP {structured_data} -|{status}|{milliseconds}|0|{source_id}|-|{referrer}|{url}|-|{user_agent}|-|-"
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
                .and_then(|user_agent| user_agent.to_str().ok().map(str::to_owned))
                .to_owned();
            let target = request
                .uri()
                .path_and_query()
                .map(|target| target.as_str().to_owned())
                .unwrap_or("/".to_owned());

            let response = next.run(request).await;
            let status = response.status().as_u16();
            let now = Timestamp::now();

            syslog.send(now, status, host, target, referrer, user_agent);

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
        syslog.send(
            now,
            200,
            "typeahead.test".to_owned(),
            "/xrpc/app.bsky.actor.searchActorsTypeahead?q=jola&limit=10".to_owned(),
            None,
            Some("curl/8.7.1".to_owned()),
        );

        let expected_line = "<134>1 2026-12-30T12:00:00.000Z tern 9 - HTTP [secret@32473] -|200|1798632000000|0|9|-|-|https://typeahead.test/xrpc/app.bsky.actor.searchActorsTypeahead?q=jola&limit=10|-|curl/8.7.1|-|-";

        let mut buffer = vec![0; 2048];
        let length = receiver.recv(&mut buffer).await.unwrap();
        let received_line = std::str::from_utf8(&buffer[..length]).unwrap();

        assert_eq!(expected_line, received_line);

        let syslog = Syslog::connect(&addr.to_string(), Some("9".to_owned()), None)
            .await
            .unwrap();
        syslog.send(
            now,
            200,
            "typeahead.test".to_owned(),
            "/xrpc/app.bsky.actor.searchActorsTypeahead?q=jo|la&limit=10".to_owned(),
            None,
            None,
        );

        let expected_line = "<134>1 2026-12-30T12:00:00.000Z tern 9 - HTTP - -|200|1798632000000|0|9|-|-|https://typeahead.test/xrpc/app.bsky.actor.searchActorsTypeahead?q=jo%7Cla&limit=10|-|-|-|-";

        let mut buffer = vec![0; 2048];
        let length = receiver.recv(&mut buffer).await.unwrap();
        let received_line = std::str::from_utf8(&buffer[..length]).unwrap();

        assert_eq!(expected_line, received_line);
    }
}
