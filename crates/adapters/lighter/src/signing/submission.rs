use super::{invalid, now, protocol, Error, Network, SignedTransaction, SubmissionRecord};
use crate::{
    stream::{connect, Socket},
    transport,
};
use df_lighter_core::live::{self, Frame};
use exchange_port::WriteError;
use futures::{SinkExt, StreamExt};
use secrecy::ExposeSecret;
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const DEADLINE: Duration = Duration::from_secs(10);

/// Sequencer response only. Check the account feed for executions.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum Submission {
    Acknowledged,
    Rejected { code: i64 },
}

impl SignedTransaction {
    pub fn record(&self) -> &SubmissionRecord {
        &self.record
    }

    /// Consume this transaction in one testnet attempt. The caller must durably
    /// reserve the account/key/nonce and client index before returning Ok.
    /// On cancellation or ambiguity reconcile the reservation before trading.
    pub async fn submit(
        self,
        reserve: impl FnOnce(&SubmissionRecord) -> Result<(), Error>,
    ) -> Result<Submission, WriteError> {
        self.submit_to(
            &format!("wss://{}/stream", Network::Testnet.host()),
            reserve,
        )
        .await
    }

    fn check_expiry(&self) -> Result<(), Error> {
        if now()? >= self.record.expires_at_ms {
            return Err(invalid("Lighter transaction expired before submission"));
        }
        Ok(())
    }

    pub(crate) async fn submit_to(
        self,
        url: &str,
        reserve: impl FnOnce(&SubmissionRecord) -> Result<(), Error>,
    ) -> Result<Submission, WriteError> {
        self.check_expiry().map_err(WriteError::Refused)?;
        let id = match self.record.operation {
            super::Operation::Cancel { order_id } => order_id,
            super::Operation::CancelMarket { .. } => self.record.nonce,
            _ => self.record.client_index,
        }
        .to_string();
        let request = live::send_tx(&id, self.tx_type, self.tx_info.expose_secret())
            .map_err(|_| WriteError::Refused(protocol("invalid signed Lighter transaction")))?;
        let mut socket = timeout(DEADLINE, async {
            let mut socket = connect(url).await?;
            match read(&mut socket).await? {
                Frame::Connected { .. } => Ok(socket),
                _ => Err(protocol("missing Lighter connected frame")),
            }
        })
        .await
        .map_err(|_| transport("Lighter handshake timeout"))
        .and_then(|connected| connected)
        .map_err(WriteError::Refused)?;
        self.check_expiry()
            .and_then(|()| reserve(&self.record))
            .and_then(|()| self.check_expiry())
            .map_err(WriteError::Refused)?;
        // A failed write may have reached the venue. Never reconnect here.
        let response = timeout(DEADLINE, async {
            socket
                .send(Message::Text(request.into()))
                .await
                .map_err(|_| transport("Lighter write failed"))?;
            read(&mut socket).await
        })
        .await;
        match response {
            Ok(Ok(Frame::Sent { id: reply, sent }))
                if reply == id && sent.tx_hash == self.record.hash =>
            {
                Ok(Submission::Acknowledged)
            }
            Ok(Ok(Frame::Error(error)))
                if error.id.as_deref() == Some(id.as_str()) && is_refusal(error.code) =>
            {
                Ok(Submission::Rejected { code: error.code })
            }
            _ => Err(WriteError::unknown(
                "Lighter submission uncertain, reconcile before trading",
            )),
        }
    }
}

/// Whether a coded error reply settles the transaction as refused.
///
/// After an internal server error the sequencer may still have accepted it.
/// An exhausted rate limit drops it without using its nonce, so the reservation
/// stays pending until recovery proves that and releases the nonce.
fn is_refusal(code: i64) -> bool {
    const TOO_MANY_REQUESTS: i64 = 23_000;
    const INTERNAL: i64 = 29_500;
    code > 0
        && !matches!(code, 200 | 429 | TOO_MANY_REQUESTS | INTERNAL)
        && !(500..600).contains(&code)
}

async fn read(socket: &mut Socket) -> Result<Frame, Error> {
    while let Some(message) = socket.next().await {
        match message {
            Ok(Message::Text(text)) => {
                match live::decode(&text).map_err(|_| protocol("invalid Lighter reply"))? {
                    Frame::Ping => socket
                        .send(Message::Text(live::PONG.into()))
                        .await
                        .map_err(|_| transport("Lighter pong failed"))?,
                    Frame::Pong => continue,
                    frame => return Ok(frame),
                }
            }
            Ok(Message::Ping(_) | Message::Pong(_)) => continue,
            _ => break,
        }
    }
    Err(transport("Lighter submission socket closed"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use serde_json::Value;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    fn fixture() -> SignedTransaction {
        SignedTransaction {
            tx_type: 14,
            record: SubmissionRecord {
                operation: crate::signing::Operation::Ioc,
                is_sell: false,
                quantity: domain::Decimal::ONE,
                reduce_only: false,
                account: 1,
                api_key_index: 3,
                market_id: 0,
                client_index: 42,
                expires_at_ms: now().unwrap() + 60_000,
                nonce: 7,
                hash: "abc".into(),
            },
            tx_info: secrecy::SecretString::new(r#"{"Nonce":7}"#.into()),
        }
    }

    async fn attempt(reply: Option<&str>, allow: bool) -> Result<Submission, WriteError> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/stream", listener.local_addr().unwrap());
        let server = async {
            let mut socket = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            socket
                .send(Message::text(r#"{"type":"connected"}"#))
                .await
                .unwrap();
            let request = socket.next().await;
            if !allow {
                assert!(!matches!(
                    request,
                    Some(Ok(Message::Text(_) | Message::Binary(_)))
                ));
                return;
            }
            let request: Value =
                serde_json::from_str(request.unwrap().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(
                request,
                serde_json::json!({"type":"jsonapi/sendtx","data":{
                    "id":"42","tx_type":14,"tx_info":{"Nonce":7}
                }})
            );
            socket
                .send(Message::text(r#"{"type":"ping"}"#))
                .await
                .unwrap();
            assert_eq!(
                socket.next().await.unwrap().unwrap().to_text().unwrap(),
                live::PONG
            );
            if let Some(text) = reply {
                socket.send(Message::text(text.to_owned())).await.unwrap();
            }
        };
        let mut reserved = false;
        let client = fixture().submit_to(&url, |record| {
            assert_eq!(record.nonce, 7);
            reserved = true;
            if allow {
                Ok(())
            } else {
                Err(invalid("duplicate reservation"))
            }
        });
        let (result, ()) = tokio::join!(client, server);
        assert!(reserved);
        result
    }

    #[tokio::test]
    async fn correlates_ack_and_coded_refusal() {
        assert_eq!(
            attempt(Some(r#"{"id":"42","code":200,"tx_hash":"abc"}"#), true)
                .await
                .unwrap(),
            Submission::Acknowledged
        );
        assert_eq!(
            attempt(
                Some(r#"{"id":"42","error":{"code":20001,"message":"private"}}"#),
                true
            )
            .await
            .unwrap(),
            Submission::Rejected { code: 20001 }
        );
    }

    #[tokio::test]
    async fn lost_or_uncorrelated_reply_is_ambiguous() {
        for reply in [
            None,
            Some("bad"),
            Some(r#"{"id":"43","tx_hash":"abc"}"#),
            Some(r#"{"id":"42","tx_hash":"other"}"#),
            Some(r#"{"error":{"code":20001,"message":"private"}}"#),
            Some(r#"{"id":"42","error":{"code":29500,"message":"private"}}"#),
            Some(r#"{"id":"42","error":{"code":503,"message":"private"}}"#),
            Some(r#"{"id":"42","error":{"code":23000,"message":"private"}}"#),
        ] {
            assert!(matches!(
                attempt(reply, true).await,
                Err(WriteError::Unknown(_))
            ));
        }
    }

    #[tokio::test]
    async fn failed_reservation_or_expiry_prevents_submission() {
        assert!(matches!(
            attempt(None, false).await,
            Err(WriteError::Refused(_))
        ));
        let mut expired = fixture();
        expired.record.expires_at_ms = 0;
        assert!(expired
            .submit_to("invalid", |_| panic!("unexpected reservation"))
            .await
            .is_err());
    }
}
