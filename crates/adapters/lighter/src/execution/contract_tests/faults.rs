//! Shared write-fault suite over the real submission socket.
use super::*;
use exchange_port::contract_tests::ExecutionContractConfig;
use exchange_port::{run_write_fault_tests, FaultVenue, WriteFault};

/// The sequencer behind the submission socket.
#[derive(Default)]
struct Sequencer {
    fault: Option<WriteFault>,
    /// The transaction announced by the client just before its write.
    reserved: Option<SubmissionRecord>,
    received: usize,
}

impl Sequencer {
    /// Handle one transaction and return the reply, or `None` to hang up.
    fn handle(&mut self, state: &mut FakeState, id: &Value) -> Option<Value> {
        self.received += 1;
        let record = self.reserved.take().unwrap();
        let error = |code: u32| Some(json!({"id": id, "error": {"code": code, "message": "x"}}));
        match self.fault {
            Some(WriteFault::Refusal) => {
                state.next_nonce = record.nonce + 1;
                error(21_739)
            }
            Some(WriteFault::RateLimit) => error(23_000),
            fault => {
                state.apply(&record).unwrap();
                match fault {
                    Some(WriteFault::ServerError) => error(29_500),
                    Some(WriteFault::LostReply) => None,
                    _ => Some(json!({"id": id, "code": 200, "tx_hash": record.hash})),
                }
            }
        }
    }
}

type Shared<T> = Arc<Mutex<T>>;

async fn serve_submissions(
    listener: TcpListener,
    sequencer: Shared<Sequencer>,
    state: Shared<FakeState>,
) {
    while let Ok((tcp, _)) = listener.accept().await {
        if state.lock().unwrap().offline {
            continue;
        }
        let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
        socket
            .send(Message::text(r#"{"type":"connected"}"#))
            .await
            .unwrap();
        let Some(Ok(Message::Text(text))) = socket.next().await else {
            continue;
        };
        let request: Value = serde_json::from_str(&text).unwrap();
        let reply = sequencer
            .lock()
            .unwrap()
            .handle(&mut state.lock().unwrap(), &request["data"]["id"]);
        if let Some(reply) = reply {
            socket.send(Message::text(reply.to_string())).await.unwrap();
        }
    }
}

/// Reserves before the write and keeps unknown outcomes pending, like the
/// durable journal of the bot.
struct SocketJournal {
    url: String,
    sequencer: Shared<Sequencer>,
    pending: Option<SubmissionRecord>,
}

#[async_trait]
impl SubmissionJournal for SocketJournal {
    fn pending(&self) -> Option<&SubmissionRecord> {
        self.pending.as_ref()
    }

    async fn submit(&mut self, tx: SignedTransaction) -> Result<Submission, WriteError> {
        let Self {
            url,
            sequencer,
            pending,
        } = self;
        let reply = tx
            .submit_to(url, |record| {
                *pending = Some(record.clone());
                sequencer.lock().unwrap().reserved = Some(record.clone());
                Ok(())
            })
            .await?;
        if matches!(reply, Submission::Rejected { .. }) {
            self.pending = None;
        }
        Ok(reply)
    }

    fn reconcile(&mut self, view: &AccountView) -> Result<bool, Error> {
        let Some(record) = self.pending.as_ref() else {
            return Ok(false);
        };
        let settled = if matches!(record.operation, Operation::Ioc) {
            record.reconcile(view)?.is_some()
        } else {
            record.management_outcome(view)?.is_some()
        };
        if settled {
            self.pending = None;
        }
        Ok(settled)
    }

    fn release_unexecuted(&mut self, _: &AccountView, next_nonce: u64) -> Result<bool, Error> {
        Ok(self
            .pending
            .take_if(|record| record.nonce == next_nonce)
            .is_some())
    }
}

struct Venue {
    client: TestnetExecution,
    sequencer: Shared<Sequencer>,
    state: Shared<FakeState>,
}

#[async_trait]
impl FaultVenue for Venue {
    fn client(&self) -> &dyn ExecutionClient {
        &self.client
    }

    fn symbol(&self) -> Symbol {
        self.client.market.pair.symbol.clone()
    }

    fn client_order_id(&self, sequence: u32) -> ClientOrderId {
        ClientOrderId::new((100 + sequence).to_string())
    }

    async fn inject(&self, fault: Option<WriteFault>) {
        self.sequencer.lock().unwrap().fault = fault;
        self.state.lock().unwrap().offline = fault == Some(WriteFault::Outage);
    }

    async fn received(&self) -> usize {
        self.sequencer.lock().unwrap().received
    }

    async fn reconcile(&self) -> Result<(), String> {
        self.client
            .recover()
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

#[tokio::test]
async fn write_faults_are_never_reported_as_refusals_or_resent() {
    let state = Arc::new(Mutex::new(FakeState::new()));
    let (rest, stream) = fake_venue(state.clone()).await;
    let sequencer = Shared::<Sequencer>::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream", listener.local_addr().unwrap());
    tokio::spawn(serve_submissions(
        listener,
        sequencer.clone(),
        state.clone(),
    ));
    let journal = SocketJournal {
        url,
        sequencer: sequencer.clone(),
        pending: None,
    };
    let venue = Venue {
        client: contract_client(Box::new(journal), rest, stream),
        sequencer,
        state,
    };
    let config = ExecutionContractConfig {
        quote: contract_quote(),
        quantity: Decimal::new(1, 2),
        ..Default::default()
    };
    run_write_fault_tests(&venue, &config).await.unwrap();
}
