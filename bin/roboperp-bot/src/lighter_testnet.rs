//! Testnet-only submission and recovery. No bot mode enables live execution.
use domain::{model::OrderSide, Decimal};
use exchange_port::ExchangeError as Error;
use journal::submission_log::SubmissionLog;
use lighter::{
    account::{AccountView, Coverage, Status},
    signing::{SignedIoc, Submission, SubmissionRecord},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io, path::Path};

#[derive(Serialize, Deserialize)]
enum Event {
    Reserved(SubmissionRecord),
    Acknowledged {
        hash: String,
    },
    Rejected {
        hash: String,
        code: i64,
    },
    Settled {
        hash: String,
        order_id: u64,
        filled: Decimal,
        trade_ids: Vec<u64>,
    },
}

#[derive(Default)]
struct State {
    nonces: BTreeSet<(u64, u8, u64)>,
    clients: BTreeSet<(u64, u64)>,
    pending: Option<SubmissionRecord>,
    acknowledged: bool,
}

impl State {
    fn apply(&mut self, event: Event) -> io::Result<()> {
        let conflict = || io::Error::other("conflicting Lighter submission record");
        match event {
            Event::Reserved(record) => {
                let nonce = (record.account, record.api_key_index, record.nonce);
                let client = (record.account, record.client_index);
                if self.pending.is_some()
                    || self.nonces.contains(&nonce)
                    || self.clients.contains(&client)
                {
                    return Err(conflict());
                }
                self.nonces.insert(nonce);
                self.clients.insert(client);
                self.pending = Some(record);
                self.acknowledged = false;
            }
            other => {
                let pending = self.pending.as_ref().ok_or_else(conflict)?;
                match other {
                    Event::Acknowledged { hash } if hash == pending.hash && !self.acknowledged => {
                        self.acknowledged = true
                    }
                    Event::Rejected { hash, .. } if hash == pending.hash && !self.acknowledged => {
                        self.pending = None
                    }
                    Event::Settled { hash, filled, .. }
                        if hash == pending.hash
                            && filled >= Decimal::ZERO
                            && filled <= pending.quantity =>
                    {
                        self.pending = None
                    }
                    _ => return Err(conflict()),
                }
            }
        }
        Ok(())
    }
}

/// One exclusive log per testnet account, shared by every API key.
/// An unresolved attempt blocks further submissions even across restarts.
pub struct TestnetJournal {
    log: SubmissionLog,
    state: State,
    failed: bool,
}

fn uncertain() -> Error {
    Error::Ambiguous {
        message: "Lighter submission journal requires reconciliation".into(),
    }
}

impl TestnetJournal {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut state = State::default();
        let log = SubmissionLog::open(path, |line| {
            state.apply(
                serde_json::from_slice(line)
                    .map_err(|_| io::Error::other("invalid Lighter journal"))?,
            )
        })?;
        Ok(Self {
            log,
            state,
            failed: false,
        })
    }

    pub fn pending(&self) -> Option<&SubmissionRecord> {
        self.state.pending.as_ref()
    }

    fn record(&mut self, event: Event) -> Result<(), Error> {
        if self.failed {
            return Err(uncertain());
        }
        let line = serde_json::to_vec(&event).map_err(|_| uncertain())?;
        self.state.apply(event).map_err(|_| uncertain())?;
        if self.log.append(&line).is_err() {
            self.failed = true;
            return Err(uncertain());
        }
        Ok(())
    }

    pub async fn submit(&mut self, signed: SignedIoc) -> Result<Submission, Error> {
        if self.failed || self.pending().is_some() {
            return Err(uncertain());
        }
        let hash = signed.record().hash.clone();
        let reply = signed
            .submit(|record| self.record(Event::Reserved(record.clone())))
            .await?;
        self.record(match reply {
            Submission::Acknowledged => Event::Acknowledged { hash },
            Submission::Rejected { code } => Event::Rejected { hash, code },
        })?;
        Ok(reply)
    }

    /// Returns the terminal venue order ID only after all fills agree.
    /// Absence, active orders and incomplete history preserve the reservation.
    pub fn reconcile(&mut self, view: &AccountView) -> Result<Option<u64>, Error> {
        if self.failed {
            return Err(uncertain());
        }
        let Some(record) = self.pending() else {
            return Ok(None);
        };
        if view.symbol.network != "testnet"
            || view.symbol.product != "perp"
            || view.account_index != record.account
            || view.market_id != record.market_id
        {
            return Err(uncertain());
        }
        let mut matches = view
            .orders
            .values()
            .filter(|o| o.client_index == Some(record.client_index));
        let Some(order) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some()
            || (order.side == OrderSide::Sell) != record.is_sell
            || order.reduce_only != record.reduce_only
            || order.filled > record.quantity
            || (order.status == Status::Filled && order.filled != record.quantity)
        {
            return Err(uncertain());
        }
        if order.status.active() || view.coverage(order.id)? != Coverage::Matched {
            return Ok(None);
        }
        self.record(Event::Settled {
            hash: record.hash.clone(),
            order_id: order.id,
            filled: order.filled,
            trade_ids: view
                .fills
                .values()
                .filter(|f| f.order_id == order.id)
                .map(|f| f.trade_id)
                .collect(),
        })?;
        Ok(Some(order.id))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use domain::model::{Symbol, Timestamp};
    use lighter::account::{Fill, Order, Stats};
    use std::{fs, io::Write};

    fn intent() -> SubmissionRecord {
        SubmissionRecord {
            account: 7,
            api_key_index: 3,
            market_id: 1,
            client_index: 42,
            expires_at_ms: 10,
            nonce: 5,
            hash: "test".into(),
            quantity: Decimal::ONE,
            reduce_only: false,
            is_sell: false,
        }
    }

    fn view() -> AccountView {
        AccountView {
            account_index: 7,
            market_id: 1,
            generation: 1,
            history: None,
            symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
            stats: Stats {
                portfolio_value: Decimal::ZERO,
                available_balance: Decimal::ZERO,
                collateral: Decimal::ZERO,
            },
            assets: Default::default(),
            position: None,
            orders: Default::default(),
            fills: Default::default(),
        }
    }

    #[test]
    fn replay_blocks_reuse_and_waits_for_matching_terminal_fills() {
        let path = std::env::temp_dir().join(format!(
            "lighter-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        let mut journal = TestnetJournal::open(&path).unwrap();
        assert!(TestnetJournal::open(&path).is_err());
        journal.record(Event::Reserved(intent())).unwrap();
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        let mut fresh = intent();
        fresh.client_index += 1;
        fresh.nonce += 1;
        assert!(journal.record(Event::Reserved(fresh)).is_err());
        journal
            .record(Event::Acknowledged {
                hash: intent().hash,
            })
            .unwrap();
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        let mut account = view();
        assert_eq!(journal.reconcile(&account).unwrap(), None);
        let mut order = Order {
            id: 8,
            client_index: Some(42),
            side: OrderSide::Buy,
            reduce_only: false,
            status: Status::Filled,
            remaining: Decimal::ZERO,
            filled: Decimal::ONE,
            updated_at: Timestamp(9),
        };
        account.orders.insert(order.id, order.clone());
        assert_eq!(journal.reconcile(&account).unwrap(), None);
        account.fills.insert(
            6,
            Fill {
                trade_id: 6,
                order_id: order.id,
                side: order.side,
                quantity: order.filled,
                price: Decimal::ONE,
                at: Timestamp(9),
            },
        );
        account.account_index += 1;
        assert!(journal.reconcile(&account).is_err());
        account.account_index -= 1;
        order.id += 1;
        account.orders.insert(order.id, order.clone());
        assert!(journal.reconcile(&account).is_err());
        account.orders.remove(&order.id);
        assert_eq!(journal.reconcile(&account).unwrap(), Some(8));
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        assert!(journal.pending().is_none());
        let mut duplicate_nonce = intent();
        duplicate_nonce.client_index += 1;
        assert!(journal.record(Event::Reserved(duplicate_nonce)).is_err());
        let mut duplicate_client = intent();
        duplicate_client.nonce += 1;
        assert!(journal.record(Event::Reserved(duplicate_client)).is_err());
        drop(journal);
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{")
            .unwrap();
        assert!(TestnetJournal::open(&path).is_err());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn refusal_must_match_an_unacknowledged_reservation() {
        let mut state = State::default();
        state.apply(Event::Reserved(intent())).unwrap();
        assert!(state
            .apply(Event::Rejected {
                hash: "other".into(),
                code: 20001
            })
            .is_err());
        assert!(state.pending.is_some());
        state
            .apply(Event::Rejected {
                hash: intent().hash,
                code: 20001,
            })
            .unwrap();
        assert!(state.pending.is_none());
        assert!(state.apply(Event::Reserved(intent())).is_err());
    }
}
