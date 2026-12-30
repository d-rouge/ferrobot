//! Testnet-only submission and recovery. Mainnet execution is unavailable.
pub mod cli;
mod guarded;
mod runtime;
use domain::Decimal;
use exchange_port::{ExchangeError as Error, WriteError};
pub use guarded::GuardedTestnet;
use journal::submission_log::SubmissionLog;
use lighter::{
    account::AccountView,
    signing::{ManagementOutcome, Operation, SignedTransaction, Submission, SubmissionRecord},
};
pub use runtime::{RiskInputs, TestnetRuntime};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io, path::Path};

use crate::account_guard::{self, AccountGuardOutcome, AccountGuardRequest, AccountGuardScope};

fn check_risk_scope(scope: &AccountGuardScope<'_>, account: u64) -> Result<(), String> {
    if scope.venue != "lighter"
        || scope.network != "testnet"
        || scope.account != account.to_string()
    {
        return Err("Lighter risk reservation does not match the signing account".into());
    }
    Ok(())
}

/// Use the common portfolio lock and reservation limits with the exact signing
/// account. The caller supplies authoritative transfers for stored baselines.
pub async fn reserve_entry_risk(
    store: &telemetry::MongoStore,
    client: &lighter::execution::TestnetExecution,
    request: &AccountGuardRequest<'_>,
    load_transfers: impl AsyncFnOnce(i64, i64) -> Result<Decimal, Error>,
) -> Result<AccountGuardOutcome, String> {
    check_risk_scope(&request.scope, client.account_index())?;
    account_guard::reserve_account_risk(store, client, request, load_transfers).await
}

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
    Managed {
        hash: String,
        outcome: ManagementOutcome,
    },
    Settled {
        hash: String,
        order_id: u64,
        filled: Decimal,
        trade_ids: Vec<u64>,
    },
    Released {
        hash: String,
        next_nonce: u64,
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
                let creating =
                    matches!(record.operation, Operation::Ioc | Operation::Protect { .. });
                if self.pending.is_some()
                    || self.nonces.contains(&nonce)
                    || (creating && self.clients.contains(&client))
                {
                    return Err(conflict());
                }
                self.nonces.insert(nonce);
                if creating {
                    self.clients.insert(client);
                }
                self.pending = Some(record);
                self.acknowledged = false;
            }
            other => {
                let pending = self.pending.as_ref().ok_or_else(conflict)?;
                match other {
                    Event::Released { hash, next_nonce }
                        if hash == pending.hash
                            && !self.acknowledged
                            && next_nonce == pending.nonce =>
                    {
                        let nonce = (pending.account, pending.api_key_index, pending.nonce);
                        let creating = matches!(
                            pending.operation,
                            Operation::Ioc | Operation::Protect { .. }
                        );
                        let client = (pending.account, pending.client_index);
                        self.nonces.remove(&nonce);
                        if creating {
                            self.clients.remove(&client);
                        }
                        self.pending = None;
                    }
                    Event::Acknowledged { hash } if hash == pending.hash && !self.acknowledged => {
                        self.acknowledged = true
                    }
                    Event::Rejected { hash, .. } if hash == pending.hash && !self.acknowledged => {
                        self.pending = None
                    }
                    Event::Managed { hash, outcome } if hash == pending.hash => {
                        if let Operation::CancelMarket { order_ids } = &pending.operation {
                            let ManagementOutcome::MarketTerminal(rows) = outcome else {
                                return Err(conflict());
                            };
                            if order_ids.is_empty()
                                || !order_ids
                                    .iter()
                                    .copied()
                                    .eq(rows.iter().map(|o| o.order_id))
                            {
                                return Err(conflict());
                            }
                            self.pending = None;
                            return Ok(());
                        }
                        let (order_id, filled) = match outcome {
                            ManagementOutcome::Resting { order_id }
                                if matches!(pending.operation, Operation::Protect { .. }) =>
                            {
                                (order_id, Decimal::ZERO)
                            }
                            ManagementOutcome::Canceled {
                                order_id, filled, ..
                            } => (order_id, filled),
                            ManagementOutcome::Filled {
                                order_id, filled, ..
                            } if filled == pending.quantity => (order_id, filled),
                            _ => return Err(conflict()),
                        };
                        if matches!(pending.operation, Operation::Ioc)
                            || matches!(pending.operation, Operation::Cancel { order_id: id } if id != order_id)
                            || filled < Decimal::ZERO
                            || filled > pending.quantity
                        {
                            return Err(conflict());
                        }
                        self.pending = None;
                    }
                    Event::Settled { hash, filled, .. }
                        if hash == pending.hash
                            && matches!(pending.operation, Operation::Ioc)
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

    pub async fn submit(&mut self, signed: SignedTransaction) -> Result<Submission, WriteError> {
        if self.failed || self.pending().is_some() {
            return Err(WriteError::Refused(uncertain()));
        }
        let hash = signed.record().hash.clone();
        let reply = signed
            .submit(|record| self.record(Event::Reserved(record.clone())))
            .await?;
        self.record(match reply {
            Submission::Acknowledged => Event::Acknowledged { hash },
            Submission::Rejected { code } => Event::Rejected { hash, code },
        })
        .map_err(WriteError::Unknown)?;
        Ok(reply)
    }

    /// Only release a management attempt after observing its actual outcome.
    /// A filled target of a cancellation must be accounted for as a fill.
    pub fn reconcile_management(
        &mut self,
        view: &AccountView,
    ) -> Result<Option<ManagementOutcome>, Error> {
        if self.failed {
            return Err(uncertain());
        }
        let Some(record) = self.pending() else {
            return Ok(None);
        };
        let Some(outcome) = record.management_outcome(view)? else {
            return Ok(None);
        };
        self.record(Event::Managed {
            hash: record.hash.clone(),
            outcome: outcome.clone(),
        })?;
        Ok(Some(outcome))
    }

    /// Release a reservation only when the venue nonce still equals the
    /// reserved nonce and complete history proves no matching execution. This
    /// permits retrying the same intent after an attempted transaction that
    /// never reached the sequencer, without weakening ambiguity handling.
    pub fn release_unexecuted(
        &mut self,
        view: &AccountView,
        next_nonce: u64,
    ) -> Result<bool, Error> {
        if self.failed {
            return Err(uncertain());
        }
        let Some(record) = self.pending() else {
            return Ok(false);
        };
        if !record.proves_not_executed(view, next_nonce)? {
            return Ok(false);
        }
        let hash = record.hash.clone();
        self.record(Event::Released { hash, next_nonce })?;
        Ok(true)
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
        let Some(settlement) = record.reconcile(view)? else {
            return Ok(None);
        };
        self.record(Event::Settled {
            hash: record.hash.clone(),
            order_id: settlement.order_id,
            filled: settlement.filled,
            trade_ids: settlement.trade_ids,
        })?;
        Ok(Some(settlement.order_id))
    }
}

#[async_trait::async_trait]
impl lighter::execution::SubmissionJournal for TestnetJournal {
    fn pending(&self) -> Option<&SubmissionRecord> {
        TestnetJournal::pending(self)
    }
    async fn submit(&mut self, tx: SignedTransaction) -> Result<Submission, WriteError> {
        TestnetJournal::submit(self, tx).await
    }
    fn reconcile(&mut self, view: &AccountView) -> Result<bool, Error> {
        match self.pending().map(|r| &r.operation) {
            Some(Operation::Ioc) => Ok(TestnetJournal::reconcile(self, view)?.is_some()),
            Some(_) => Ok(self.reconcile_management(view)?.is_some()),
            None => Ok(false),
        }
    }
    fn release_unexecuted(&mut self, view: &AccountView, next_nonce: u64) -> Result<bool, Error> {
        TestnetJournal::release_unexecuted(self, view, next_nonce)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use domain::model::{OrderSide, Symbol, Timestamp};
    use lighter::account::{Fill, Order, Stats, Status};
    use std::{fs, io::Write};

    fn intent() -> SubmissionRecord {
        SubmissionRecord {
            operation: Operation::Ioc,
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

    #[test]
    fn reservations_share_only_the_canonical_signing_account() {
        let mut scope = AccountGuardScope {
            bot_name: "test",
            venue: "lighter",
            network: "testnet",
            account: "7",
            scope_id: "test",
        };
        assert!(check_risk_scope(&scope, 7).is_ok());
        assert!(check_risk_scope(&scope, 8).is_err());
        scope.account = "07";
        assert!(check_risk_scope(&scope, 7).is_err());
        scope.account = "7";
        scope.network = "mainnet";
        assert!(check_risk_scope(&scope, 7).is_err());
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
            trigger: None,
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
                fee: None,
                realized_pnl: None,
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
    fn replay_rejects_release_with_a_different_nonce() {
        let mut state = State::default();
        let record = intent();
        state.apply(Event::Reserved(record.clone())).unwrap();
        for next_nonce in [record.nonce - 1, record.nonce + 1] {
            assert!(state
                .apply(Event::Released {
                    hash: record.hash.clone(),
                    next_nonce,
                })
                .is_err());
            assert!(state.pending.is_some());
        }
    }

    #[test]
    fn unexecuted_release_requires_complete_history_and_unused_nonce() {
        use lighter::account::History;
        let path = std::env::temp_dir().join(format!(
            "lighter-release-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        let mut journal = TestnetJournal::open(&path).unwrap();
        let mut record = intent();
        record.client_index = (1_u64 << 48) - 1;
        journal.record(Event::Reserved(record.clone())).unwrap();
        let mut account = view();
        assert!(!journal.release_unexecuted(&account, record.nonce).unwrap());
        assert!(journal.pending().is_some());
        account.history = Some(History {
            order_pages: 1,
            trade_pages: 1,
            orders_exhausted: true,
            trades_exhausted: true,
            unresolved_orders: Default::default(),
        });
        assert!(!journal
            .release_unexecuted(&account, record.nonce + 1)
            .unwrap());
        assert!(journal.release_unexecuted(&account, record.nonce).unwrap());
        assert!(journal.pending().is_none());
        // The proof permits the same nonce and client ID to be reserved again.
        journal.record(Event::Reserved(record.clone())).unwrap();
        journal
            .record(Event::Acknowledged {
                hash: record.hash.clone(),
            })
            .unwrap();
        assert!(journal.release_unexecuted(&account, record.nonce).is_err());
        assert!(journal.pending().is_some());
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        assert!(journal.pending().is_some());
        let mut account = view();
        account.history = Some(History {
            order_pages: 1,
            trade_pages: 1,
            orders_exhausted: true,
            trades_exhausted: true,
            unresolved_orders: Default::default(),
        });
        account.account_index += 1;
        assert!(journal.release_unexecuted(&account, record.nonce).is_err());
        drop(journal);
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

    #[test]
    fn management_replay_keeps_client_id_reserved_and_checks_cancellation_target() {
        let path = std::env::temp_dir().join(format!(
            "lighter-management-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        let mut journal = TestnetJournal::open(&path).unwrap();
        let mut leg = intent();
        leg.operation = Operation::Protect {
            kind: lighter::signing::TriggerKind::StopLoss,
            trigger: Decimal::from(90),
            limit: Decimal::from(89),
            expiry: 123,
        };
        leg.reduce_only = true;
        journal.record(Event::Reserved(leg.clone())).unwrap();
        let id = (1_u64 << 48) + 1;
        journal
            .record(Event::Managed {
                hash: leg.hash.clone(),
                outcome: ManagementOutcome::Resting { order_id: id },
            })
            .unwrap();
        let mut cancel = leg.clone();
        cancel.operation = Operation::Cancel { order_id: id };
        cancel.nonce += 1;
        cancel.hash = "cancel".into();
        journal.record(Event::Reserved(cancel.clone())).unwrap();
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        let mut account = view();
        assert_eq!(journal.reconcile_management(&account).unwrap(), None);
        assert!(journal
            .record(Event::Managed {
                hash: cancel.hash,
                outcome: ManagementOutcome::Canceled {
                    order_id: id + 1,
                    filled: Decimal::ZERO,
                    trade_ids: vec![]
                }
            })
            .is_err());
        account.orders.insert(
            id,
            Order {
                id,
                trigger: None,
                client_index: Some(leg.client_index),
                side: OrderSide::Buy,
                reduce_only: true,
                status: Status::Canceled,
                remaining: Decimal::ZERO,
                filled: Decimal::ZERO,
                updated_at: Timestamp(100),
            },
        );
        assert!(
            matches!(journal.reconcile_management(&account).unwrap(),Some(ManagementOutcome::Canceled {order_id,..}) if order_id == id)
        );
        drop(journal);
        let mut journal = TestnetJournal::open(&path).unwrap();
        assert!(journal.pending().is_none());
        leg.nonce += 2;
        assert!(journal.record(Event::Reserved(leg)).is_err());
        drop(journal);
        fs::remove_file(path).unwrap();
    }
}
