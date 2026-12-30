//! Testnet-only execution port. One serialized owner signs transactions and
//! checks independent account evidence before reporting an outcome.
#[cfg(test)]
mod contract_tests;
mod evidence;
mod portfolio;
#[cfg(test)]
mod tests;

use crate::{
    account::{AccountFeed, AccountView, ReadToken, Status},
    invalid, protocol,
    signing::{
        self, CancelTarget, Ioc, ManagementOutcome, Operation, SignedTransaction, Submission,
        SubmissionRecord, TestnetSigner, TriggerKind,
    },
    stream::now,
    Error, Network, Perpetual,
};
use async_trait::async_trait;
use domain::{model::*, Decimal};
use exchange_port::{ExecutionClient, WriteError};
use portfolio::Portfolio;
use secrecy::SecretString;
use tokio::sync::Mutex;

/// Explicit protection monitor outcome. Partial exits and expiry require a
/// fresh protection decision; a closed position may have its sibling cancelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtectionSupervision {
    Closed { canceled_sibling: Option<OrderId> },
    PartialExit { remaining: Decimal },
    Expired { client_order_id: ClientOrderId },
}

/// Persistence belongs to the caller. Implementations reserve before the
/// first write and keep ambiguous submissions pending across restarts.
#[async_trait]
pub trait SubmissionJournal: Send {
    fn pending(&self) -> Option<&SubmissionRecord>;
    async fn submit(&mut self, tx: SignedTransaction) -> Result<Submission, WriteError>;
    fn reconcile(&mut self, view: &AccountView) -> Result<bool, Error>;
    /// Release a pending reservation only with proof that its nonce was never
    /// accepted and no matching order or fill exists in complete history.
    fn release_unexecuted(&mut self, _view: &AccountView, _next_nonce: u64) -> Result<bool, Error> {
        Ok(false)
    }
}

struct Session {
    feed: AccountFeed,
    signer: TestnetSigner,
    key: SecretString,
    journal: Box<dyn SubmissionJournal>,
    rest_base: String,
}

pub struct TestnetExecution {
    market: Perpetual,
    account: u64,
    slippage_bps: u16,
    protection_lifetime_ms: u64,
    rest_base: String,
    session: Mutex<Session>,
}

fn unknown() -> Error {
    Error::Ambiguous {
        message: "Lighter order evidence incomplete or conflicting, reconcile before retry".into(),
    }
}

/// The transaction was submitted and its effect cannot be proven either way.
fn unsettled<E>(_: E) -> WriteError {
    WriteError::Unknown(unknown())
}

fn overflow() -> Error {
    protocol("Lighter accounting overflow")
}

fn expiry() -> Result<Timestamp, Error> {
    now()?
        .checked_add(60_000)
        .map(Timestamp)
        .ok_or_else(overflow)
}

fn price(reference: Decimal, side: OrderSide, bps: u16, tick: Decimal) -> Result<Decimal, Error> {
    if reference <= Decimal::ZERO || tick <= Decimal::ZERO || bps >= 10_000 {
        return Err(invalid("invalid order price band"));
    }
    let factor = match side {
        OrderSide::Buy => 10_000 + bps,
        OrderSide::Sell => 10_000 - bps,
    };
    let raw = reference
        .checked_mul(Decimal::new(i64::from(factor), 4))
        .ok_or_else(overflow)?;
    let floor = domain::precision::round_down(raw, tick).map_err(|_| overflow())?;
    let limit = if side == OrderSide::Sell && raw != floor {
        floor.checked_add(tick).ok_or_else(overflow)?
    } else {
        floor
    };
    if (side == OrderSide::Buy && limit < reference)
        || (side == OrderSide::Sell && limit > reference)
    {
        return Err(invalid("no tick within order price band"));
    }
    Ok(limit)
}

impl Session {
    async fn view(&mut self) -> Result<AccountView, Error> {
        self.feed.request_history();
        Ok(self.feed.next_view().await?.clone())
    }
    async fn prepare(&mut self) -> Result<(), Error> {
        if self.journal.pending().is_some() {
            return Err(unknown());
        }
        self.signer.sync_nonce_at(&self.rest_base).await?;
        Ok(())
    }
    fn settle(&mut self, view: &AccountView) -> Result<bool, Error> {
        let record = self.journal.pending().ok_or_else(unknown)?;
        if matches!(record.operation, Operation::Ioc) {
            evidence::aggregate(
                view,
                ClientOrderId::new(record.client_index.to_string()),
                Timestamp(0),
            )?;
        }
        self.journal.reconcile(view)
    }
    async fn send(&mut self, tx: SignedTransaction) -> Result<AccountView, WriteError> {
        match self.journal.submit(tx).await? {
            Submission::Rejected { .. } => {
                return Err(WriteError::Refused(invalid("Lighter rejected transaction")))
            }
            Submission::Acknowledged => {}
        }
        let view = self.view().await.map_err(unsettled)?;
        if !self.settle(&view).map_err(unsettled)? {
            return Err(unsettled(()));
        }
        Ok(view)
    }
    async fn cancel(
        &mut self,
        market: &Perpetual,
        view: &AccountView,
        target: Option<CancelTarget>,
    ) -> Result<AccountView, Error> {
        self.prepare().await?;
        let tx = match target {
            Some(target) => self
                .signer
                .sign_cancel(market, view, target, expiry()?, &self.key)?,
            None => self
                .signer
                .sign_cancel_market(market, view, expiry()?, &self.key)?,
        };
        let record = tx.record().clone();
        let after = self
            .send(tx)
            .await
            .map_err(WriteError::into_exchange_error)?;
        match record.management_outcome(&after).map_err(|_| unknown())? {
            Some(ManagementOutcome::Canceled { .. }) => Ok(after),
            Some(ManagementOutcome::MarketTerminal(rows)) if rows.iter().all(|r| r.canceled) => {
                Ok(after)
            }
            _ => Err(unknown()),
        }
    }
}

impl TestnetExecution {
    pub fn new(
        market: Perpetual,
        signer: TestnetSigner,
        key: SecretString,
        token: ReadToken,
        journal: Box<dyn SubmissionJournal>,
        slippage_bps: u16,
        protection_lifetime_ms: u64,
    ) -> Result<Self, Error> {
        if !matches!(market.network, Network::Testnet)
            || market.pair.symbol.network != "testnet"
            || market.pair.symbol.product != "perp"
            || slippage_bps >= 10_000
            || protection_lifetime_ms <= 60_000
        {
            return Err(invalid("invalid Lighter testnet execution configuration"));
        }
        let rest_base = market.rest_base();
        let stream_url = market.stream_url();
        Self::with_urls(
            market,
            signer,
            key,
            token,
            journal,
            slippage_bps,
            protection_lifetime_ms,
            rest_base,
            stream_url,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_urls(
        market: Perpetual,
        signer: TestnetSigner,
        key: SecretString,
        token: ReadToken,
        journal: Box<dyn SubmissionJournal>,
        slippage_bps: u16,
        protection_lifetime_ms: u64,
        rest_base: String,
        stream_url: String,
    ) -> Result<Self, Error> {
        let account = signer.account_index();
        if journal
            .pending()
            .is_some_and(|p| p.account != account || p.market_id != market.market_id)
        {
            return Err(unknown());
        }
        let feed = market.account_feed_at(account, token, stream_url, rest_base.clone());
        Ok(Self {
            market,
            account,
            slippage_bps,
            protection_lifetime_ms,
            rest_base: rest_base.clone(),
            session: Mutex::new(Session {
                feed,
                signer,
                key,
                journal,
                rest_base,
            }),
        })
    }
    pub fn account_index(&self) -> u64 {
        self.account
    }

    fn check(&self, symbol: &Symbol) -> Result<(), Error> {
        if symbol != &self.market.pair.symbol {
            return Err(invalid("wrong Lighter testnet symbol"));
        }
        Ok(())
    }
    async fn portfolio(&self) -> Result<Portfolio, Error> {
        Portfolio::read_at(self.account, &self.market, &self.rest_base).await
    }
    pub async fn replace_token(&self, token: ReadToken) {
        self.session.lock().await.feed.replace_token(token);
    }
    pub async fn net_transfers_between(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<Decimal, Error> {
        self.session
            .lock()
            .await
            .feed
            .net_transfers_between(start, end)
            .await
    }
    /// Resolve a prior attempt without resubmitting. Missing terminal evidence
    /// stays pending unless the venue nonce still equals the reserved nonce
    /// and complete history proves that no order or fill exists. The caller
    /// must still inspect fills, position and protections after recovery.
    pub async fn recover(&self) -> Result<bool, Error> {
        let mut session = self.session.lock().await;
        if session.journal.pending().is_none() {
            return Ok(false);
        }
        let view = session.view().await?;
        if session.settle(&view) == Ok(true) {
            return Ok(true);
        }
        let Some(record) = session.journal.pending().cloned() else {
            return Ok(false);
        };
        if !record
            .proves_not_executed(&view, record.nonce)
            .map_err(|_| unknown())?
        {
            return Err(unknown());
        }
        let next_nonce = session
            .signer
            .read_next_nonce_at(&session.rest_base)
            .await?;
        if session.journal.release_unexecuted(&view, next_nonce)? {
            session.signer.reopen_proven_nonce(next_nonce)?;
            return Ok(true);
        }
        Err(unknown())
    }
    /// Called by the protection monitor. A flat account and a confirmed
    /// filled leg are both required before canceling its remaining sibling.
    pub async fn cleanup_sibling(
        &self,
        pair: &ProtectionOrderIds,
    ) -> Result<Option<OrderId>, Error> {
        let mut session = self.session.lock().await;
        let view = session.view().await?;
        let Some(id) = evidence::sibling(&view, pair)? else {
            return Ok(None);
        };
        if self
            .portfolio()
            .await?
            .state
            .open_positions
            .iter()
            .any(|p| p.symbol == self.market.pair.symbol)
        {
            return Err(unknown());
        }
        let after = session
            .cancel(&self.market, &view, Some(CancelTarget::Venue(id)))
            .await?;
        if after.position.is_some() {
            return Err(unknown());
        }
        Ok(Some(OrderId(id)))
    }
}

#[async_trait]
impl ExecutionClient for TestnetExecution {
    fn broker_name(&self) -> &'static str {
        "lighter"
    }
    async fn prepare_market(&self, symbol: &Symbol, leverage: Decimal) -> Result<u8, Error> {
        self.check(symbol)?;
        if leverage < Decimal::ONE
            || leverage > self.market.info.max_leverage
            || !leverage.fract().is_zero()
        {
            return Err(invalid("invalid leverage"));
        }
        let fraction = Decimal::from(10_000)
            .checked_div(leverage)
            .ok_or_else(overflow)?
            .trunc()
            .checked_div(Decimal::from(100))
            .ok_or_else(overflow)?;
        if self.portfolio().await?.margin_fraction != Some(fraction) {
            return Err(invalid(
                "Lighter leverage not preconfigured for this market",
            ));
        }
        Ok(self.market.info.size_decimals)
    }
    async fn available_usd(&self) -> Result<Decimal, Error> {
        Ok(self.portfolio().await?.state.available_margin)
    }
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, Error> {
        self.check(symbol)?;
        Ok(self
            .get_positions()
            .await?
            .into_iter()
            .find(|p| p.symbol == *symbol)
            .map_or(Decimal::ZERO, |p| {
                if p.direction == Direction::Long {
                    p.quantity
                } else {
                    -p.quantity
                }
            }))
    }
    async fn get_account_state(&self) -> Result<AccountState, Error> {
        Ok(self.portfolio().await?.state)
    }
    async fn get_positions(&self) -> Result<Vec<Position>, Error> {
        Ok(self.portfolio().await?.state.open_positions)
    }
    async fn account_snapshot(&self) -> Result<AccountSnapshot, Error> {
        Ok(self.portfolio().await?.snapshot)
    }
    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, Error> {
        self.check(symbol)?;
        Ok(self.market.info.clone())
    }
    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        self.submit_ioc(
            symbol,
            direction,
            (quote, None),
            quantity,
            reduce_only,
            client_order_id,
        )
        .await
    }
    async fn order_fills(
        &self,
        order_id: u64,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<FillTotals, Error> {
        let result = self
            .find_order_fills(client_order_id, start_time)
            .await?
            .ok_or_else(unknown)?;
        if result.order_ids != [order_id] {
            return Err(unknown());
        }
        Ok(FillTotals {
            order_id,
            quantity: result.quantity,
            price: result.price,
            fee: result.fee,
        })
    }
    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, Error> {
        evidence::index(&client_order_id)?;
        let view = self.session.lock().await.view().await?;
        evidence::aggregate(&view, client_order_id, start_time)
    }
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, Error> {
        self.check(symbol)?;
        evidence::open(&self.session.lock().await.view().await?)
    }
    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, Error> {
        self.check(symbol)?;
        evidence::protective(
            &self.session.lock().await.view().await?,
            client_order_ids,
            start_time,
        )
    }
    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, Error> {
        self.check(symbol)?;
        self.session
            .lock()
            .await
            .feed
            .payments(start_time, end_time)
            .await
    }
    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<(), Error> {
        self.check(symbol)?;
        let mut session = self.session.lock().await;
        let view = session.view().await?;
        match view.orders.get(&order_id.0).ok_or_else(unknown)?.status {
            Status::Canceled => Ok(()),
            Status::Filled => Err(unknown()),
            _ => session
                .cancel(&self.market, &view, Some(CancelTarget::Venue(order_id.0)))
                .await
                .map(|_| ()),
        }
    }
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), Error> {
        self.check(symbol)?;
        let ids = client_order_ids
            .iter()
            .map(evidence::index)
            .collect::<Result<Vec<_>, _>>()?;
        let mut session = self.session.lock().await;
        let mut view = session.view().await?;
        for id in &ids {
            evidence::order(&view, *id)?;
        }
        let mut wrote = false;
        for id in ids {
            match evidence::order(&view, id)?.status {
                Status::Canceled => continue,
                Status::Filled => return Err(unknown()),
                _ => {
                    view = session
                        .cancel(&self.market, &view, Some(CancelTarget::Client(id)))
                        .await
                        .map_err(|e| if wrote { unknown() } else { e })?
                }
            }
            wrote = true;
        }
        Ok(())
    }
    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), Error> {
        self.check(symbol.ok_or_else(|| invalid("account-wide cancellation unsupported"))?)?;
        let mut session = self.session.lock().await;
        let view = session.view().await?;
        if view
            .history
            .as_ref()
            .is_some_and(|h| !h.unresolved_orders.is_empty())
        {
            return Err(unknown());
        }
        if view.orders.values().any(|o| o.status.active()) {
            session.cancel(&self.market, &view, None).await?;
        }
        Ok(())
    }
    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
        _trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        let mut session = self.session.lock().await;
        let ProtectionLegs {
            ids,
            view,
            stop,
            target,
        } = self
            .protection_legs(
                &mut session,
                symbol,
                direction,
                quantity,
                request,
                size_decimals,
            )
            .await
            .map_err(WriteError::Refused)?;
        let (stop_record, after) = self.place_leg(&mut session, &view, &stop).await?;
        if !signing::verify_protection(&after, &stop_record, None).map_err(unsettled)? {
            return Err(unsettled(()));
        }
        if let Some(target) = target {
            // The stop is live from here on, so no failure is a clean refusal.
            let (target_record, after) = self
                .place_leg(&mut session, &after, &target)
                .await
                .map_err(unsettled)?;
            if !signing::verify_protection(&after, &stop_record, Some(&target_record))
                .map_err(unsettled)?
            {
                return Err(unsettled(()));
            }
        }
        Ok(ids)
    }
}

/// Validated protective legs and the account view they were checked against.
struct ProtectionLegs {
    ids: ProtectionOrderIds,
    view: AccountView,
    stop: signing::Protection,
    target: Option<signing::Protection>,
}

impl TestnetExecution {
    /// Validate and price both legs. Nothing is submitted.
    async fn protection_legs(
        &self,
        session: &mut Session,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        size_decimals: u8,
    ) -> Result<ProtectionLegs, Error> {
        self.check(symbol)?;
        if size_decimals != self.market.info.size_decimals || quantity <= Decimal::ZERO {
            return Err(invalid("invalid protection size"));
        }
        let id = |leg: &ProtectionLeg| {
            leg.client_order_id
                .clone()
                .ok_or_else(|| invalid("missing protection client index"))
        };
        let ids = ProtectionOrderIds {
            stop: id(&request.stop)?,
            target: request.target.as_ref().map(id).transpose()?,
        };
        let stop_index = evidence::index(&ids.stop)?;
        let target_index = ids.target.as_ref().map(evidence::index).transpose()?;
        if target_index == Some(stop_index) {
            return Err(invalid("duplicate protection client index"));
        }
        let view = session.view().await?;
        let sell = direction == Direction::Long;
        if view
            .position
            .as_ref()
            .is_none_or(|p| p.signed_size != if sell { quantity } else { -quantity })
        {
            return Err(unknown());
        }
        let mark = self
            .portfolio()
            .await?
            .state
            .open_positions
            .into_iter()
            .find(|p| p.symbol == *symbol && p.direction == direction && p.quantity == quantity)
            .ok_or_else(unknown)?
            .mark_price;
        let order_expiry = Timestamp(
            now()?
                .checked_add(self.protection_lifetime_ms)
                .ok_or_else(overflow)?,
        );
        let (stop, target) = {
            let leg = |client_index, kind, trigger| {
                let worst_price = price(
                    trigger,
                    if sell {
                        OrderSide::Sell
                    } else {
                        OrderSide::Buy
                    },
                    self.slippage_bps,
                    self.market.info.tick_size,
                )?;
                let intent = signing::Protection {
                    client_index,
                    kind,
                    mark,
                    trigger,
                    worst_price,
                    order_expiry,
                    expires_at: expiry()?,
                };
                session
                    .signer
                    .prepare_protection(&self.market, &view, &intent)?;
                Ok::<_, Error>(intent)
            };
            let stop = leg(stop_index, TriggerKind::StopLoss, request.stop.price)?;
            let target = target_index
                .zip(request.target)
                .map(|(index, t)| leg(index, TriggerKind::TakeProfit, t.price))
                .transpose()?;
            (stop, target)
        };
        Ok(ProtectionLegs {
            ids,
            view,
            stop,
            target,
        })
    }

    async fn place_leg(
        &self,
        s: &mut Session,
        view: &AccountView,
        leg: &signing::Protection,
    ) -> Result<(SubmissionRecord, AccountView), WriteError> {
        s.prepare().await.map_err(WriteError::Refused)?;
        let tx = s
            .signer
            .sign_protection(&self.market, view, leg, &s.key)
            .map_err(WriteError::Refused)?;
        let record = tx.record().clone();
        let after = s.send(tx).await?;
        Ok((record, after))
    }

    /// Drive on a separate authenticated feed so waiting for an exit never
    /// blocks the execution mutex. Returns after closure or a conflicting event.
    pub async fn monitor_protection(
        &self,
        pair: &ProtectionOrderIds,
        feed: &mut AccountFeed,
    ) -> Result<Option<OrderId>, Error> {
        let Some(target) = &pair.target else {
            return Ok(None);
        };
        feed.request_history();
        loop {
            let view = feed.next_view().await?;
            if view.account_index != self.account
                || view.market_id != self.market.market_id
                || view.symbol != self.market.pair.symbol
            {
                return Err(invalid("wrong protection feed"));
            }
            let stop = evidence::order(view, evidence::index(&pair.stop)?)?;
            let take = evidence::order(view, evidence::index(target)?)?;
            // Orders, fills and positions arrive on independent channels.
            // Re-read a full generation when the first exit signal arrives.
            if view.position.is_none()
                || stop.status == Status::Filled
                || take.status == Status::Filled
                || view
                    .fills
                    .values()
                    .any(|f| f.order_id == stop.id || f.order_id == take.id)
            {
                if !stop.status.active() && !take.status.active() && view.position.is_none() {
                    evidence::sibling(view, pair)?;
                    return Ok(None);
                }
                return self
                    .cleanup_sibling(pair)
                    .await?
                    .map(Some)
                    .ok_or_else(unknown);
            }
            evidence::sibling(view, pair)?;
            let size = view.position.as_ref().ok_or_else(unknown)?.signed_size;
            let clock = now()?;
            for leg in [stop, take] {
                if leg.status != Status::Open
                    || !leg.filled.is_zero()
                    || leg.remaining != size.abs()
                    || (leg.side == OrderSide::Sell) != (size > Decimal::ZERO)
                    || leg
                        .trigger
                        .as_ref()
                        .is_none_or(|t| !t.waiting_for_mark || t.expiry.0 <= clock)
                {
                    return Err(unknown());
                }
            }
        }
    }

    /// Restartable protection supervision with a fresh authenticated feed on
    /// each retryable transport/session failure. Returns explicit outcomes for
    /// full closure, partial exits and expiry instead of waiting forever.
    pub async fn supervise_protection(
        &self,
        pair: &ProtectionOrderIds,
        quantity: Decimal,
        token: ReadToken,
        max_restarts: u32,
    ) -> Result<ProtectionSupervision, Error> {
        if quantity <= Decimal::ZERO || pair.target.is_none() {
            return Err(invalid("invalid Lighter protection supervision scope"));
        }
        let mut restarts = 0_u32;
        loop {
            let mut feed = self.market.account_feed(self.account, token.clone());
            match self
                .monitor_protection_once(pair, quantity, &mut feed)
                .await
            {
                Ok(outcome) => return Ok(outcome),
                Err(error) if error.is_retryable() && restarts < max_restarts => {
                    restarts += 1;
                    tokio::task::yield_now().await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn monitor_protection_once(
        &self,
        pair: &ProtectionOrderIds,
        quantity: Decimal,
        feed: &mut AccountFeed,
    ) -> Result<ProtectionSupervision, Error> {
        feed.request_history();
        loop {
            let view = feed.next_view().await?;
            if view.account_index != self.account
                || view.market_id != self.market.market_id
                || view.symbol != self.market.pair.symbol
            {
                return Err(invalid("wrong protection feed"));
            }
            match evidence::monitor_step(view, pair, quantity, now()?)? {
                evidence::MonitorStep::Wait => {}
                evidence::MonitorStep::Closed => {
                    return Ok(ProtectionSupervision::Closed {
                        canceled_sibling: None,
                    })
                }
                evidence::MonitorStep::CleanupSibling(id) => {
                    let canceled = self.cleanup_sibling(pair).await?.ok_or_else(unknown)?;
                    if canceled.0 != id {
                        return Err(unknown());
                    }
                    return Ok(ProtectionSupervision::Closed {
                        canceled_sibling: Some(canceled),
                    });
                }
                evidence::MonitorStep::PartialExit(remaining) => {
                    return Ok(ProtectionSupervision::PartialExit { remaining })
                }
                evidence::MonitorStep::Expired { client_order_id } => {
                    return Ok(ProtectionSupervision::Expired { client_order_id })
                }
            }
        }
    }
}

type IocOrder<'a> = (
    &'a Symbol,
    Direction,
    (&'a MarketQuote, Option<Timestamp>),
    Decimal,
    bool,
);

fn fresh(at: Timestamp, clock: u64) -> Result<(), Error> {
    if at.0 == 0
        || clock.saturating_sub(at.0) > 5000
        || at.0.saturating_sub(clock) > exchange_port::DEFAULT_MAX_CLOCK_SKEW_MS as u64
    {
        return Err(invalid("stale or future Lighter execution quote"));
    }
    Ok(())
}

impl TestnetExecution {
    pub fn market(&self) -> &Perpetual {
        &self.market
    }
    pub fn slippage_bps(&self) -> u16 {
        self.slippage_bps
    }
    pub fn limit_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Result<Decimal, Error> {
        self.check(symbol)?;
        let (touch, side) = match direction {
            Direction::Long => (quote.ask, OrderSide::Buy),
            Direction::Short => (quote.bid, OrderSide::Sell),
        };
        price(touch, side, self.slippage_bps, self.market.info.tick_size)
    }

    /// Round toward tighter stop coverage on the instrument's price grid.
    pub fn trigger_price(
        &self,
        symbol: &Symbol,
        direction: Direction,
        value: Decimal,
    ) -> Result<Decimal, Error> {
        self.check(symbol)?;
        let tick = self.market.info.tick_size;
        let floor = domain::precision::round_down(value, tick)
            .map_err(|_| invalid("invalid trigger price"))?;
        let rounded = if direction == Direction::Long && value > floor {
            floor.checked_add(tick).ok_or_else(overflow)?
        } else {
            floor
        };
        if value <= Decimal::ZERO || rounded <= Decimal::ZERO {
            return Err(invalid("nonpositive trigger price"));
        }
        Ok(rounded)
    }

    pub async fn renewal_due(
        &self,
        ids: &ProtectionOrderIds,
        quantity: Decimal,
    ) -> Result<bool, Error> {
        let view = self.session.lock().await.view().await?;
        let horizon = now()?
            .checked_add((self.protection_lifetime_ms / 3).min(60_000))
            .ok_or_else(overflow)?;
        evidence::renewal_due(&view, ids, quantity, horizon)
    }

    /// Recheck the venue timestamp after account recovery and nonce sync.
    pub async fn execute_observed_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        observation: (&MarketQuote, Timestamp),
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        self.submit_ioc(
            symbol,
            direction,
            (observation.0, Some(observation.1)),
            quantity,
            reduce_only,
            client_order_id,
        )
        .await
    }
    async fn submit_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        (quote, at): (&MarketQuote, Option<Timestamp>),
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, WriteError> {
        let mut session = self.session.lock().await;
        let order = (symbol, direction, (quote, at), quantity, reduce_only);
        let (client_index, signed) = self
            .signed_ioc(&mut session, order, &client_order_id)
            .await
            .map_err(WriteError::Refused)?;
        let view = session.send(signed).await?;
        let totals = evidence::aggregate(&view, client_order_id.clone(), Timestamp(0))
            .map_err(unsettled)?
            .ok_or_else(|| WriteError::Refused(invalid("IOC canceled without a fill")))?;
        Ok(Fill {
            order_id: evidence::order(&view, client_index).map_err(unsettled)?.id,
            client_order_id: Some(client_order_id),
            price: totals.price,
            quantity: totals.quantity,
            fee: Some(totals.fee),
            realized_pnl: totals.realized_pnl,
        })
    }

    /// Validate against fresh account evidence and sign. Nothing is submitted.
    async fn signed_ioc(
        &self,
        session: &mut Session,
        (symbol, direction, (quote, at), quantity, reduce_only): IocOrder<'_>,
        client_order_id: &ClientOrderId,
    ) -> Result<(u64, SignedTransaction), Error> {
        self.check(symbol)?;
        if let Some(at) = at {
            fresh(at, now()?)?;
        }
        if quote.bid <= Decimal::ZERO || quote.ask <= quote.bid || quantity <= Decimal::ZERO {
            return Err(invalid("invalid IOC quote or quantity"));
        }
        let (side, depth) = match direction {
            Direction::Long => (OrderSide::Buy, quote.ask_size),
            Direction::Short => (OrderSide::Sell, quote.bid_size),
        };
        if depth < quantity {
            return Err(invalid("insufficient protected depth"));
        }
        let client_index = evidence::index(client_order_id)?;
        let limit = self.limit_price(symbol, direction, quote)?;
        let before = session.view().await?;
        if before
            .orders
            .values()
            .any(|o| o.client_index == Some(client_index))
        {
            return Err(unknown());
        }
        if reduce_only
            && before.position.as_ref().is_none_or(|p| {
                p.signed_size.abs() < quantity
                    || (p.signed_size > Decimal::ZERO) != (side == OrderSide::Sell)
            })
        {
            return Err(invalid("reduce-only IOC conflicts with position"));
        }
        session.prepare().await?;
        if let Some(at) = at {
            fresh(at, now()?)?;
        }
        let intent = Ioc {
            client_index,
            side,
            quantity,
            limit,
            reduce_only,
            expires_at: expiry()?,
        };
        let Session { signer, key, .. } = session;
        let signed = signer.sign_ioc(&self.market, &intent, key)?;
        Ok((client_index, signed))
    }
}
