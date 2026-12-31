//! The paper venue wired to the broker contract.
//!
//! [`PaperVenue`] implements [`ExecutionClient`] against the paper fill model
//! (`crate::fill`) plus a pluggable [`PaperLedger`] that supplies the
//! journal-derived position, closed-candle history, funding history and the
//! per-trade exit cursor. It never signs or sends an order; position and
//! protection come from the journal, so a restart keeps the simulated trade.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use domain::model::{
    AccountSnapshot, AccountState, ClientOrderFill, ClientOrderId, Direction, Fill, FillTotals,
    FundingCharge as ModelFundingCharge, InstrumentInfo, MarketQuote, OpenOrderSnapshot, OrderId,
    OrderSide, Position, ProtectionOrderIds, ProtectionRequest,
    ProtectiveFill as ModelProtectiveFill, RiskExit, StrategyExit, Symbol, Timestamp,
};
use domain::quantity::quantity_tolerance;
use domain::trace::{
    AccountSource, CandleSnapshot, ExitPriceSource, MarketId, PriceSource, Timeframe, TimestampMs,
};
use domain::Decimal;
use exchange_port::{ExchangeError, ExecutionClient, WriteError};
use journal::RiskAccounting;

use crate::fill::{
    self, Candle, FillError, FundingCharge, FundingEntry, LedgerPosition, ProtectiveFill,
};

/// 5-minute candle duration in milliseconds.
const CANDLE_MS: i64 = 300_000;
/// The cache serves at most this many candles per request.
const MAX_SCAN_BARS: usize = 500;
/// The two newest closed candles are re-fetched and never skipped.
const REVISABLE_CANDLES: usize = 2;

/// Paper-venue configuration, mirroring the reference environment variables.
#[derive(Debug, Clone, PartialEq)]
pub struct PaperConfig {
    pub market: String,
    pub size_decimals: u8,
    pub capital_usd: f64,
    pub leverage: f64,
    pub fee_bps: f64,
    pub slippage_bps: f64,
    pub exit_slippage_bps: f64,
    pub partial_exit_ratio: f64,
    pub tick_size: f64,
    pub min_order_value_usd: f64,
}

/// Reconciled paper account basis derived from the journal and active
/// allocation. The venue uses the same basis for sizing evidence and its
/// execution preflight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaperAccountBasis {
    pub as_of: Timestamp,
    pub settled_balance: Decimal,
    pub unrealized_pnl: Decimal,
    pub equity: Decimal,
    pub allocation_usd: Decimal,
}

impl PaperAccountBasis {
    pub fn new(
        as_of: Timestamp,
        settled_balance: Decimal,
        unrealized_pnl: Decimal,
        equity: Decimal,
        allocation_usd: Decimal,
    ) -> Result<Self, FillError> {
        let expected = settled_balance
            .checked_add(unrealized_pnl)
            .ok_or_else(|| FillError("paper account equity overflow".to_string()))?;
        if allocation_usd <= Decimal::ZERO || equity != expected {
            return Err(FillError(
                "invalid paper account basis or allocation".to_string(),
            ));
        }
        Ok(Self {
            as_of,
            settled_balance,
            unrealized_pnl,
            equity,
            allocation_usd,
        })
    }

    /// Build the basis from reconciled risk accounting and the active
    /// allocation ceiling.
    pub fn from_risk_accounting(
        accounting: &RiskAccounting,
        allocation_usd: Decimal,
        as_of: Timestamp,
    ) -> Result<Self, FillError> {
        Self::new(
            as_of,
            accounting.settled_balance,
            accounting.unrealized_price_pnl,
            accounting.equity,
            allocation_usd,
        )
    }

    /// Equity included in operating capacity: gains above the active allocation
    /// stay reserved until explicitly reassigned.
    pub fn operating_capital(&self) -> Decimal {
        self.equity.max(Decimal::ZERO).min(self.allocation_usd)
    }

    fn validate(&self) -> Result<(), FillError> {
        let expected = self
            .settled_balance
            .checked_add(self.unrealized_pnl)
            .ok_or_else(|| FillError("paper account equity overflow".to_string()))?;
        if self.allocation_usd <= Decimal::ZERO || self.equity != expected {
            return Err(FillError(
                "invalid paper account basis or allocation".to_string(),
            ));
        }
        Ok(())
    }
}

/// The journal/candle/funding sources the paper venue reads.
#[async_trait]
pub trait PaperLedger: Send + Sync {
    /// The current journal-derived position (None = flat).
    async fn position(&self) -> Option<LedgerPosition>;

    /// Closed 5m candles for the window `[up_to - count*CANDLE_MS, up_to)`.
    async fn closed_candles(&self, count: usize, up_to: i64) -> Result<Vec<Candle>, FillError>;

    /// Funding-history entries in `[start, end]`.
    async fn funding_history(
        &self,
        market: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<FundingEntry>, FillError>;

    /// The last scanned cursor for a trade, if any.
    async fn last_scanned(&self, trade_id: &str) -> Option<i64>;

    /// Advance the exit cursor (monotonic).
    async fn advance_cursor(&self, trade_id: &str, candle_open: i64);

    /// The current boundary (floor of now to the 5m grid).
    fn now(&self) -> i64;

    /// Reconciled equity and allocation used for balances and execution
    /// preflight. Implementations fail closed when the journal is unresolved.
    async fn account_basis(&self) -> Result<PaperAccountBasis, FillError> {
        Err(FillError(
            "paper ledger does not expose a reconciled account basis".to_string(),
        ))
    }
}

#[derive(Debug, Default)]
struct VenueState {
    leverage: Option<f64>,
    synthetic_fills: BTreeMap<u64, fill::Fill>,
    next_order_id: u64,
    pending_entry: Option<PendingEntry>,
    exit_fills: BTreeMap<String, (ExitAttempt, Fill)>,
    pending_strategy_exit: Option<PendingStrategyExit>,
}

#[derive(Debug, Clone)]
struct PendingEntry {
    market: String,
    direction: Direction,
    quantity: f64,
    reserved_notional: Decimal,
    reserved_margin: Decimal,
    reserved_fee: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingStrategyExit {
    trade_id: String,
    signal_id: String,
    order_id: u64,
    remaining: Decimal,
    fee: Decimal,
    fill: Fill,
}

#[derive(Debug, Clone)]
struct PaperAccountFigures {
    basis: PaperAccountBasis,
    position: Option<LedgerPosition>,
    notional: Decimal,
    margin_used: Decimal,
    reserved_notional: Decimal,
    reserved_margin: Decimal,
    available_margin: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExitAttempt {
    id: String,
    trade_id: String,
    market: String,
    position_direction: Direction,
    at_ms: i64,
    risk_quantity: Option<Decimal>,
}

impl TryFrom<&StrategyExit> for ExitAttempt {
    type Error = ExchangeError;

    fn try_from(signal: &StrategyExit) -> Result<Self, Self::Error> {
        let at_ms =
            i64::try_from(signal.candle_closed_at.0).map_err(|_| ExchangeError::InvalidOrder {
                message: "invalid strategy exit timestamp".to_string(),
            })?;
        Ok(Self {
            id: signal.id(),
            trade_id: signal.trade_id.clone(),
            market: signal.market.clone(),
            position_direction: signal.position_direction,
            at_ms,
            risk_quantity: None,
        })
    }
}

/// A requested exit either filled against the book or yielded to a protective
/// trigger that must be accounted for first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaperExitOutcome {
    StrategyFill(Fill),
    ProtectionPending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaperRiskExitOutcome {
    Fill(Fill),
    ProtectionPending,
}

/// The simulated broker.
pub struct PaperVenue {
    minimum_size: Option<Decimal>,
    config: PaperConfig,
    ledger: Arc<dyn PaperLedger>,
    state: Mutex<VenueState>,
}

impl PaperVenue {
    pub fn new(config: PaperConfig, ledger: Arc<dyn PaperLedger>) -> Self {
        Self::with_order_sequence(config, ledger, 0)
    }

    /// Resume the synthetic order sequence, including IDs reserved by
    /// protection scans that did not result in fills.
    pub fn with_order_sequence(
        config: PaperConfig,
        ledger: Arc<dyn PaperLedger>,
        last_id: u64,
    ) -> Self {
        Self {
            minimum_size: None,
            config,
            ledger,
            state: Mutex::new(VenueState {
                next_order_id: last_id,
                ..VenueState::default()
            }),
        }
    }

    /// Pin the venue minimum independently of its quantity precision.
    pub fn set_minimum_size(&mut self, minimum: Decimal) -> Result<(), ExchangeError> {
        let step = to_decimal(10f64.powi(-(self.config.size_decimals as i32)));
        if step <= Decimal::ZERO
            || minimum < step
            || minimum.checked_rem(step) != Some(Decimal::ZERO)
        {
            return Err(ExchangeError::MalformedInput {
                message: "invalid paper minimum size".into(),
            });
        }
        self.minimum_size = Some(minimum);
        Ok(())
    }

    pub fn minimum_size(&self) -> Option<Decimal> {
        self.minimum_size
    }

    pub fn last_order_id(&self) -> u64 {
        self.lock().next_order_id
    }

    /// Simulate a full reduce-only IOC for a strategy decision. A partial fill
    /// leaves the remaining position protected. The caller records the fill
    /// in the journal before another close can be attempted.
    pub async fn execute_strategy_exit(
        &self,
        signal: &StrategyExit,
        quote: &MarketQuote,
    ) -> Result<PaperExitOutcome, ExchangeError> {
        self.execute_exit_attempt(ExitAttempt::try_from(signal)?, None, quote)
            .await
            .map(|fill| {
                fill.map_or(
                    PaperExitOutcome::ProtectionPending,
                    PaperExitOutcome::StrategyFill,
                )
            })
    }

    /// Continue a partial strategy exit after the journal reflects the fill.
    /// Retrying with the same preceding order ID returns the same result.
    pub async fn continue_strategy_exit(
        &self,
        signal: &StrategyExit,
        previous_order_id: u64,
        quote: &MarketQuote,
    ) -> Result<PaperExitOutcome, ExchangeError> {
        self.execute_exit_attempt(
            ExitAttempt::try_from(signal)?,
            Some(previous_order_id),
            quote,
        )
        .await
        .map(|fill| {
            fill.map_or(
                PaperExitOutcome::ProtectionPending,
                PaperExitOutcome::StrategyFill,
            )
        })
    }

    /// Restore a partial strategy exit after its fill has been committed to the
    /// journal. The caller must supply the fill reconstructed from that journal;
    /// the current ledger position must already be the recorded residual.
    pub async fn restore_strategy_exit(
        &self,
        signal: &StrategyExit,
        previous_fill: &Fill,
    ) -> Result<(), ExchangeError> {
        let invalid = || ExchangeError::InvalidOrder {
            message: "invalid journaled strategy exit recovery".to_string(),
        };
        let attempt = ExitAttempt::try_from(signal)?;
        let position = self.ledger.position().await.ok_or_else(invalid)?;
        let fee = previous_fill
            .fee
            .filter(|fee| *fee >= Decimal::ZERO)
            .ok_or_else(invalid)?;
        let id = previous_fill.client_order_id.as_ref().ok_or_else(invalid)?;
        let initial_id = signal.id();
        let continuation_prefix = format!("{initial_id}:after:");
        let valid_client_id = id.0 == initial_id
            || id
                .0
                .strip_prefix(&continuation_prefix)
                .is_some_and(|suffix| {
                    suffix
                        .parse::<u64>()
                        .is_ok_and(|prior| prior > 0 && prior < previous_fill.order_id)
                });
        if attempt.trade_id != position.trade_id
            || attempt.market != position.market
            || attempt.market != self.config.market
            || attempt.position_direction != position.direction
            || position.opened_at < 0
            || attempt.at_ms <= position.opened_at
            || attempt.at_ms > self.ledger.now()
            || !position.quantity.is_finite()
            || position.quantity <= 0.0
            || previous_fill.quantity <= Decimal::ZERO
            || previous_fill.price <= Decimal::ZERO
            || previous_fill.order_id == 0
            || !valid_client_id
        {
            return Err(invalid());
        }
        let quantity = Decimal::try_from(position.quantity).map_err(|_| invalid())?;
        let mut state = self.lock();
        if previous_fill.order_id > state.next_order_id {
            return Err(invalid());
        }
        let pending = PendingStrategyExit {
            trade_id: position.trade_id,
            signal_id: initial_id,
            order_id: previous_fill.order_id,
            remaining: quantity,
            fee,
            fill: previous_fill.clone(),
        };
        if let Some(existing) = &state.pending_strategy_exit {
            if existing == &pending {
                return Ok(());
            }
            let same_continuation = existing.trade_id == pending.trade_id
                && existing.signal_id == pending.signal_id
                && existing.order_id == pending.order_id
                && existing.fill.client_order_id == pending.fill.client_order_id
                && existing.fill.price == pending.fill.price
                && existing.fill.quantity == pending.fill.quantity
                && existing.fill.realized_pnl == pending.fill.realized_pnl
                && quantity < existing.remaining;
            let journaled_risk = existing.trade_id == pending.trade_id
                && existing
                    .signal_id
                    .starts_with(&format!("{}:risk-exit:", pending.trade_id));
            if !(same_continuation || journaled_risk) || quantity > existing.remaining {
                return Err(invalid());
            }
        }
        state.pending_strategy_exit = Some(pending);
        state
            .exit_fills
            .insert(id.0.clone(), (attempt, previous_fill.clone()));
        Ok(())
    }

    /// Simulate a risk decision against the closing side of the book. Each
    /// action is idempotent and a preceding protective trigger has priority.
    pub async fn execute_risk_exit(
        &self,
        request: &RiskExit,
        quote: &MarketQuote,
    ) -> Result<PaperRiskExitOutcome, ExchangeError> {
        if request.decision_id.is_empty() || request.quantity <= Decimal::ZERO {
            return Err(ExchangeError::InvalidOrder {
                message: "invalid paper risk exit request".to_string(),
            });
        }
        self.execute_exit_attempt(
            ExitAttempt {
                id: request.id(),
                trade_id: request.trade_id.clone(),
                market: request.market.clone(),
                position_direction: request.position_direction,
                at_ms: request.decided_at_ms,
                risk_quantity: Some(request.quantity),
            },
            None,
            quote,
        )
        .await
        .map(|fill| {
            fill.map_or(
                PaperRiskExitOutcome::ProtectionPending,
                PaperRiskExitOutcome::Fill,
            )
        })
    }

    async fn execute_exit_attempt(
        &self,
        signal: ExitAttempt,
        previous_order_id: Option<u64>,
        quote: &MarketQuote,
    ) -> Result<Option<Fill>, ExchangeError> {
        let signal_id = signal.id.clone();
        let id = previous_order_id
            .map(|order_id| format!("{signal_id}:after:{order_id}"))
            .unwrap_or_else(|| signal_id.clone());
        let invalid = |message: &str| ExchangeError::InvalidOrder {
            message: message.to_string(),
        };
        if let Some(record) = self.lock().exit_fills.get(&id) {
            return replay_exit(record, &signal);
        }
        let closed_at = signal.at_ms;
        let position = self
            .ledger
            .position()
            .await
            .ok_or_else(|| invalid("strategy exit requires an open position"))?;
        let protection_boundary = self.ledger.now() / CANDLE_MS * CANDLE_MS;
        let is_risk = signal.risk_quantity.is_some();
        // Risk decisions can occur on fresh event observations strictly
        // between five-minute protection boundaries, but never in the future
        // relative to the venue clock. Strategy exits still close on their
        // configured protection candle boundary.
        let time_valid = if is_risk {
            closed_at <= self.ledger.now()
        } else {
            closed_at <= protection_boundary
        };
        if signal.trade_id != position.trade_id
            || signal.market != position.market
            || signal.market != self.config.market
            || signal.position_direction != position.direction
            || position.opened_at < 0
            || closed_at <= position.opened_at
            || !time_valid
            || (!is_risk
                && previous_order_id.is_none()
                && position
                    .protection_evaluated_through
                    .is_some_and(|through| closed_at <= through))
            || position.stop_client_order_id.is_empty()
            || !position.stop.is_finite()
            || position.stop <= 0.0
            || (position.target.is_some() != position.target_client_order_id.is_some())
            || !position.quantity.is_finite()
            || position.quantity <= 0.0
        {
            return Err(invalid(
                "strategy exit does not match the current paper position",
            ));
        }
        if strategy_exit_pending(
            &self.lock(),
            &position.trade_id,
            to_decimal(position.quantity),
        ) {
            return Err(invalid("previous paper exit is pending journal accounting"));
        }

        let protective_cutoff = if is_risk { Some(signal.at_ms) } else { None };
        if self
            .protective_fill(&position, true, protective_cutoff)
            .await
            .map_err(|e| invalid(&e.0))?
            .is_some()
        {
            return Ok(None);
        }
        if self.ledger.position().await.as_ref() != Some(&position) {
            return Err(invalid(
                "paper position changed during strategy exit evaluation",
            ));
        }
        let mut state = self.lock();
        if let Some(record) = state.exit_fills.get(&id) {
            return replay_exit(record, &signal);
        }
        let quantity = to_decimal(position.quantity);
        if strategy_exit_pending(&state, &position.trade_id, quantity) {
            return Err(invalid("previous paper exit is pending journal accounting"));
        }
        if let Some(previous_id) = previous_order_id {
            if !state.pending_strategy_exit.as_ref().is_some_and(|pending| {
                pending.trade_id == position.trade_id
                    && pending.signal_id == signal_id
                    && pending.order_id == previous_id
                    && pending.remaining >= quantity
            }) {
                return Err(invalid(
                    "strategy exit continuation does not match the recorded residual",
                ));
            }
            if let Some(pending) = state.pending_strategy_exit.as_mut() {
                pending.remaining = quantity;
            }
        }
        let order_id = state
            .next_order_id
            .checked_add(1)
            .ok_or_else(|| invalid("paper order IDs exhausted"))?;
        let close_direction = match signal.position_direction {
            Direction::Long => Direction::Short,
            Direction::Short => Direction::Long,
        };
        let requested_size = match signal.risk_quantity {
            Some(requested) if requested > quantity => {
                return Err(invalid("risk exit exceeds current paper position"));
            }
            Some(requested) => requested.as_f64(),
            None => position.quantity,
        };
        let fill_quote = self.to_fill_quote(quote, &position.market);
        if fill_quote.bid <= 0.0 || fill_quote.ask <= fill_quote.bid {
            return Err(invalid("paper strategy exit requires a valid book quote"));
        }
        let depth = match close_direction {
            Direction::Long => fill_quote.ask_size,
            Direction::Short => fill_quote.bid_size,
        };
        let order_quantity = domain::quantity::quantize_quantity(
            requested_size.min(depth),
            position
                .size_decimals
                .ok_or_else(|| invalid("paper position is missing size precision"))?,
        )
        .map_err(|e| invalid(&e.0))?;
        if depth <= 0.0 || order_quantity <= 0.0 {
            return Err(invalid("no executable depth for the paper strategy exit"));
        }
        let mut fill = fill::execute_ioc(
            close_direction,
            &fill_quote,
            order_quantity,
            self.slippage_rate(),
            self.fee_rate(),
            order_id,
            id.clone(),
        )
        .map_err(|e| invalid(&e.0))?;
        let filled_quantity = to_decimal(fill.quantity);
        let price = to_decimal(fill.price);
        let entry_price = to_decimal(position.entry_price);
        let fee = Decimal::try_from(fill.fee).map_err(|_| invalid("invalid paper exit fee"))?;
        if filled_quantity <= Decimal::ZERO
            || price <= Decimal::ZERO
            || entry_price <= Decimal::ZERO
        {
            return Err(invalid("invalid paper exit fill"));
        }
        let price_change = match position.direction {
            Direction::Long => price.checked_sub(entry_price),
            Direction::Short => entry_price.checked_sub(price),
        };
        let realized_pnl = price_change
            .and_then(|diff| diff.checked_mul(filled_quantity))
            .ok_or_else(|| invalid("paper exit P&L is out of range"))?;
        let remaining = quantity
            .checked_sub(filled_quantity)
            .filter(|remaining| *remaining >= Decimal::ZERO)
            .ok_or_else(|| invalid("paper exit quantity exceeds the position"))?;
        let result = Fill {
            order_id,
            client_order_id: Some(ClientOrderId::new(id.clone())),
            price,
            quantity: filled_quantity,
            fee: Some(fee),
            realized_pnl: Some(realized_pnl),
        };
        state.next_order_id = order_id;
        state.pending_strategy_exit = Some(PendingStrategyExit {
            trade_id: position.trade_id,
            signal_id,
            order_id,
            remaining,
            fee,
            fill: result.clone(),
        });
        fill.realized_pnl = Some(realized_pnl.as_f64());
        state.synthetic_fills.insert(order_id, fill);
        state.exit_fills.insert(id, (signal, result.clone()));
        Ok(Some(result))
    }

    /// The ledger holds the last entry, so its reservation ends here. Waiting
    /// for a read that sees the position would keep the margin reserved after
    /// a trade that closes before any such read.
    pub fn entry_recorded(&self) {
        self.lock().pending_entry = None;
    }

    fn fee_rate(&self) -> f64 {
        self.config.fee_bps / 10_000.0
    }

    /// The same simulated book limit used by both entry and risk IOC fills.
    pub fn ioc_limit(
        &self,
        market: &str,
        direction: Direction,
        quote: &MarketQuote,
    ) -> Option<Decimal> {
        Decimal::try_from(fill::ioc_limit(
            direction,
            &self.to_fill_quote(quote, market),
            self.slippage_rate(),
        ))
        .ok()
    }

    fn slippage_rate(&self) -> f64 {
        self.config.slippage_bps / 10_000.0
    }

    fn exit_slippage_rate(&self) -> f64 {
        self.config.exit_slippage_bps / 10_000.0
    }

    fn lock(&self) -> MutexGuard<'_, VenueState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The scan for a protective trigger, with chunked reads and the cursor.
    async fn protective_fill(
        &self,
        position: &LedgerPosition,
        require_complete: bool,
        cutoff_ms: Option<i64>,
    ) -> Result<Option<ProtectiveFill>, FillError> {
        let cutoff = cutoff_ms.unwrap_or_else(|| self.ledger.now());
        let boundary = cutoff / CANDLE_MS * CANDLE_MS;
        let entry_candle_open = position.opened_at / CANDLE_MS * CANDLE_MS;
        let scanned_until = self.ledger.last_scanned(&position.trade_id).await;
        let mut open = match scanned_until {
            None => entry_candle_open,
            Some(scanned) => entry_candle_open.max(scanned + CANDLE_MS),
        };

        while open < boundary {
            let count = ((boundary - open) / CANDLE_MS).min(MAX_SCAN_BARS as i64) as usize;
            let candles = self
                .ledger
                .closed_candles(count, open + count as i64 * CANDLE_MS)
                .await?;
            if require_complete
                && (candles.len() != count
                    || candles.iter().enumerate().any(|(index, candle)| {
                        let expected_open = open + index as i64 * CANDLE_MS;
                        candle.open_time != expected_open
                            || candle.close_time != expected_open + CANDLE_MS
                            || ![candle.open, candle.high, candle.low, candle.close]
                                .into_iter()
                                .all(|price| price.is_finite() && price > 0.0)
                            || candle.low > candle.open.min(candle.close)
                            || candle.high < candle.open.max(candle.close)
                    }))
            {
                return Err(FillError("Incomplete paper protection history".to_string()));
            }

            let mut last_scanned: Option<i64> = None;
            for candle in &candles {
                if candle.open_time < open || candle.open_time >= boundary {
                    continue;
                }
                last_scanned = Some(candle.open_time);
                if let Some(through) = position.protection_evaluated_through {
                    if candle.close_time <= through {
                        continue;
                    }
                }
                if let Some(fill) = fill::trigger_fill(
                    position,
                    candle,
                    self.exit_slippage_rate(),
                    self.fee_rate(),
                    self.config.partial_exit_ratio,
                    self.alloc_order_id()?,
                )? {
                    return Ok(Some(fill));
                }
            }
            match last_scanned {
                None => break,
                Some(scanned) => open = scanned + CANDLE_MS,
            }
            let settled = last_scanned
                .map(|scanned| scanned.min(boundary - (REVISABLE_CANDLES as i64 + 1) * CANDLE_MS))
                .unwrap_or(0);
            if settled >= entry_candle_open
                && (scanned_until.is_none() || settled > scanned_until.unwrap_or(0))
            {
                self.ledger
                    .advance_cursor(&position.trade_id, settled)
                    .await;
            }
        }
        Ok(None)
    }

    async fn funding(
        &self,
        position: &LedgerPosition,
        start_time: i64,
        end_time: i64,
    ) -> Result<Vec<FundingCharge>, FillError> {
        let from = start_time.max(position.opened_at);
        if from > end_time {
            return Ok(Vec::new());
        }
        let history = self
            .ledger
            .funding_history(&position.market, from, end_time)
            .await?;
        let sign = if position.direction == Direction::Long {
            1.0
        } else {
            -1.0
        };
        let candles = self.settlement_candles(from, end_time).await?;
        let mut charges = Vec::new();
        for entry in history {
            if entry.time < from || entry.time > end_time {
                continue;
            }
            let price = match price_at(&candles, entry.time) {
                Some(price) => price,
                None => {
                    return Err(FillError(
                        "Funding settlement candle is unavailable".to_string(),
                    ))
                }
            };
            if !entry.funding_rate.is_finite() {
                return Err(FillError(
                    "Invalid funding rate from Hyperliquid".to_string(),
                ));
            }
            let amount = position.quantity * price * entry.funding_rate * sign;
            if !amount.is_finite() || entry.time <= 0 {
                return Err(FillError(
                    "Invalid funding charge from Hyperliquid".to_string(),
                ));
            }
            charges.push(FundingCharge {
                timestamp: entry.time,
                amount,
            });
        }
        Ok(charges)
    }

    async fn settlement_candles(
        &self,
        start_time: i64,
        end_time: i64,
    ) -> Result<Vec<Candle>, FillError> {
        let first_open = start_time / CANDLE_MS * CANDLE_MS;
        let boundary = end_time / CANDLE_MS * CANDLE_MS;
        let mut candles = Vec::new();
        let mut open = first_open;
        while open < boundary {
            let count = ((boundary - open) / CANDLE_MS).min(MAX_SCAN_BARS as i64) as usize;
            let mut batch = self
                .ledger
                .closed_candles(count, open + count as i64 * CANDLE_MS)
                .await?;
            candles.append(&mut batch);
            open += count as i64 * CANDLE_MS;
        }
        Ok(candles)
    }

    fn alloc_order_id(&self) -> Result<u64, FillError> {
        let mut state = self.lock();
        let id = state
            .next_order_id
            .checked_add(1)
            .ok_or_else(|| FillError("paper order IDs exhausted".into()))?;
        state.next_order_id = id;
        Ok(id)
    }

    fn to_fill_quote(&self, quote: &MarketQuote, market: &str) -> fill::MarketQuote {
        fill::MarketQuote {
            market: market.to_string(),
            size_decimals: Some(self.config.size_decimals),
            timestamp: 0,
            bid: quote.bid.as_f64(),
            ask: quote.ask.as_f64(),
            bid_size: quote.bid_size.as_f64(),
            ask_size: quote.ask_size.as_f64(),
            bid_levels: quote.bid_levels.as_ref().map(|levels| {
                levels
                    .iter()
                    .map(|level| fill::BookLevel {
                        price: level.price.as_f64(),
                        size: level.size.as_f64(),
                    })
                    .collect()
            }),
            ask_levels: quote.ask_levels.as_ref().map(|levels| {
                levels
                    .iter()
                    .map(|level| fill::BookLevel {
                        price: level.price.as_f64(),
                        size: level.size.as_f64(),
                    })
                    .collect()
            }),
        }
    }
}

fn replay_exit(
    (previous_signal, fill): &(ExitAttempt, Fill),
    signal: &ExitAttempt,
) -> Result<Option<Fill>, ExchangeError> {
    if previous_signal != signal {
        return Err(ExchangeError::InvalidOrder {
            message: "paper exit ID was already used for a different action".to_string(),
        });
    }
    Ok(Some(fill.clone()))
}

fn strategy_exit_pending(state: &VenueState, trade_id: &str, quantity: Decimal) -> bool {
    state
        .pending_strategy_exit
        .as_ref()
        .is_some_and(|pending| pending.trade_id == trade_id && quantity > pending.remaining)
}

fn to_decimal(value: f64) -> Decimal {
    Decimal::try_from(value).unwrap_or_default()
}

fn price_at(candles: &[Candle], time: i64) -> Option<f64> {
    let mut price = None;
    for candle in candles {
        if candle.close_time > time {
            break;
        }
        price = Some(candle.close);
    }
    price
}

impl exchange_port::PaperExecution for PaperVenue {
    fn market(&self) -> &str {
        &self.config.market
    }
}

impl PaperVenue {
    async fn execute_ioc_inner(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, ExchangeError> {
        if let Some(minimum) = self.minimum_size.filter(|_| !reduce_only) {
            let price = if direction == Direction::Long {
                quote.ask
            } else {
                quote.bid
            };
            if quantity < minimum
                || quantity.trunc_with_scale(self.config.size_decimals.into()) != quantity
                || quantity
                    .checked_mul(price)
                    .is_none_or(|value| value < to_decimal(self.config.min_order_value_usd))
            {
                return Err(ExchangeError::InvalidOrder {
                    message: "invalid paper entry size or notional".into(),
                });
            }
        }
        let fill_quote = self.to_fill_quote(quote, &symbol.market);
        let quantity = quantity.as_f64();
        let order_id = self
            .alloc_order_id()
            .map_err(|e| ExchangeError::InvalidOrder { message: e.0 })?;
        let synthetic = fill::execute_ioc(
            direction,
            &fill_quote,
            quantity,
            self.slippage_rate(),
            self.fee_rate(),
            order_id,
            client_order_id.0.clone(),
        )
        .map_err(|e| ExchangeError::InvalidOrder { message: e.0 })?;
        let price = to_checked_decimal(synthetic.price, "paper entry price")?;
        let filled_quantity = to_checked_decimal(synthetic.quantity, "paper entry quantity")?;
        let fee = to_checked_decimal(synthetic.fee, "paper entry fee")?;
        let notional = price
            .checked_mul(filled_quantity)
            .ok_or_else(paper_overflow)?;
        let leverage = {
            let state = self.lock();
            state.leverage.unwrap_or(self.config.leverage).max(1.0)
        };
        let leverage = to_checked_decimal(leverage, "paper leverage")?;
        let required_margin = notional.checked_div(leverage).ok_or_else(paper_overflow)?;
        if !reduce_only {
            let available = self.account_figures().await?.available_margin;
            let required = required_margin
                .checked_add(fee)
                .ok_or_else(paper_overflow)?;
            if required > available {
                return Err(ExchangeError::InsufficientMargin {
                    message: format!(
                        "paper entry requires {required} margin and fees but only {available} is available"
                    ),
                });
            }
        }
        let mut state = self.lock();
        state.synthetic_fills.insert(order_id, synthetic.clone());
        if reduce_only {
            state.pending_entry = None;
        } else {
            state.pending_entry = Some(PendingEntry {
                market: symbol.market.clone(),
                direction,
                quantity: synthetic.quantity,
                reserved_notional: notional,
                reserved_margin: required_margin,
                reserved_fee: fee,
            });
        }

        Ok(Fill {
            order_id: synthetic.order_id,
            client_order_id: Some(client_order_id),
            price,
            quantity: filled_quantity,
            fee: Some(fee),
            realized_pnl: None,
        })
    }
}

impl PaperVenue {
    async fn place_protection_orders_inner(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        _size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, ExchangeError> {
        let invalid = || ExchangeError::InvalidOrder {
            message: "invalid paper protection request".to_string(),
        };
        if symbol.market != self.config.market
            || quantity <= Decimal::ZERO
            || request.stop.price <= Decimal::ZERO
            || request.target.as_ref().is_some_and(|target| {
                target.price <= Decimal::ZERO
                    || match direction {
                        Direction::Long => target.price <= request.stop.price,
                        Direction::Short => target.price >= request.stop.price,
                    }
            })
        {
            return Err(invalid());
        }
        let ids = ProtectionOrderIds {
            stop: request
                .stop
                .client_order_id
                .unwrap_or_else(|| ClientOrderId::new(format!("{trade_id}:stop"))),
            target: request.target.map(|target| {
                target
                    .client_order_id
                    .unwrap_or_else(|| ClientOrderId::new(format!("{trade_id}:target")))
            }),
        };
        if ids.stop.0.is_empty()
            || ids
                .target
                .as_ref()
                .is_some_and(|id| id.0.is_empty() || *id == ids.stop)
        {
            return Err(invalid());
        }
        Ok(ids)
    }
}

#[async_trait]
impl ExecutionClient for PaperVenue {
    fn broker_name(&self) -> &'static str {
        "paper"
    }

    async fn prepare_market(
        &self,
        symbol: &Symbol,
        leverage: Decimal,
    ) -> Result<u8, ExchangeError> {
        if leverage < Decimal::ONE
            || !leverage.fract().is_zero()
            || leverage > to_decimal(self.config.leverage)
            || (symbol.product == "spot" && leverage != Decimal::ONE)
        {
            return Err(ExchangeError::InvalidOrder {
                message: "invalid paper leverage".into(),
            });
        }
        self.lock().leverage = Some(leverage.as_f64());
        Ok(self.config.size_decimals)
    }

    async fn available_usd(&self) -> Result<Decimal, ExchangeError> {
        Ok(self.account_figures().await?.available_margin)
    }

    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError> {
        let position = self.ledger.position().await;
        match position {
            Some(position) => {
                let pending = {
                    let mut state = self.lock();
                    state.pending_entry = None;
                    state.pending_strategy_exit.clone()
                };
                let signed = if position.direction == Direction::Long {
                    1.0
                } else {
                    -1.0
                };
                if let Some(pending) = pending {
                    if pending.trade_id == position.trade_id
                        && to_decimal(position.quantity) > pending.remaining
                    {
                        return Ok(if signed > 0.0 {
                            pending.remaining
                        } else {
                            -pending.remaining
                        });
                    }
                }
                if let Some(fill) = self
                    .protective_fill(&position, false, None)
                    .await
                    .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?
                {
                    let remaining = position.quantity - fill.sz;
                    let size_decimals =
                        position
                            .size_decimals
                            .ok_or_else(|| ExchangeError::MalformedInput {
                                message: "paper position is missing size precision".to_string(),
                            })?;
                    let tolerance = quantity_tolerance(size_decimals);
                    if remaining <= tolerance {
                        return Ok(Decimal::ZERO);
                    }
                    return Ok(to_decimal(remaining * signed));
                }
                Ok(to_decimal(position.quantity * signed))
            }
            None => {
                let pending = self.lock().pending_entry.clone();
                if let Some(pending) = pending {
                    if pending.market == symbol.market {
                        let signed = if pending.direction == Direction::Long {
                            1.0
                        } else {
                            -1.0
                        };
                        return Ok(to_decimal(pending.quantity * signed));
                    }
                }
                Ok(Decimal::ZERO)
            }
        }
    }

    async fn get_account_state(&self) -> Result<AccountState, ExchangeError> {
        let figures = self.account_figures().await?;
        let open_positions = figures
            .position
            .as_ref()
            .map(|position| Position {
                symbol: Symbol::from(position.market.clone()),
                direction: position.direction,
                quantity: to_decimal(position.quantity),
                average_entry: to_decimal(position.entry_price),
                mark_price: to_decimal(position.entry_price),
                liquidation_price: None,
            })
            .into_iter()
            .collect();
        Ok(AccountState {
            equity: figures.basis.equity,
            available_margin: figures.available_margin,
            used_margin: figures
                .margin_used
                .checked_add(figures.reserved_margin)
                .ok_or_else(paper_overflow)?,
            withdrawable: figures.available_margin,
            unrealized_pnl: figures.basis.unrealized_pnl,
            open_positions,
        })
    }

    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError> {
        let Some(position) = self.ledger.position().await else {
            return Ok(Vec::new());
        };
        Ok(vec![Position {
            symbol: Symbol::from(position.market.clone()),
            direction: position.direction,
            quantity: to_decimal(position.quantity),
            average_entry: to_decimal(position.entry_price),
            mark_price: to_decimal(position.entry_price),
            liquidation_price: None,
        }])
    }

    async fn get_instrument_info(&self, _symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError> {
        Ok(InstrumentInfo {
            tick_size: to_decimal(self.config.tick_size),
            step_size: to_decimal(10f64.powi(-(self.config.size_decimals as i32))),
            size_decimals: self.config.size_decimals,
            min_order_size: self
                .minimum_size
                .unwrap_or_else(|| to_decimal(10f64.powi(-(self.config.size_decimals as i32)))),
            max_leverage: to_decimal(self.config.leverage),
            min_order_value_usd: to_decimal(self.config.min_order_value_usd),
        })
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
        // A simulated failure applies nothing, so it is always a refusal.
        self.execute_ioc_inner(
            symbol,
            direction,
            quote,
            quantity,
            reduce_only,
            client_order_id,
        )
        .await
        .map_err(WriteError::Refused)
    }

    async fn order_fills(
        &self,
        order_id: u64,
        _client_order_id: ClientOrderId,
        _start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError> {
        let state = self.lock();
        if let Some((_, fill)) = state
            .exit_fills
            .values()
            .find(|(_, fill)| fill.order_id == order_id)
        {
            return Ok(FillTotals {
                order_id,
                price: fill.price,
                quantity: fill.quantity,
                fee: fill.fee.unwrap_or_default(),
            });
        }
        let fill = state
            .synthetic_fills
            .get(&order_id)
            .cloned()
            .ok_or_else(|| ExchangeError::InvalidOrder {
                message: format!("no paper fill for order {order_id}"),
            })?;
        Ok(FillTotals {
            order_id,
            price: to_decimal(fill.price),
            quantity: to_decimal(fill.quantity),
            fee: to_decimal(fill.fee),
        })
    }

    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        _start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError> {
        let state = self.lock();
        if let Some((_, fill)) = state.exit_fills.get(&client_order_id.0) {
            return Ok(Some(ClientOrderFill {
                fill_ids: Vec::new(),
                client_order_id,
                order_ids: vec![fill.order_id],
                price: fill.price,
                quantity: fill.quantity,
                fee: fill.fee.unwrap_or_default(),
                realized_pnl: fill.realized_pnl,
                last_filled_at: None,
            }));
        }
        let matching: Vec<(u64, fill::Fill)> = state
            .synthetic_fills
            .iter()
            .filter(|(_, fill)| fill.client_order_id == client_order_id.0)
            .map(|(id, fill)| (*id, fill.clone()))
            .collect();
        if matching.is_empty() {
            return Ok(None);
        }
        let mut quantity = 0.0;
        let mut notional = 0.0;
        let mut fee = 0.0;
        let mut order_ids = Vec::new();
        for (id, fill) in &matching {
            order_ids.push(*id);
            quantity += fill.quantity;
            notional += fill.price * fill.quantity;
            fee += fill.fee;
        }
        let price = if quantity > 0.0 {
            notional / quantity
        } else {
            0.0
        };
        Ok(Some(ClientOrderFill {
            fill_ids: Vec::new(),
            client_order_id,
            order_ids,
            price: to_decimal(price),
            quantity: to_decimal(quantity),
            fee: to_decimal(fee),
            realized_pnl: None,
            last_filled_at: None,
        }))
    }

    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError> {
        let Some(position) = self.ledger.position().await else {
            return Ok(Vec::new());
        };
        if position.market != symbol.market {
            return Ok(Vec::new());
        }
        let side = if position.direction == Direction::Long {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let target = position
            .target
            .zip(position.target_client_order_id.as_ref());
        let mut orders = Vec::new();
        for (index, (price, cloid)) in
            std::iter::once((position.stop, &position.stop_client_order_id))
                .chain(target)
                .enumerate()
        {
            orders.push(OpenOrderSnapshot {
                client_order_id: ClientOrderId::new(cloid.clone()),
                order_id: index as u64 + 1,
                coin: position.market.clone(),
                side,
                size: to_decimal(position.quantity),
                reduce_only: true,
                is_trigger: true,
                trigger_price: Some(to_decimal(price)),
                is_position_tpsl: true,
            });
        }
        Ok(orders)
    }

    async fn place_protection_orders(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        request: ProtectionRequest,
        _size_decimals: u8,
        trade_id: &str,
    ) -> Result<ProtectionOrderIds, WriteError> {
        // A simulated failure applies nothing, so it is always a refusal.
        self.place_protection_orders_inner(
            symbol,
            direction,
            quantity,
            request,
            _size_decimals,
            trade_id,
        )
        .await
        .map_err(WriteError::Refused)
    }

    async fn protective_fills(
        &self,
        symbol: &Symbol,
        _start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ModelProtectiveFill>, ExchangeError> {
        let Some(position) = self.ledger.position().await else {
            return Ok(Vec::new());
        };
        if position.market != symbol.market {
            return Ok(Vec::new());
        }
        if strategy_exit_pending(
            &self.lock(),
            &position.trade_id,
            to_decimal(position.quantity),
        ) {
            return Err(ExchangeError::Ambiguous {
                message: "paper strategy exit is pending journal accounting".to_string(),
            });
        }
        let relevant = client_order_ids.iter().any(|cid| {
            cid.0 == position.stop_client_order_id
                || position.target_client_order_id.as_ref() == Some(&cid.0)
        });
        if !relevant {
            return Ok(Vec::new());
        }
        let fill = self
            .protective_fill(&position, false, None)
            .await
            .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?;
        fill.map(model_protective_fill)
            .transpose()
            .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?
            .into_iter()
            .map(Ok)
            .collect()
    }

    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<ModelFundingCharge>, ExchangeError> {
        let Some(position) = self.ledger.position().await else {
            return Ok(Vec::new());
        };
        if position.market != symbol.market {
            return Ok(Vec::new());
        }
        let charges = self
            .funding(&position, start_time.0 as i64, end_time.0 as i64)
            .await
            .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?;
        Ok(charges
            .into_iter()
            .map(|c| ModelFundingCharge {
                charge_time: Timestamp(c.timestamp as u64),
                amount: to_decimal(c.amount),
            })
            .collect())
    }

    async fn cancel_order(
        &self,
        _symbol: &Symbol,
        _order_id: &OrderId,
    ) -> Result<(), ExchangeError> {
        // Simulated triggers are derived from the journal; nothing to cancel.
        Ok(())
    }

    async fn cancel_by_client_order_ids(
        &self,
        _symbol: &Symbol,
        _client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError> {
        Ok(())
    }

    async fn cancel_all_orders(&self, _symbol: Option<&Symbol>) -> Result<(), ExchangeError> {
        Ok(())
    }

    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError> {
        let figures = self.account_figures().await?;
        Ok(AccountSnapshot {
            account_value: figures.basis.equity,
            margin_used: figures
                .margin_used
                .checked_add(figures.reserved_margin)
                .ok_or_else(paper_overflow)?,
            notional: figures
                .notional
                .checked_add(figures.reserved_notional)
                .ok_or_else(paper_overflow)?,
            unrealized_pnl: figures.basis.unrealized_pnl,
            open_positions: if figures.position.is_some() { 1 } else { 0 },
            as_of: figures.basis.as_of,
            source: AccountSource::Journal,
        })
    }
}

impl PaperVenue {
    async fn account_figures(&self) -> Result<PaperAccountFigures, ExchangeError> {
        let basis = self
            .ledger
            .account_basis()
            .await
            .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?;
        basis
            .validate()
            .map_err(|e| ExchangeError::MalformedInput { message: e.0 })?;
        let position = self.ledger.position().await;
        let (leverage, pending_entry, pending_exit_fee) = {
            let mut state = self.lock();
            let leverage = state.leverage.unwrap_or(self.config.leverage).max(1.0);
            if position.is_some() {
                state.pending_entry = None;
            }
            let entry = if position.is_none() {
                state.pending_entry.clone()
            } else {
                None
            };
            let exit_fee = match (&state.pending_strategy_exit, &position) {
                (Some(pending), Some(current))
                    if pending.trade_id == current.trade_id
                        && to_decimal(current.quantity) > pending.remaining =>
                {
                    pending.fee
                }
                _ => Decimal::ZERO,
            };
            (leverage, entry, exit_fee)
        };
        let leverage = to_checked_decimal(leverage, "paper leverage")?;
        let notional = match &position {
            Some(position) => to_checked_decimal(position.quantity, "paper position quantity")?
                .checked_mul(to_checked_decimal(
                    position.entry_price,
                    "paper position entry price",
                )?)
                .ok_or_else(paper_overflow)?,
            None => Decimal::ZERO,
        };
        let margin_used = notional.checked_div(leverage).ok_or_else(paper_overflow)?;
        let reserved_notional = pending_entry
            .as_ref()
            .map(|entry| entry.reserved_notional)
            .unwrap_or(Decimal::ZERO);
        let reserved_margin = pending_entry
            .as_ref()
            .map(|entry| entry.reserved_margin)
            .unwrap_or(Decimal::ZERO);
        let entry_fee = pending_entry
            .as_ref()
            .map(|entry| entry.reserved_fee)
            .unwrap_or(Decimal::ZERO);
        let reserved_fee = entry_fee
            .checked_add(pending_exit_fee)
            .ok_or_else(paper_overflow)?;
        let committed = margin_used
            .checked_add(reserved_margin)
            .and_then(|value| value.checked_add(reserved_fee))
            .ok_or_else(paper_overflow)?;
        let available_margin = basis
            .operating_capital()
            .checked_sub(committed)
            .ok_or_else(paper_overflow)?
            .max(Decimal::ZERO);
        Ok(PaperAccountFigures {
            basis,
            position,
            notional,
            margin_used,
            reserved_notional,
            reserved_margin,
            available_margin,
        })
    }
}

fn paper_overflow() -> ExchangeError {
    ExchangeError::MalformedInput {
        message: "paper account arithmetic overflow".to_string(),
    }
}

fn to_checked_decimal(value: f64, label: &str) -> Result<Decimal, ExchangeError> {
    if !value.is_finite() {
        return Err(ExchangeError::MalformedInput {
            message: format!("invalid {label}"),
        });
    }
    Decimal::try_from(value).map_err(|_| ExchangeError::MalformedInput {
        message: format!("invalid {label}"),
    })
}

fn to_millis(value: i64, label: &str) -> Result<TimestampMs, FillError> {
    u64::try_from(value)
        .map(TimestampMs)
        .map_err(|_| FillError(format!("invalid paper {label}")))
}

fn model_protective_fill(fill: ProtectiveFill) -> Result<ModelProtectiveFill, FillError> {
    if fill.price_source != "trade_ohlc" {
        return Err(FillError(
            "paper protective fill has an unknown price source".to_string(),
        ));
    }
    let price = |value: f64, label: &str| -> Result<Decimal, FillError> {
        if !value.is_finite() || value <= 0.0 {
            return Err(FillError(format!("invalid paper {label}")));
        }
        Decimal::try_from(value).map_err(|_| FillError(format!("invalid paper {label}")))
    };
    let candle = fill.trigger_candle;
    if candle.open_time >= candle.close_time
        || !candle.open.is_finite()
        || !candle.high.is_finite()
        || !candle.low.is_finite()
        || !candle.close.is_finite()
        || candle.open <= 0.0
        || candle.high <= 0.0
        || candle.low <= 0.0
        || candle.close <= 0.0
        || candle.low > candle.open.min(candle.close)
        || candle.high < candle.open.max(candle.close)
        || fill.time != candle.close_time
    {
        return Err(FillError(
            "invalid paper trigger candle provenance".to_string(),
        ));
    }
    let open_time = to_millis(candle.open_time, "trigger candle open time")?;
    let close_time = to_millis(candle.close_time, "trigger candle close time")?;
    Ok(ModelProtectiveFill {
        tid: fill.tid,
        client_order_id: ClientOrderId::new(fill.cloid),
        order_id: fill.oid,
        price: price(fill.px, "protective fill price")?,
        size: price(fill.sz, "protective fill size")?,
        fee: to_checked_decimal(fill.fee, "protective fill fee")
            .map_err(|e| FillError(e.message().to_string()))?,
        closed_pnl: to_checked_decimal(fill.closed_pnl, "protective fill P&L")
            .map_err(|e| FillError(e.message().to_string()))?,
        time: Timestamp(close_time.0),
        price_source: ExitPriceSource::TradeOhlc,
        trigger_candle: Some(CandleSnapshot {
            market: MarketId(fill.coin),
            timeframe: Timeframe("5m".to_string()),
            open_time,
            close_time,
            open: price(candle.open, "trigger candle open")?,
            high: price(candle.high, "trigger candle high")?,
            low: price(candle.low, "trigger candle low")?,
            close: price(candle.close, "trigger candle close")?,
            volume: Decimal::ZERO,
            source: PriceSource("paper_ohlc".to_string()),
            observed_at: close_time,
        }),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn basis(equity: i64, allocation: i64) -> PaperAccountBasis {
        PaperAccountBasis::new(
            Timestamp(1_800_000_000_000),
            Decimal::from(equity),
            Decimal::ZERO,
            Decimal::from(equity),
            Decimal::from(allocation),
        )
        .unwrap()
    }

    struct TestLedger {
        position: Mutex<Option<LedgerPosition>>,
        candles: Vec<Candle>,
        basis: PaperAccountBasis,
    }

    #[async_trait]
    impl PaperLedger for TestLedger {
        async fn position(&self) -> Option<LedgerPosition> {
            self.position.lock().unwrap().clone()
        }

        async fn account_basis(&self) -> Result<PaperAccountBasis, FillError> {
            Ok(self.basis)
        }

        async fn closed_candles(&self, count: usize, up_to: i64) -> Result<Vec<Candle>, FillError> {
            let from = up_to - count as i64 * CANDLE_MS;
            Ok(self
                .candles
                .iter()
                .filter(|bar| bar.open_time >= from && bar.close_time <= up_to)
                .copied()
                .collect())
        }

        async fn funding_history(
            &self,
            _market: &str,
            _start: i64,
            _end: i64,
        ) -> Result<Vec<FundingEntry>, FillError> {
            Ok(Vec::new())
        }

        async fn last_scanned(&self, _trade_id: &str) -> Option<i64> {
            None
        }

        async fn advance_cursor(&self, _trade_id: &str, _candle_open: i64) {}

        fn now(&self) -> i64 {
            1_800_000_000_000
        }
    }

    fn config() -> PaperConfig {
        PaperConfig {
            market: "BTC".to_string(),
            size_decimals: 5,
            capital_usd: 10_000.0,
            leverage: 1.0,
            fee_bps: 4.5,
            slippage_bps: 2.0,
            exit_slippage_bps: 2.0,
            partial_exit_ratio: 1.0,
            tick_size: 0.1,
            min_order_value_usd: 10.0,
        }
    }

    #[tokio::test]
    async fn minimum_size_is_independent_of_step_and_checked_before_allocating_an_entry() {
        let mut venue = PaperVenue::new(
            config(),
            Arc::new(TestLedger {
                position: Mutex::new(None),
                candles: Vec::new(),
                basis: basis(10_000, 10_000),
            }),
        );
        let symbol = Symbol::from("BTC");
        let minimum = Decimal::new(2, 1);
        assert!(venue.set_minimum_size(Decimal::new(1, 6)).is_err());
        venue.set_minimum_size(minimum).unwrap();
        let info = venue.get_instrument_info(&symbol).await.unwrap();
        assert_eq!(info.min_order_size, minimum);
        assert!(info.step_size < minimum);
        let quote = MarketQuote {
            bid: Decimal::from(100),
            ask: Decimal::from(101),
            bid_size: Decimal::ONE,
            ask_size: Decimal::ONE,
            bid_levels: None,
            ask_levels: None,
        };
        for amount in [minimum - info.step_size, minimum + Decimal::new(1, 6)] {
            assert!(venue
                .execute_ioc(
                    &symbol,
                    Direction::Long,
                    &quote,
                    amount,
                    false,
                    ClientOrderId::new("test".to_owned())
                )
                .await
                .is_err());
        }
        assert_eq!(venue.last_order_id(), 0);
    }

    #[test]
    fn restored_order_sequence_cannot_wrap_or_reuse_an_id() {
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(None),
            candles: Vec::new(),
            basis: basis(10_000, 10_000),
        });
        let venue = PaperVenue::with_order_sequence(config(), ledger, u64::MAX - 1);
        let final_id = venue.alloc_order_id().unwrap();
        assert!(venue.alloc_order_id().is_err());
        assert_eq!(venue.last_order_id(), final_id);
    }

    #[tokio::test]
    async fn walks_the_book_through_the_trait() {
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(None),
            candles: Vec::new(),
            basis: basis(10_000, 10_000),
        });
        let venue = PaperVenue::new(config(), ledger);

        let quote = MarketQuote {
            bid: Decimal::from(100),
            ask: Decimal::from(101),
            bid_size: Decimal::from(50),
            ask_size: Decimal::from(50),
            bid_levels: None,
            ask_levels: Some(vec![
                domain::model::BookLevel {
                    price: Decimal::from(101),
                    size: Decimal::from(1),
                },
                domain::model::BookLevel {
                    price: Decimal::new(10101, 2),
                    size: Decimal::from(10),
                },
            ]),
        };

        let fill = venue
            .execute_ioc(
                &Symbol::from("BTC"),
                Direction::Long,
                &quote,
                Decimal::from(2),
                false,
                ClientOrderId::new("0x1"),
            )
            .await
            .unwrap();
        assert_eq!(fill.quantity, Decimal::from(2));
        assert!((fill.price.as_f64() - 101.005).abs() < 1e-9);
    }

    #[tokio::test]
    async fn leverage_changes_margin_but_not_the_ledger_notional() {
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(Some(LedgerPosition {
                trade_id: "margin".into(),
                market: "BTC".into(),
                direction: Direction::Long,
                quantity: 1.0,
                entry_price: 100.0,
                opened_at: 0,
                size_decimals: Some(5),
                stop: 90.0,
                target: Some(110.0),
                protection_generation: None,
                protection_evaluated_through: None,
                stop_client_order_id: "sl".into(),
                target_client_order_id: Some("tp".into()),
            })),
            candles: Vec::new(),
            basis: basis(10_000, 10_000),
        });
        let venue = PaperVenue::new(
            PaperConfig {
                leverage: 2.0,
                ..config()
            },
            ledger,
        );
        let before = venue.account_snapshot().await.unwrap();
        venue
            .prepare_market(&Symbol::from("BTC"), Decimal::ONE)
            .await
            .unwrap();
        let after = venue.account_snapshot().await.unwrap();
        assert_eq!(before.notional, after.notional);
        assert_eq!(before.margin_used * Decimal::from(2), after.margin_used);
    }

    #[tokio::test]
    async fn reports_the_paper_capital() {
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(None),
            candles: Vec::new(),
            basis: basis(10_000, 10_000),
        });
        let venue = PaperVenue::new(config(), ledger);
        assert_eq!(venue.available_usd().await.unwrap(), Decimal::from(10_000));
        assert_eq!(
            venue
                .prepare_market(&Symbol::from("BTC"), Decimal::from(1))
                .await
                .unwrap(),
            5
        );
    }

    #[tokio::test]
    async fn available_margin_follows_reconciled_equity_and_allocation() {
        for (equity, allocation, expected) in
            [(1100, 1000, 1000), (900, 1000, 900), (1200, 1200, 1200)]
        {
            let ledger = Arc::new(TestLedger {
                position: Mutex::new(None),
                candles: Vec::new(),
                basis: basis(equity, allocation),
            });
            let venue = PaperVenue::new(
                PaperConfig {
                    capital_usd: 10_000.0,
                    ..config()
                },
                ledger,
            );
            assert_eq!(
                venue.available_usd().await.unwrap(),
                Decimal::from(expected)
            );
            let snapshot = venue.account_snapshot().await.unwrap();
            assert_eq!(snapshot.account_value, Decimal::from(equity));
            assert_eq!(snapshot.margin_used, Decimal::ZERO);
            let state = venue.get_account_state().await.unwrap();
            assert_eq!(state.equity, Decimal::from(equity));
            assert_eq!(state.available_margin, Decimal::from(expected));
        }
    }

    #[tokio::test]
    async fn entry_preflight_uses_the_same_basis_and_reserves_margin_and_fee() {
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(None),
            candles: Vec::new(),
            basis: basis(1000, 1000),
        });
        let venue = PaperVenue::new(
            PaperConfig {
                capital_usd: 10_000.0,
                ..config()
            },
            ledger,
        );
        let quote = MarketQuote {
            bid: Decimal::from(99),
            ask: Decimal::from(100),
            bid_size: Decimal::from(10),
            ask_size: Decimal::from(10),
            bid_levels: None,
            ask_levels: None,
        };
        let too_large = venue
            .execute_ioc(
                &Symbol::from("BTC"),
                Direction::Long,
                &quote,
                Decimal::from(10),
                false,
                ClientOrderId::new("too-large"),
            )
            .await;
        assert!(matches!(
            too_large,
            Err(WriteError::Refused(
                ExchangeError::InsufficientMargin { .. }
            ))
        ));

        let fill = venue
            .execute_ioc(
                &Symbol::from("BTC"),
                Direction::Long,
                &quote,
                Decimal::new(99, 1),
                false,
                ClientOrderId::new("fits"),
            )
            .await
            .unwrap();
        let required = fill
            .price
            .checked_mul(fill.quantity)
            .unwrap()
            .checked_add(fill.fee.unwrap())
            .unwrap();
        assert_eq!(
            venue.available_usd().await.unwrap(),
            Decimal::from(1000) - required
        );
        let snapshot = venue.account_snapshot().await.unwrap();
        assert_eq!(snapshot.notional, fill.price * fill.quantity);
        assert_eq!(snapshot.margin_used, fill.price * fill.quantity);
    }

    fn exit_fixture(low: Option<f64>) -> (Arc<TestLedger>, StrategyExit, MarketQuote) {
        let close = 1_800_000_000_000;
        let open = close - CANDLE_MS;
        let ledger = Arc::new(TestLedger {
            position: Mutex::new(Some(LedgerPosition {
                trade_id: "trade".into(),
                market: "BTC".into(),
                direction: Direction::Long,
                quantity: 2.0,
                entry_price: 101.0,
                opened_at: open,
                size_decimals: Some(5),
                stop: 95.0,
                target: None,
                protection_generation: None,
                protection_evaluated_through: None,
                stop_client_order_id: "stop".into(),
                target_client_order_id: None,
            })),
            candles: low
                .map(|low| Candle {
                    open_time: open,
                    close_time: close,
                    open: 100.0,
                    high: 120.0,
                    low,
                    close: 100.0,
                })
                .into_iter()
                .collect(),
            basis: basis(10_000, 10_000),
        });
        let signal = StrategyExit {
            trade_id: "trade".into(),
            market: "BTC".into(),
            position_direction: Direction::Long,
            candle_closed_at: Timestamp(close as u64),
        };
        let quote = MarketQuote {
            bid: Decimal::from(100),
            ask: Decimal::from(101),
            bid_size: Decimal::ONE,
            ask_size: Decimal::from(5),
            bid_levels: None,
            ask_levels: None,
        };
        (ledger, signal, quote)
    }

    #[tokio::test]
    async fn strategy_exit_walks_closing_side_and_keeps_stop_on_partial_fill() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let venue = PaperVenue::new(config(), ledger.clone());
        let symbol = Symbol::from("BTC");
        let result = venue.execute_strategy_exit(&signal, &quote).await.unwrap();
        let PaperExitOutcome::StrategyFill(fill) = &result else {
            panic!("expected a strategy fill");
        };
        assert_eq!(fill.quantity, quote.bid_size);
        assert!(fill.price <= quote.bid);
        assert!(fill.realized_pnl.unwrap() < Decimal::ZERO);
        assert_eq!(venue.position_size(&symbol).await.unwrap(), Decimal::ONE);
        assert_eq!(
            venue.execute_strategy_exit(&signal, &quote).await.unwrap(),
            result
        );
        let reconciled = venue
            .find_order_fills(fill.client_order_id.clone().unwrap(), Timestamp(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reconciled.order_ids, vec![fill.order_id]);
        assert_eq!(reconciled.realized_pnl, fill.realized_pnl);
        assert!(venue
            .continue_strategy_exit(&signal, fill.order_id, &quote)
            .await
            .is_err());
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 1.0;
        let orders = venue.open_orders(&symbol).await.unwrap();
        assert_eq!(orders.len(), 1);
        let stop = orders.first().unwrap();
        assert_eq!(stop.size, Decimal::ONE);
        assert_eq!(stop.client_order_id.0, "stop");
        assert!(stop.reduce_only);
        let continuation = venue
            .continue_strategy_exit(&signal, fill.order_id, &quote)
            .await
            .unwrap();
        let PaperExitOutcome::StrategyFill(rest) = &continuation else {
            panic!("expected the residual fill");
        };
        assert_ne!(rest.order_id, fill.order_id);
        assert_eq!(rest.quantity, Decimal::ONE);
        assert_eq!(venue.position_size(&symbol).await.unwrap(), Decimal::ZERO);
        assert_eq!(
            venue
                .continue_strategy_exit(&signal, fill.order_id, &quote)
                .await
                .unwrap(),
            continuation
        );
    }

    #[tokio::test]
    async fn journaled_partial_strategy_exit_can_resume_after_venue_restart() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let original = PaperVenue::new(config(), ledger.clone());
        let PaperExitOutcome::StrategyFill(first) = original
            .execute_strategy_exit(&signal, &quote)
            .await
            .unwrap()
        else {
            panic!("expected a strategy fill");
        };
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 1.0;
        let restarted = PaperVenue::with_order_sequence(config(), ledger.clone(), first.order_id);
        let mut unrelated = signal.clone();
        unrelated.trade_id = "other".into();
        assert!(restarted
            .restore_strategy_exit(&unrelated, &first)
            .await
            .is_err());
        restarted
            .restore_strategy_exit(&signal, &first)
            .await
            .unwrap();
        let client_id = first.client_order_id.clone().unwrap();
        let recovered = restarted
            .find_order_fills(client_id.clone(), Timestamp(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.order_ids, vec![first.order_id]);
        assert_eq!(recovered.price, first.price);
        assert_eq!(recovered.quantity, first.quantity);
        let totals = restarted
            .order_fills(first.order_id, client_id, Timestamp(0))
            .await
            .unwrap();
        assert_eq!(totals.price, first.price);
        assert_eq!(totals.quantity, first.quantity);
        assert_eq!(Some(totals.fee), first.fee);
        restarted
            .restore_strategy_exit(&signal, &first)
            .await
            .unwrap();
        let mut conflicting = first.clone();
        conflicting.fee = Some(Decimal::from(1_000));
        assert!(restarted
            .restore_strategy_exit(&signal, &conflicting)
            .await
            .is_err());
        let PaperExitOutcome::StrategyFill(rest) = restarted
            .continue_strategy_exit(&signal, first.order_id, &quote)
            .await
            .unwrap()
        else {
            panic!("expected the residual fill");
        };
        assert_eq!(rest.quantity, Decimal::ONE);
        assert!(rest.order_id > first.order_id);
    }

    #[tokio::test]
    async fn recovered_strategy_exit_yields_to_a_protective_fill() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let original = PaperVenue::new(config(), ledger);
        let PaperExitOutcome::StrategyFill(first) = original
            .execute_strategy_exit(&signal, &quote)
            .await
            .unwrap()
        else {
            panic!("expected a strategy fill");
        };
        let (restored_ledger, _, _) = exit_fixture(Some(94.0));
        restored_ledger
            .position
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .quantity = 1.0;
        let restarted = PaperVenue::with_order_sequence(config(), restored_ledger, first.order_id);
        restarted
            .restore_strategy_exit(&signal, &first)
            .await
            .unwrap();
        assert_eq!(
            restarted
                .continue_strategy_exit(&signal, first.order_id, &quote)
                .await
                .unwrap(),
            PaperExitOutcome::ProtectionPending
        );
    }

    #[tokio::test]
    async fn strategy_exit_continues_only_the_ledger_residual_after_another_reduction() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let venue = PaperVenue::new(config(), ledger.clone());
        let PaperExitOutcome::StrategyFill(first) =
            venue.execute_strategy_exit(&signal, &quote).await.unwrap()
        else {
            panic!("expected a strategy fill");
        };
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 0.75;
        let PaperExitOutcome::StrategyFill(rest) = venue
            .continue_strategy_exit(&signal, first.order_id, &quote)
            .await
            .unwrap()
        else {
            panic!("expected a residual fill");
        };
        assert_eq!(rest.quantity, Decimal::new(75, 2));
    }

    #[tokio::test]
    async fn journal_fee_is_authoritative_when_recovering_after_another_reduction() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let venue = PaperVenue::new(config(), ledger.clone());
        let PaperExitOutcome::StrategyFill(mut first) =
            venue.execute_strategy_exit(&signal, &quote).await.unwrap()
        else {
            panic!("expected a strategy fill");
        };
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 0.75;
        first.fee = Some(Decimal::new(1, 3));
        venue.restore_strategy_exit(&signal, &first).await.unwrap();
        let PaperExitOutcome::StrategyFill(rest) = venue
            .continue_strategy_exit(&signal, first.order_id, &quote)
            .await
            .unwrap()
        else {
            panic!("expected the current residual");
        };
        assert_eq!(rest.quantity, Decimal::new(75, 2));
    }

    #[tokio::test]
    async fn journaled_risk_reduction_can_precede_strategy_exit_recovery() {
        let (ledger, signal, quote) = exit_fixture(Some(99.0));
        let venue = PaperVenue::new(config(), ledger.clone());
        let PaperExitOutcome::StrategyFill(first) =
            venue.execute_strategy_exit(&signal, &quote).await.unwrap()
        else {
            panic!("expected a strategy fill");
        };
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 1.0;
        let risk = RiskExit {
            decision_id: "guard".into(),
            trade_id: signal.trade_id.clone(),
            market: signal.market.clone(),
            position_direction: signal.position_direction,
            decided_at_ms: signal.candle_closed_at.0 as i64,
            quantity: Decimal::new(25, 2),
        };
        assert!(matches!(
            venue.execute_risk_exit(&risk, &quote).await.unwrap(),
            PaperRiskExitOutcome::Fill(_)
        ));
        // Until that risk fill reaches the ledger, recovery cannot overwrite it.
        assert!(venue.restore_strategy_exit(&signal, &first).await.is_err());
        ledger.position.lock().unwrap().as_mut().unwrap().quantity = 0.75;
        venue.restore_strategy_exit(&signal, &first).await.unwrap();
        let PaperExitOutcome::StrategyFill(rest) = venue
            .continue_strategy_exit(&signal, first.order_id, &quote)
            .await
            .unwrap()
        else {
            panic!("expected the current residual");
        };
        assert_eq!(rest.quantity, Decimal::new(75, 2));
    }

    #[tokio::test]
    async fn strategy_exit_yields_to_stop_and_requires_protection_history() {
        let (ledger, signal, quote) = exit_fixture(Some(94.0));
        let venue = PaperVenue::new(config(), ledger);
        assert_eq!(
            venue.execute_strategy_exit(&signal, &quote).await.unwrap(),
            PaperExitOutcome::ProtectionPending
        );
        let fills = venue
            .protective_fills(
                &Symbol::from("BTC"),
                Timestamp(0),
                &[ClientOrderId::new("stop")],
            )
            .await
            .unwrap();
        assert_eq!(fills.len(), 1);
        let fill = fills.first().unwrap();
        assert_eq!(fill.client_order_id.0, "stop");
        assert_eq!(fill.price_source, ExitPriceSource::TradeOhlc);
        let candle = fill.trigger_candle.as_ref().unwrap();
        assert_eq!(candle.market.0, "BTC");
        assert_eq!(candle.timeframe.0, "5m");
        assert_eq!(candle.source.0, "paper_ohlc");
        assert_eq!(candle.close_time.0, 1_800_000_000_000);
        assert_eq!(fill.time, Timestamp(1_800_000_000_000));
        let expected = to_decimal(fill::exit_price(95.0, Direction::Long, 0.0002));
        assert_eq!(fill.price, expected);

        for invalid_low in [None, Some(f64::NAN)] {
            let (ledger, signal, quote) = exit_fixture(invalid_low);
            let venue = PaperVenue::new(config(), ledger);
            assert!(venue.execute_strategy_exit(&signal, &quote).await.is_err());
        }
    }
}
