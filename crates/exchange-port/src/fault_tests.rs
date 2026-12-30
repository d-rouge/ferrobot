//! Shared fault suite for order writes.
//!
//! The execution contract covers a venue that answers. This suite covers one
//! that does not: every adapter that submits orders runs [`run_write_fault_tests`]
//! against its own simulated venue (`faults` in `contracts.toml`). A fault must
//! never be reported as a clean refusal when the order was applied, never cause
//! a second submission, and never leave the client unusable afterwards.

use std::time::Duration;

use async_trait::async_trait;
use domain::model::{ClientOrderId, Direction, ProtectionLeg, ProtectionRequest, Symbol};
use domain::Decimal;

use crate::contract_tests::{ContractTestError, ExecutionContractConfig};
use crate::{ExecutionClient, WriteError};

/// An order write has to end by itself within this time, whatever the fault.
const WRITE_DEADLINE: Duration = Duration::from_secs(45);

/// What the simulated venue does with an order write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteFault {
    /// Decline the order with an explicit business error.
    Refusal,
    /// Apply the order, then answer with an internal server error.
    ServerError,
    /// Apply the order, then never answer or drop the connection.
    LostReply,
    /// Drop the order and answer that the request rate is exceeded.
    RateLimit,
    /// Accept no connection on any endpoint and drop the existing ones.
    Outage,
}

/// A simulated venue whose order writes can be made to fail.
#[async_trait]
pub trait FaultVenue: Send + Sync {
    fn client(&self) -> &dyn ExecutionClient;

    fn symbol(&self) -> Symbol;

    /// A valid client order id, unique for each `sequence`.
    fn client_order_id(&self, sequence: u32) -> ClientOrderId;

    /// Apply `fault` to every order write until the next call. `None` restores
    /// a healthy venue.
    async fn inject(&self, fault: Option<WriteFault>);

    /// Order writes that reached the venue so far, over any transport.
    async fn received(&self) -> usize;

    /// Resolve the last write as the bot would before trading again.
    async fn reconcile(&self) -> Result<(), String>;
}

/// Run every write fault for IOC orders and native protection.
pub async fn run_write_fault_tests(
    venue: &dyn FaultVenue,
    config: &ExecutionContractConfig,
) -> Result<(), ContractTestError> {
    let mut sequence = 0;
    let mut next_id = || {
        sequence += 1;
        venue.client_order_id(sequence)
    };
    ioc(venue, config, next_id())
        .await
        .map_err(|error| failure("healthy entry", error))?;

    for write in [Write::Ioc, Write::Protection] {
        for fault in [
            WriteFault::Refusal,
            WriteFault::ServerError,
            WriteFault::LostReply,
            WriteFault::RateLimit,
            WriteFault::Outage,
        ] {
            let context = format!("{write:?} during {fault:?}");
            let before = venue.received().await;
            venue.inject(Some(fault)).await;
            let result = tokio::time::timeout(
                WRITE_DEADLINE,
                submit(venue, config, write, [next_id(), next_id()]),
            )
            .await
            .map_err(|_| failure(&context, "the write never returned"))?;
            let received = venue.received().await.saturating_sub(before);
            venue.inject(None).await;

            let Err(error) = result else {
                return Err(failure(&context, "a failed write was reported as success"));
            };
            let (correct, expected) = match fault {
                WriteFault::Refusal => (!error.is_unknown(), 1),
                WriteFault::ServerError | WriteFault::LostReply => (error.is_unknown(), 1),
                // Nothing was applied, so both answers are truthful.
                WriteFault::RateLimit => (true, 1),
                WriteFault::Outage => (true, 0),
            };
            if !correct {
                return Err(failure(&context, format!("wrong outcome: {error}")));
            }
            if received != expected {
                return Err(failure(
                    &context,
                    format!("{received} submissions instead of {expected}"),
                ));
            }
            venue
                .reconcile()
                .await
                .map_err(|error| failure(&context, format!("reconciliation: {error}")))?;
        }
        submit(venue, config, write, [next_id(), next_id()])
            .await
            .map_err(|error| failure(&format!("{write:?} after recovery"), error))?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum Write {
    Ioc,
    Protection,
}

async fn submit(
    venue: &dyn FaultVenue,
    config: &ExecutionContractConfig,
    write: Write,
    [first, second]: [ClientOrderId; 2],
) -> Result<(), WriteError> {
    match write {
        Write::Ioc => ioc(venue, config, first).await,
        Write::Protection => protect(venue, config, first, second).await,
    }
}

async fn ioc(
    venue: &dyn FaultVenue,
    config: &ExecutionContractConfig,
    id: ClientOrderId,
) -> Result<(), WriteError> {
    venue
        .client()
        .execute_ioc(
            &venue.symbol(),
            Direction::Long,
            &config.quote,
            config.quantity,
            false,
            id,
        )
        .await
        .map(|_| ())
}

async fn protect(
    venue: &dyn FaultVenue,
    config: &ExecutionContractConfig,
    stop: ClientOrderId,
    target: ClientOrderId,
) -> Result<(), WriteError> {
    let symbol = venue.symbol();
    let client = venue.client();
    let held = client
        .position_size(&symbol)
        .await
        .map_err(WriteError::Refused)?;
    let size_decimals = client
        .get_instrument_info(&symbol)
        .await
        .map_err(WriteError::Refused)?
        .size_decimals;
    client
        .place_protection_orders(
            &symbol,
            Direction::Long,
            // A simulator without positions protects the configured size.
            if held > Decimal::ZERO {
                held
            } else {
                config.quantity
            },
            ProtectionRequest {
                stop: ProtectionLeg {
                    price: config.stop,
                    client_order_id: Some(stop),
                },
                target: Some(ProtectionLeg {
                    price: config.target,
                    client_order_id: Some(target),
                }),
            },
            size_decimals,
            "fault-suite",
        )
        .await
        .map(|_| ())
}

fn failure(context: &str, detail: impl std::fmt::Display) -> ContractTestError {
    ContractTestError(format!("{context}: {detail}"))
}
