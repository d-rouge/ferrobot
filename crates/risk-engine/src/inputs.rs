//! Derive verified risk observations from book depth, marks and funding rates.

use domain::Decimal;

use crate::{Direction, RiskError};

fn invalid(message: &str) -> RiskError {
    RiskError(message.to_string())
}

fn checked_add(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_add(right)
        .ok_or_else(|| invalid("risk input arithmetic out of range"))
}

fn checked_sub(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_sub(right)
        .ok_or_else(|| invalid("risk input arithmetic out of range"))
}

fn checked_mul(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_mul(right)
        .ok_or_else(|| invalid("risk input arithmetic out of range"))
}

fn checked_div(left: Decimal, right: Decimal) -> Result<Decimal, RiskError> {
    left.checked_div(right)
        .ok_or_else(|| invalid("risk input arithmetic out of range"))
}

/// Estimate the executable closing price for `quantity` by walking the
/// full displayed closing side of the book and applying adverse slippage.
///
/// A long closes by selling into bid levels; a short closes by buying ask
/// levels. Any residual not covered by displayed depth is priced at the worst
/// displayed closing level worsened by `thin_book_bps`, so thin liquidity
/// yields a pessimistic close estimate instead of skipping the risk review.
/// Malformed prices, sizes or margins are rejected.
pub fn executable_close_price(
    quote: &domain::model::MarketQuote,
    direction: Direction,
    quantity: Decimal,
    slippage_bps: f64,
    thin_book_bps: f64,
) -> Result<Decimal, RiskError> {
    if quantity <= Decimal::ZERO
        || !slippage_bps.is_finite()
        || !(0.0..10_000.0).contains(&slippage_bps)
        || !thin_book_bps.is_finite()
        || thin_book_bps <= 0.0
        || thin_book_bps >= 10_000.0
    {
        return Err(invalid("invalid executable close request"));
    }
    if quote.bid <= Decimal::ZERO
        || quote.ask < quote.bid
        || quote.bid_size < Decimal::ZERO
        || quote.ask_size < Decimal::ZERO
    {
        return Err(invalid("invalid closing-side book"));
    }
    let levels: Vec<(Decimal, Decimal)> = match direction {
        Direction::Long => match quote.bid_levels.as_ref() {
            Some(levels) if !levels.is_empty() => levels
                .iter()
                .map(|level| (level.price, level.size))
                .collect(),
            _ => vec![(quote.bid, quote.bid_size)],
        },
        Direction::Short => match quote.ask_levels.as_ref() {
            Some(levels) if !levels.is_empty() => levels
                .iter()
                .map(|level| (level.price, level.size))
                .collect(),
            _ => vec![(quote.ask, quote.ask_size)],
        },
    };
    let mut worst_price = match direction {
        Direction::Long => quote.bid,
        Direction::Short => quote.ask,
    };
    // Levels must start no better than the touch and worsen strictly, so
    // walking them can never price the close more favourably than the book.
    let mut previous = worst_price;
    for (index, (price, size)) in levels.iter().enumerate() {
        let ordered = match (direction, index) {
            (Direction::Long, 0) => *price <= previous,
            (Direction::Short, 0) => *price >= previous,
            (Direction::Long, _) => *price < previous,
            (Direction::Short, _) => *price > previous,
        };
        if *price <= Decimal::ZERO || *size < Decimal::ZERO || !ordered {
            return Err(invalid("invalid closing-side book level"));
        }
        previous = *price;
        worst_price = match direction {
            Direction::Long => worst_price.min(*price),
            Direction::Short => worst_price.max(*price),
        };
    }
    let mut remaining = quantity;
    let mut notional = Decimal::ZERO;
    for (price, size) in levels {
        if remaining <= Decimal::ZERO {
            break;
        }
        let take = remaining.min(size);
        if take <= Decimal::ZERO {
            continue;
        }
        notional = checked_add(notional, checked_mul(price, take)?)?;
        remaining = checked_sub(remaining, take)?;
    }
    if remaining > Decimal::ZERO {
        let penalty = Decimal::try_from(thin_book_bps / 10_000.0)
            .map_err(|_| invalid("invalid thin-book margin"))?;
        if penalty <= Decimal::ZERO || penalty >= Decimal::ONE {
            return Err(invalid("invalid thin-book margin"));
        }
        let penalty_factor = match direction {
            Direction::Long => checked_sub(Decimal::ONE, penalty)?,
            Direction::Short => checked_add(Decimal::ONE, penalty)?,
        };
        let pessimistic_level = checked_mul(worst_price, penalty_factor)?;
        if pessimistic_level <= Decimal::ZERO {
            return Err(invalid("invalid pessimistic closing price"));
        }
        notional = checked_add(notional, checked_mul(pessimistic_level, remaining)?)?;
    }
    let average = checked_div(notional, quantity)?;
    let slippage =
        Decimal::try_from(slippage_bps / 10_000.0).map_err(|_| invalid("invalid slippage rate"))?;
    let factor = match direction {
        Direction::Long => checked_sub(Decimal::ONE, slippage)?,
        Direction::Short => checked_add(Decimal::ONE, slippage)?,
    };
    let price = checked_mul(average, factor)?;
    if price <= Decimal::ZERO {
        return Err(invalid("invalid executable closing price"));
    }
    Ok(price)
}

/// Conservative next funding debit per unit. A positive funding rate means
/// longs pay; a negative rate means shorts pay. A credit is never counted as
/// available budget, so the result is never negative.
pub fn conservative_funding_debit_per_unit(
    mark_price: Decimal,
    funding_rate: Decimal,
    direction: Direction,
) -> Result<Decimal, RiskError> {
    if mark_price <= Decimal::ZERO {
        return Err(invalid("invalid funding mark price"));
    }
    let debit_rate = match direction {
        Direction::Long if funding_rate > Decimal::ZERO => funding_rate,
        Direction::Short if funding_rate < Decimal::ZERO => {
            checked_sub(Decimal::ZERO, funding_rate)?
        }
        _ => Decimal::ZERO,
    };
    let debit = checked_mul(mark_price, debit_rate)?;
    if debit < Decimal::ZERO {
        return Err(invalid("invalid funding debit"));
    }
    Ok(debit)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use domain::model::BookLevel;

    fn quote() -> domain::model::MarketQuote {
        domain::model::MarketQuote {
            bid: Decimal::from(100),
            ask: Decimal::from(101),
            bid_size: Decimal::from(1),
            ask_size: Decimal::from(1),
            bid_levels: Some(vec![
                BookLevel {
                    price: Decimal::from(100),
                    size: Decimal::ONE,
                },
                BookLevel {
                    price: Decimal::from(99),
                    size: Decimal::from(2),
                },
            ]),
            ask_levels: Some(vec![
                BookLevel {
                    price: Decimal::from(101),
                    size: Decimal::ONE,
                },
                BookLevel {
                    price: Decimal::from(102),
                    size: Decimal::from(2),
                },
            ]),
        }
    }

    #[test]
    fn executable_close_walks_depth_and_prices_thin_residuals_pessimistically() {
        let long = executable_close_price(&quote(), Direction::Long, Decimal::from(3), 10.0, 100.0)
            .unwrap();
        // (100*1 + 99*2)/3 = 99.3333..., then 10 bps adverse = *0.999
        let expected = Decimal::new(993333333333, 10) * Decimal::new(999, 3);
        assert!((long - expected).abs() < Decimal::new(1, 7));
        let short =
            executable_close_price(&quote(), Direction::Short, Decimal::from(3), 10.0, 100.0)
                .unwrap();
        let expected_short = Decimal::new(1016666666667, 10) * Decimal::new(1001, 3);
        assert!((short - expected_short).abs() < Decimal::new(1, 7));

        // Uncovered 4th unit is priced beyond the deepest displayed level (99 / 102).
        let thin_long =
            executable_close_price(&quote(), Direction::Long, Decimal::from(4), 10.0, 100.0)
                .unwrap();
        let more_pessimistic_long =
            executable_close_price(&quote(), Direction::Long, Decimal::from(4), 10.0, 250.0)
                .unwrap();
        assert!(thin_long < long);
        assert!(more_pessimistic_long < thin_long);

        let thin_short =
            executable_close_price(&quote(), Direction::Short, Decimal::from(4), 10.0, 100.0)
                .unwrap();
        let more_pessimistic_short =
            executable_close_price(&quote(), Direction::Short, Decimal::from(4), 10.0, 250.0)
                .unwrap();
        assert!(thin_short > short);
        assert!(more_pessimistic_short > thin_short);

        // Invalid margins or malformed book levels still fail closed.
        assert!(
            executable_close_price(&quote(), Direction::Long, Decimal::from(4), 10.0, 0.0).is_err()
        );
        assert!(executable_close_price(
            &quote(),
            Direction::Long,
            Decimal::from(4),
            10.0,
            f64::NAN
        )
        .is_err());
        let mut bad = quote();
        if let Some(level) = bad.bid_levels.as_mut().and_then(|levels| levels.get_mut(0)) {
            level.price = Decimal::from(-1);
        }
        assert!(executable_close_price(&bad, Direction::Long, Decimal::ONE, 1.0, 100.0).is_err());

        // Unordered levels, or a level better than the touch, would make the
        // walk optimistic and are rejected.
        let mut unordered = quote();
        if let Some(levels) = unordered.bid_levels.as_mut() {
            levels.reverse();
        }
        assert!(
            executable_close_price(&unordered, Direction::Long, Decimal::ONE, 1.0, 100.0).is_err()
        );
        let mut better_than_touch = quote();
        if let Some(level) = better_than_touch
            .ask_levels
            .as_mut()
            .and_then(|levels| levels.get_mut(0))
        {
            level.price = Decimal::from(100);
        }
        assert!(executable_close_price(
            &better_than_touch,
            Direction::Short,
            Decimal::ONE,
            1.0,
            100.0
        )
        .is_err());
    }

    #[test]
    fn funding_debit_is_direction_aware_and_never_negative() {
        let mark = Decimal::from(100);
        let rate = Decimal::new(1, 4);
        assert_eq!(
            conservative_funding_debit_per_unit(mark, rate, Direction::Long).unwrap(),
            Decimal::new(1, 2)
        );
        assert_eq!(
            conservative_funding_debit_per_unit(mark, rate, Direction::Short).unwrap(),
            Decimal::ZERO
        );
        assert_eq!(
            conservative_funding_debit_per_unit(mark, Decimal::new(-1, 4), Direction::Short)
                .unwrap(),
            Decimal::new(1, 2)
        );
        assert!(conservative_funding_debit_per_unit(Decimal::ZERO, rate, Direction::Long).is_err());
    }
}
