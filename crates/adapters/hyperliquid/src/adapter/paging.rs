//! Time-range paging for the venue's history endpoints.
//!
//! `/info` history replies are inclusive of both bounds and capped per page.
//! The next page starts at the last timestamp of the previous one, because
//! rows sharing that timestamp may have been cut off, and rows already seen
//! are dropped by key.

use std::{collections::HashSet, future::Future, hash::Hash};

use exchange_port::ExchangeError;

/// Every page costs venue request weight, so a range is never unbounded.
const MAX_PAGES: u32 = 50;

/// Distinct rows of a time range, in venue order.
pub(super) struct Pages<T> {
    pub(super) rows: Vec<T>,
    pub(super) count: u32,
    /// Why the range is not fully covered, when it is not.
    pub(super) truncated: Option<&'static str>,
}

impl<T> Pages<T> {
    /// All rows of the range, or an error naming the incomplete `history`.
    pub(super) fn complete(self, history: &str) -> Result<Vec<T>, ExchangeError> {
        match self.truncated {
            None => Ok(self.rows),
            Some(reason) => Err(ExchangeError::Protocol {
                message: format!("Hyperliquid {history} history is incomplete: {reason}"),
            }),
        }
    }
}

/// Request pages of up to `page_limit` rows from `start` until a short one.
pub(super) async fn collect<T, K: Eq + Hash, F>(
    start: u64,
    page_limit: usize,
    mut fetch: impl FnMut(u64) -> F,
    time: impl Fn(&T) -> Result<u64, ExchangeError>,
    key: impl Fn(&T) -> K,
) -> Result<Pages<T>, ExchangeError>
where
    F: Future<Output = Result<Vec<T>, ExchangeError>>,
{
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    let mut cursor = start;
    for count in 1..=MAX_PAGES {
        let page = fetch(cursor).await?;
        let full = page.len() >= page_limit;
        let known = rows.len();
        for row in page {
            cursor = cursor.max(time(&row)?);
            if seen.insert(key(&row)) {
                rows.push(row);
            }
        }
        let truncated = (full && rows.len() == known)
            .then_some("more rows share one timestamp than fit a page");
        if !full || truncated.is_some() {
            return Ok(Pages {
                rows,
                count,
                truncated,
            });
        }
    }
    Ok(Pages {
        rows,
        count: MAX_PAGES,
        truncated: Some("page budget exhausted, narrow the window"),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Rows are `(time, id)`, served like the venue: inclusive and capped.
    async fn read(rows: &[(u64, u32)], start: u64, limit: usize) -> Pages<(u64, u32)> {
        let fetch = |from: u64| {
            let page = rows.iter().filter(|row| row.0 >= from).take(limit).copied();
            std::future::ready(Ok(page.collect()))
        };
        collect(start, limit, fetch, |row| Ok(row.0), |row| *row)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn every_row_is_returned_once_across_shared_timestamps() {
        // Two rows per timestamp and an odd page size cut every page mid-pair.
        let rows: Vec<_> = (0..40_u32).map(|id| (u64::from(id / 2), id)).collect();
        let pages = read(&rows, 0, 5).await;
        assert!(pages.count > 1);
        assert_eq!(pages.complete("test").unwrap(), rows);
        assert_eq!(Some(&*read(&rows, 10, 5).await.rows), rows.get(20..));
        assert!(read(&[], 0, 5).await.complete("test").unwrap().is_empty());
    }

    #[tokio::test]
    async fn uncovered_ranges_are_never_reported_as_complete() {
        let same_time: Vec<_> = (0..6).map(|id| (7, id)).collect();
        assert!(read(&same_time, 0, 5).await.complete("test").is_err());
        let long: Vec<_> = (0..200).map(|id| (u64::from(id), id)).collect();
        assert!(read(&long, 0, 2).await.complete("test").is_err());
    }
}
