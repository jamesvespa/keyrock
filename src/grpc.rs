//! tonic implementation of the `OrderbookAggregator` service.
//!
//! Each `BookSummary` subscriber gets a stream backed by the merger's output
//! handoff channel: the current book is delivered immediately on subscribe,
//! then every change thereafter. If a subscriber reads slowly, intermediate
//! updates are conflated away rather than queued — it always receives the
//! latest book next.

use std::pin::Pin;

use futures::{Stream, StreamExt};
use tonic::{Request, Response, Status};
use tracing::info;

use crate::merger::SummaryRx;
use crate::proto::orderbook_aggregator_server::{OrderbookAggregator, OrderbookAggregatorServer};
use crate::proto::{Empty, Summary};

pub struct AggregatorService {
    summaries: SummaryRx,
}

impl AggregatorService {
    pub fn server(summaries: SummaryRx) -> OrderbookAggregatorServer<Self> {
        OrderbookAggregatorServer::new(Self { summaries })
    }
}

#[tonic::async_trait]
impl OrderbookAggregator for AggregatorService {
    type BookSummaryStream = Pin<Box<dyn Stream<Item = Result<Summary, Status>> + Send>>;

    async fn book_summary(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<Self::BookSummaryStream>, Status> {
        info!(peer = ?request.remote_addr(), "subscriber connected");
        // `None` values (no book published yet) are filtered out, so a client
        // that connects before the first exchange update simply waits.
        let stream = self
            .summaries
            .clone()
            .into_stream()
            .filter_map(|maybe| async move { maybe.map(|arc| Summary::clone(&arc)).map(Ok) });
        Ok(Response::new(Box::pin(stream)))
    }
}
