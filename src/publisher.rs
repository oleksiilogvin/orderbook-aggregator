use crate::aggregator::Aggregator;
use crate::book::Summary;
use crate::trace_format;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{debug, trace};

pub async fn run_publisher(aggregator: Arc<Aggregator>, tx: broadcast::Sender<Arc<Summary>>) {
    loop {
        let summary = aggregator.next_summary().await;
        debug!(
            sources = %trace_format::sources(&summary),
            spread = ?summary.spread,"emit\n{}",
            trace_format::summary_table(&summary, 5)
        );
        let _ = tx.send(Arc::new(summary));
        trace!("emitted summary");
    }
}
