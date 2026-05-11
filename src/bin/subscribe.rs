use std::io::{self, Write};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use crossterm::{cursor, execute, terminal};
use futures_util::StreamExt;
use orderbook_aggregator::proto::{
    Empty, Summary, orderbook_aggregator_client::OrderbookAggregatorClient,
};
use serde_json::json;

const DIVIDER_WIDTH: usize = 50;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Format {
    Table,
    Json,
}

#[derive(Parser, Debug)]
#[command(version, about = "Demo subscriber for orderbook-aggregator")]
struct Args {
    #[arg(long, default_value = "http://localhost:50051")]
    addr: String,

    #[arg(long, default_value = "table", value_enum)]
    format: Format,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let mut client = OrderbookAggregatorClient::connect(args.addr.clone())
        .await
        .with_context(|| format!("connect {}", args.addr))?;

    let mut stream = client
        .book_summary(Empty {})
        .await
        .context("BookSummary RPC")?
        .into_inner();

    let start = Instant::now();
    let mut seq: u64 = 0;

    while let Some(item) = stream.next().await {
        let summary = item.context("stream item")?;
        seq += 1;
        let elapsed = start.elapsed();
        match args.format {
            Format::Table => render_table(&summary, seq, elapsed)?,
            Format::Json => render_json(&summary, seq, elapsed)?,
        }
    }
    Ok(())
}

fn divider(seq: u64, elapsed: Duration) -> String {
    let body = format!("----- t+{:.3}s  #{} ", elapsed.as_secs_f64(), seq);
    let dashes = DIVIDER_WIDTH.saturating_sub(body.len());
    format!("{body}{}", "-".repeat(dashes))
}

fn render_json(summary: &Summary, seq: u64, elapsed: Duration) -> Result<()> {
    let payload = json!({
        "spread": summary.spread,
        "bids": summary.bids.iter().map(|level| json!({
            "exchange": level.exchange,
            "price": level.price,
            "amount": level.amount,
        })).collect::<Vec<_>>(),
        "asks": summary.asks.iter().map(|level| json!({
            "exchange": level.exchange,
            "price": level.price,
            "amount": level.amount,
        })).collect::<Vec<_>>(),
    });
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{}", divider(seq, elapsed))?;
    writeln!(stdout, "{payload}")?;
    stdout.flush()?;
    Ok(())
}

fn render_table(summary: &Summary, seq: u64, elapsed: Duration) -> Result<()> {
    let mut stdout = io::stdout().lock();
    execute!(
        stdout,
        terminal::Clear(terminal::ClearType::All),
        cursor::MoveTo(0, 0)
    )?;

    writeln!(stdout, "{}", divider(seq, elapsed))?;
    writeln!(stdout, "spread: {:.8}", summary.spread)?;
    writeln!(stdout)?;

    let half_width = 10 + 1 + 14 + 1 + 14;

    writeln!(
        stdout,
        "{:^width$}     {:^width$}",
        "BIDS (high to low)",
        "ASKS (low to high)",
        width = half_width
    )?;
    writeln!(
        stdout,
        "{:<10} {:>14} {:>14}     {:<10} {:>14} {:>14}",
        "exchange", "price", "amount", "exchange", "price", "amount"
    )?;

    let rows = summary.bids.len().max(summary.asks.len());
    for i in 0..rows {
        let bid_part = match summary.bids.get(i) {
            Some(level) => format!(
                "{:<10} {:>14.8} {:>14.6}",
                level.exchange, level.price, level.amount
            ),
            None => format!("{:<10} {:>14} {:>14}", "", "", ""),
        };
        let ask_part = match summary.asks.get(i) {
            Some(level) => format!(
                "{:<10} {:>14.8} {:>14.6}",
                level.exchange, level.price, level.amount
            ),
            None => format!("{:<10} {:>14} {:>14}", "", "", ""),
        };
        writeln!(stdout, "{}     {}", bid_part, ask_part)?;
    }
    let full_width = half_width * 2 + 5;
    writeln!(stdout, "{}", "-".repeat(full_width))?;

    stdout.flush()?;
    Ok(())
}
