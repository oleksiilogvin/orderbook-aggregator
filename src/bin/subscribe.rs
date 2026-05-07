use std::io::{self, Write};

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use crossterm::{cursor, execute, terminal};
use futures_util::StreamExt;
use orderbook_aggregator::proto::{
    Empty, Summary, orderbook_aggregator_client::OrderbookAggregatorClient,
};
use serde_json::json;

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

    while let Some(item) = stream.next().await {
        let summary = item.context("stream item")?;
        match args.format {
            Format::Table => render_table(&summary)?,
            Format::Json => render_json(&summary)?,
        }
    }
    Ok(())
}

fn render_json(s: &Summary) -> Result<()> {
    let v = json!({
        "spread": s.spread,
        "bids": s.bids.iter().map(|l| json!({
            "exchange": l.exchange,
            "price": l.price,
            "amount": l.amount,
        })).collect::<Vec<_>>(),
        "asks": s.asks.iter().map(|l| json!({
            "exchange": l.exchange,
            "price": l.price,
            "amount": l.amount,
        })).collect::<Vec<_>>(),
    });
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{v}")?;
    stdout.flush()?;
    Ok(())
}

fn render_table(s: &Summary) -> Result<()> {
    let mut stdout = io::stdout().lock();
    execute!(
        stdout,
        terminal::Clear(terminal::ClearType::All),
        cursor::MoveTo(0, 0)
    )?;

    writeln!(stdout, "spread: {:.8}", s.spread)?;
    writeln!(stdout)?;
    writeln!(stdout, "asks (lowest price first):")?;
    writeln!(
        stdout,
        "  {:<10} {:>16} {:>16}",
        "exchange", "price", "amount"
    )?;
    for level in &s.asks {
        writeln!(
            stdout,
            "  {:<10} {:>16.8} {:>16.6}",
            level.exchange, level.price, level.amount
        )?;
    }
    writeln!(stdout)?;
    writeln!(stdout, "bids (highest price first):")?;
    writeln!(
        stdout,
        "  {:<10} {:>16} {:>16}",
        "exchange", "price", "amount"
    )?;
    for level in &s.bids {
        writeln!(
            stdout,
            "  {:<10} {:>16.8} {:>16.6}",
            level.exchange, level.price, level.amount
        )?;
    }
    stdout.flush()?;
    Ok(())
}
