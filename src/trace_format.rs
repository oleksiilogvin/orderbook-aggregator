use crate::book::{ExchangeId, NUM_EXCHANGES, Snapshot, Summary};

pub fn snapshot_table(snap: &Snapshot, take: usize) -> String {
    let mut out = String::from("\n");
    out.push_str("           BIDS                       ASKS\n");
    out.push_str("    price        amount        price        amount\n");
    let rows = snap.bids.len().min(take).max(snap.asks.len().min(take));
    for i in 0..rows {
        let bid = match snap.bids.get(i) {
            Some(l) => format!("{:>10.8} {:>10.6}", l.price, l.amount),
            None => format!("{:>10} {:>10}", "", ""),
        };
        let ask = match snap.asks.get(i) {
            Some(l) => format!("{:>10.8} {:>10.6}", l.price, l.amount),
            None => format!("{:>10} {:>10}", "", ""),
        };
        out.push_str(&format!("    {}     {}\n", bid, ask));
    }
    out
}

pub fn summary_table(summary: &Summary, take: usize) -> String {
    let mut out = String::from("\n");
    out.push_str("         BIDS (merged)                          ASKS (merged)\n");
    out.push_str("   exch         price        amount      exch         price        amount\n");
    let rows = summary.bids.len().min(take).max(summary.asks.len().min(take));
    for i in 0..rows {
        let bid = match summary.bids.get(i) {
            Some(l) => format!(
                "{:<8} {:>10.8} {:>10.6}",
                l.exchange.as_str(),
                l.price,
                l.amount
            ),
            None => format!("{:<8} {:>10} {:>10}", "", "", ""),
        };
        let ask = match summary.asks.get(i) {
            Some(l) => format!(
                "{:<8} {:>10.8} {:>10.6}",
                l.exchange.as_str(),
                l.price,
                l.amount
            ),
            None => format!("{:<8} {:>10} {:>10}", "", "", ""),
        };
        out.push_str(&format!("   {}     {}\n", bid, ask));
    }
    out
}

pub fn sources(summary: &Summary) -> String {
    let mut seen = [false; NUM_EXCHANGES];
    for level in summary.bids.iter().chain(summary.asks.iter()) {
        seen[level.exchange.index()] = true;
    }
    let names: Vec<&str> = ExchangeId::ALL
        .iter()
        .filter(|id| seen[id.index()])
        .map(|id| id.as_str())
        .collect();
    if names.is_empty() {
        String::from("none")
    } else {
        names.join(",")
    }
}
