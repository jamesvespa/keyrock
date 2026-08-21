//! Terminal client for the aggregator's gRPC stream.
//!
//! Default mode renders a live ratatui order-book ladder (bids/asks side by
//! side, colour-coded by exchange). `--once` instead prints a single summary
//! as JSON (the challenge's example format) and exits — handy for scripting
//! and smoke tests without grpcurl.

use std::error::Error;

use clap::Parser;
use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use futures::StreamExt;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::Line;
use ratatui::widgets::{Block, Paragraph, Row, Table};
use ratatui::Frame;
use serde_json::json;
use tonic::Streaming;

use orderbook_aggregator::proto::orderbook_aggregator_client::OrderbookAggregatorClient;
use orderbook_aggregator::proto::{Empty, Level, Summary};

/// Streams the combined order book from the aggregator.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// gRPC endpoint of the aggregator server
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    addr: String,

    /// Print one summary as JSON and exit instead of running the TUI
    #[arg(long)]
    once: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let mut client = OrderbookAggregatorClient::connect(args.addr.clone()).await?;
    let mut stream = client.book_summary(Empty {}).await?.into_inner();

    if args.once {
        let summary = stream
            .message()
            .await?
            .ok_or("stream ended without a summary")?;
        println!("{}", serde_json::to_string_pretty(&to_json(&summary))?);
        return Ok(());
    }

    let mut terminal = ratatui::init();
    let result = tui_loop(&mut terminal, &mut stream).await;
    ratatui::restore();
    result
}

fn to_json(s: &Summary) -> serde_json::Value {
    let side = |levels: &[Level]| {
        levels
            .iter()
            .map(|l| json!({"exchange": l.exchange, "price": l.price, "amount": l.amount}))
            .collect::<Vec<_>>()
    };
    json!({"spread": s.spread, "asks": side(&s.asks), "bids": side(&s.bids)})
}

#[derive(Default)]
struct App {
    summary: Option<Summary>,
    updates: u64,
}

async fn tui_loop(
    terminal: &mut ratatui::DefaultTerminal,
    stream: &mut Streaming<Summary>,
) -> Result<(), Box<dyn Error>> {
    let mut events = EventStream::new();
    let mut app = App::default();
    loop {
        terminal.draw(|frame| draw(frame, &app))?;
        tokio::select! {
            msg = stream.message() => match msg? {
                Some(summary) => {
                    app.updates += 1;
                    app.summary = Some(summary);
                }
                None => return Err("server closed the stream".into()),
            },
            event = events.next() => {
                if let Some(Ok(Event::Key(key))) = event {
                    if key.kind == KeyEventKind::Press
                        && matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
                    {
                        return Ok(());
                    }
                }
            }
        }
    }
}

fn draw(frame: &mut Frame, app: &App) {
    let [header, body] =
        Layout::vertical([Constraint::Length(3), Constraint::Min(0)]).areas(frame.area());

    frame.render_widget(header_widget(app), header);

    let [left, right] =
        Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)]).areas(body);
    let empty = Vec::new();
    let (bids, asks) = match &app.summary {
        Some(s) => (&s.bids, &s.asks),
        None => (&empty, &empty),
    };
    render_side(frame, left, "Bids", bids, Color::Green);
    render_side(frame, right, "Asks", asks, Color::Red);
}

fn header_widget(app: &App) -> Paragraph<'_> {
    let line = match &app.summary {
        Some(s) => {
            let mid = match (s.bids.first(), s.asks.first()) {
                (Some(b), Some(a)) => Some((b.price + a.price) / 2.0),
                _ => None,
            };
            let bps = mid
                .filter(|m| *m > 0.0)
                .map(|m| format!(" ({:.2} bps)", s.spread / m * 10_000.0))
                .unwrap_or_default();
            Line::from(format!(
                "spread: {:.8}{bps}    updates: {}    q to quit",
                s.spread, app.updates
            ))
        }
        None => Line::from("waiting for first summary… (q to quit)"),
    };
    Paragraph::new(line).block(Block::bordered().title("Combined order book"))
}

fn exchange_color(name: &str) -> Color {
    match name {
        "binance" => Color::Yellow,
        "bitstamp" => Color::Cyan,
        _ => Color::White,
    }
}

fn render_side(frame: &mut Frame, area: Rect, title: &str, levels: &[Level], price_color: Color) {
    let rows = levels.iter().map(|l| {
        Row::new([
            Line::from(l.exchange.clone()).style(exchange_color(&l.exchange)),
            Line::from(format!("{:.8}", l.price)).style(price_color),
            Line::from(format!("{:.8}", l.amount)),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Min(14),
            Constraint::Min(14),
        ],
    )
    .header(
        Row::new(["exchange", "price", "amount"]).style(Style::new().add_modifier(Modifier::BOLD)),
    )
    .block(Block::bordered().title(title.bold()));
    frame.render_widget(table, area);
}
