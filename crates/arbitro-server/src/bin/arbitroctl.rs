//! §7.2 — arbitroctl: minimal admin CLI for the Arbitro broker.
//!
//! Hand-rolled argument parsing (no `clap`). Each command prints a one-line
//! summary on stdout. Exits 0 on success, 1 on error with a clear message on
//! stderr.

use std::process::ExitCode;

use arbitro_client_tokio::{Client, ClientConfig, ClientError};

const USAGE: &str = "\
usage: arbitroctl <command> [args]
commands:
  list-streams
  list-consumers [--stream NAME]
  create-stream NAME [--filter F] [--max-msgs N] [--max-bytes B] [--max-age-secs S]
      without --filter it takes NAME.>
  delete-stream NAME
  purge-stream NAME
  drain-subject STREAM SUBJECT
  delete-message STREAM SEQ
  delete-consumer STREAM CONSUMER_NAME
  consumer-pending STREAM CONSUMER_NAME
env:
  ARBITRO_ADDR (default 127.0.0.1:9898)
  ARBITRO_TOKEN, for a broker that wants one";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&words).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(words: &[&str]) -> Result<(), String> {
    match *words {
        ["list-streams"] => print_streams(&connect().await?).await,
        ["list-consumers"] => print_consumers(&connect().await?).await,
        ["list-consumers", "--stream", stream] => {
            let client = connect().await?;
            print_consumers_of(&client, stream_id(&client, stream).await?).await
        }
        ["create-stream", name, ref options @ ..] => create_stream(name, options).await,
        ["delete-stream", name] => {
            connect().await?.delete_stream(name.as_bytes()).await.map_err(refused)?;
            say(format_args!("deleted stream={name}"))
        }
        ["purge-stream", name] => {
            connect().await?.purge_stream(name.as_bytes()).await.map_err(refused)?;
            say(format_args!("purged stream={name}"))
        }
        ["drain-subject", stream, subject] => {
            let (name, of) = (stream.as_bytes(), subject.as_bytes());
            connect().await?.drain_subject(name, of).await.map_err(refused)?;
            say(format_args!("drained stream={stream} subject={subject}"))
        }
        ["delete-message", stream, seq] => {
            let number = whole_number(seq)?;
            connect().await?.delete_message(stream.as_bytes(), number).await.map_err(refused)?;
            say(format_args!("deleted stream={stream} seq={seq}"))
        }
        ["delete-consumer", stream, consumer] => {
            let client = connect().await?;
            let id = consumer_id(&client, stream, consumer).await?;
            client.delete_consumer(id).await.map_err(refused)?;
            say(format_args!("deleted consumer={consumer} id={id}"))
        }
        ["consumer-pending", stream, consumer] => {
            let client = connect().await?;
            let id = consumer_id(&client, stream, consumer).await?;
            let pending = client.get_pending(id).await.map_err(refused)?;
            say(format_args!("consumer={consumer} id={id} ack_pending={pending}"))
        }
        _ => Err(format!("cannot read this command\n{USAGE}")),
    }
}

async fn create_stream(name: &str, options: &[&str]) -> Result<(), String> {
    let mut filter = format!("{name}.>");
    let (mut msgs, mut bytes, mut age_secs) = (0, 0, 0);
    for option in options.chunks(2) {
        match *option {
            ["--filter", value] => filter = value.to_string(),
            ["--max-msgs", value] => msgs = whole_number(value)?,
            ["--max-bytes", value] => bytes = whole_number(value)?,
            ["--max-age-secs", value] => age_secs = whole_number(value)?,
            _ => return Err(format!("cannot read {}\n{USAGE}", option.join(" "))),
        }
    }
    let (client, name_bytes) = (connect().await?, name.as_bytes());
    let created =
        client.create_stream(name_bytes, filter.as_bytes(), msgs, bytes, age_secs, 1, 0, 0, 0, 0);
    let id = number_in(&created.await.map_err(refused)?)?;
    say(format_args!("created stream={name} id={id} filter={filter}"))
}

async fn connect() -> Result<Client, String> {
    let addr = std::env::var("ARBITRO_ADDR").unwrap_or_else(|_| "127.0.0.1:9898".into());
    let config = ClientConfig { addr: addr.clone(), ..ClientConfig::default() };
    Client::connect(config).await.map_err(|e| format!("connect to {addr} failed: {e}"))
}

async fn stream_id(client: &Client, name: &str) -> Result<u32, String> {
    number_in(&client.get_stream(name.as_bytes()).await.map_err(refused)?)
}

async fn consumer_id(client: &Client, stream: &str, name: &str) -> Result<u32, String> {
    let stream = stream_id(client, stream).await?;
    number_in(&client.get_consumer(stream, name.as_bytes()).await.map_err(refused)?)
}

async fn print_streams(client: &Client) -> Result<(), String> {
    let streams = streams(client).await?;
    println!("streams ({}):", streams.len());
    for (id, name) in streams {
        println!("  {id:>6}  {name}");
    }
    Ok(())
}

async fn print_consumers(client: &Client) -> Result<(), String> {
    for (id, name) in streams(client).await? {
        println!("stream={name} ({id}):");
        print_consumers_of(client, id).await?;
    }
    Ok(())
}

async fn print_consumers_of(client: &Client, stream: u32) -> Result<(), String> {
    let list = client.list_consumers(stream, 0, 0).await.map_err(refused)?;
    let count = list.first_chunk().ok_or(CUT_SHORT)?;
    say(format_args!("  consumers ({})", u32::from_le_bytes(*count)))
}

async fn streams(client: &Client) -> Result<Vec<(u32, String)>, String> {
    let list = client.list_streams(0, 0).await.map_err(refused)?;
    streams_in(&list).ok_or(CUT_SHORT.into())
}

/// `[count u32]`, then `[id u32][name_len u16][name]` for each.
fn streams_in(list: &[u8]) -> Option<Vec<(u32, String)>> {
    let (count, mut rest) = list.split_first_chunk()?;
    let one = |_| {
        let (id, after) = rest.split_first_chunk()?;
        let (len, after) = after.split_first_chunk()?;
        let (name, after) = after.split_at_checked(u16::from_le_bytes(*len).into())?;
        rest = after;
        Some((u32::from_le_bytes(*id), String::from_utf8_lossy(name).into_owned()))
    };
    (0..u32::from_le_bytes(*count)).map(one).collect()
}

const CUT_SHORT: &str = "the answer of the broker is cut short";

/// The id that is the whole answer.
fn number_in(answer: &[u8]) -> Result<u32, String> {
    let id = answer.first_chunk().ok_or(CUT_SHORT)?;
    Ok(u32::from_le_bytes(*id))
}

fn whole_number(word: &str) -> Result<u64, String> {
    word.parse().map_err(|_| format!("{word} is not a whole number"))
}

fn refused(e: ClientError) -> String {
    e.to_string()
}

fn say(what: std::fmt::Arguments<'_>) -> Result<(), String> {
    println!("{what}");
    Ok(())
}
