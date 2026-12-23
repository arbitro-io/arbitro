//! arbitro-server — TCP message broker.

use std::process::ExitCode;

use arbitro_server::banner::{render, BannerContext};
use arbitro_server::logging::Logging;
use arbitro_server::{ArbitroServer, Config};

#[tokio::main]
async fn main() -> ExitCode {
    let version = concat!("arbitro-server ", env!("CARGO_PKG_VERSION"));
    let ended = match std::env::args().nth(1).as_deref() {
        None => run().await,
        Some("-V" | "--version") => {
            println!("{version}");
            Ok(())
        }
        Some("-h" | "--help") => {
            println!("{version}\n\n{}", include_str!("help.txt"));
            Ok(())
        }
        Some("--healthcheck") => arbitro_server::healthcheck().await,
        Some(other) => Err(format!("{other:?} is no option, see --help")),
    };
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("arbitro-server: {why}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let logging = Logging::start()?;
    let tell = |why: &String| tracing::error!(why, "the broker cannot run");
    let config = Config::from_env().inspect_err(tell)?;
    // To stderr and whatever the filter: stdout may be read by a machine.
    eprintln!("{}", render(&config, &BannerContext::new(&logging)));
    #[cfg(unix)]
    tokio::spawn(logging.change_on_hangup());
    ArbitroServer::new(config).run().await.map_err(|e| e.to_string()).inspect_err(tell)
}
