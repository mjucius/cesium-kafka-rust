use cesium_kafka::config::{self, Severity};
use cesium_kafka::health::{Health, info};
use cesium_kafka::http::{self, Response};
use cesium_kafka::metrics::Registry;
use cesium_kafka::{engine, logging};
use std::collections::BTreeMap;
use std::io::Write;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

const DEFAULT_CONFIG: &str = "/etc/cesium/cesium.yaml";
/// `EX_CONFIG` from sysexits.h.
const EXIT_CONFIG: u8 = 78;
const EXIT_FATAL: u8 = 1;
const USAGE: &str = "\
cesium-kafka: delayed message relay for Apache Kafka

Usage: cesium-kafka [--config <file>] [--check]

  --config <file>  Configuration file. Default: $CESIUM_CONFIG, else /etc/cesium/cesium.yaml
  --check          Validate the configuration and exit without connecting to Kafka
  --version        Print the version
  --help           Print this help
";

enum Command {
    Run { path: String, check: bool },
    Print(String),
}

fn parse(args: impl Iterator<Item = String>, env: &BTreeMap<String, String>) -> Result<Command, String> {
    let (mut path, mut check) = (None, false);
    let mut args = args.peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => path = Some(args.next().ok_or("--config requires a path argument")?),
            "--check" => check = true,
            "--version" | "-V" => return Ok(Command::Print(format!("cesium-kafka {}\n", env!("CARGO_PKG_VERSION")))),
            "--help" | "-h" => return Ok(Command::Print(USAGE.into())),
            other => match other.strip_prefix("--config=") {
                Some(p) => path = Some(p.to_owned()),
                None => return Err(format!("unknown argument {other}")),
            },
        }
    }
    let from_env = env.get("CESIUM_CONFIG").filter(|p| !p.trim().is_empty()).cloned();
    Ok(Command::Run { path: path.or(from_env).unwrap_or_else(|| DEFAULT_CONFIG.into()), check })
}

fn main() -> ExitCode {
    // Only UTF-8 variables can be meant for us.
    let env: BTreeMap<String, String> =
        std::env::vars_os().filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))).collect();
    logging::init(env.get("LOG_FORMAT").map(String::as_str), env.get("LOG_LEVEL").map(String::as_str));
    let args = std::env::args_os().skip(1).map(|a| a.to_string_lossy().into_owned());
    let (path, check) = match parse(args, &env) {
        Ok(Command::Run { path, check }) => (path, check),
        Ok(Command::Print(text)) => {
            let _ = std::io::stdout().write_all(text.as_bytes());
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            log::error!("invalid command line: {e}");
            return EXIT_CONFIG.into();
        }
    };
    log::info!("cesium-kafka {} loading {path}", env!("CARGO_PKG_VERSION"));
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) => {
            log::error!("cannot read the configuration file {path}: {e}");
            return EXIT_CONFIG.into();
        }
    };
    let loaded = match config::load(&path, &text, &env, config::memory_limit_bytes()) {
        Ok(l) => l,
        Err(report) => {
            log::error!("{}", report.render("the configuration is invalid"));
            return EXIT_CONFIG.into();
        }
    };
    logging::set_context("applicationId", &loaded.config.application_id);
    engine::log_findings(&loaded.report.0);
    if check {
        log::info!("the configuration is valid ({} warning(s))", loaded.report.count(Severity::Warning));
        return ExitCode::SUCCESS;
    }
    match run(loaded.config) {
        Ok(()) => {
            log::info!("stopped cleanly");
            ExitCode::SUCCESS
        }
        Err(e) => {
            log::error!("{e}");
            log::error!("exiting because of the problem above");
            EXIT_FATAL.into()
        }
    }
}

fn run(config: config::Config) -> Result<(), String> {
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        // The second signal ends the process at once. It is registered first so that the first
        // signal does not already see the flag it sets.
        let now = signal_hook::flag::register_conditional_shutdown(signal, i32::from(EXIT_FATAL), stop.clone());
        now.and_then(|_| signal_hook::flag::register(signal, stop.clone())).map_err(|e| format!("installing signal handlers: {e}"))?;
    }
    let registry = Arc::new(Registry::default());
    let health = Arc::new(Health::new(&config));
    let (h, r, info) = (health.clone(), registry.clone(), info(&config));
    let handler = move |path: &str| {
        let health = |(ok, body)| Response::json(if ok { 200 } else { 503 }, body);
        Some(match path {
            "/metrics" => Response { status: 200, json: false, body: r.render() },
            "/health/live" => health(h.liveness()),
            "/health/ready" => health(h.readiness()),
            "/info" => Response::json(200, info.clone()),
            _ => return None,
        })
    };
    let o = &config.observability;
    let address = http::serve(&o.bind_address, o.port, Arc::new(handler));
    let address = address.map_err(|e| format!("cannot listen on {}:{}: {e}", o.bind_address, o.port))?;
    log::info!("metrics and health on http://{address}");
    engine::run(&config, &health, &registry, &stop)
}

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
