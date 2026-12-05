//! Measures an agent-bots release binary against its budgets.
//!
//! Usage: `budgets <path to agent-bots>`. Prints one line per budget and
//! exits non-zero when any budget fails. `scripts/budgets` builds the binary
//! and runs this.
//!
//! Everything runs on loopback: the bot is started with a config that has
//! only a `[cookout]` table, pointing at a fake board this tool serves, and
//! its agent is `budgets-fake-agent` (built beside this binary), which answers
//! at once. No Discord, Slack or model is contacted.
//!
//! "Ready" means the bot's event-consumption loop is running: the cookout
//! source reads its inbox right after its event stream has connected, and
//! the board's inbox lists one mention from a human who is not in
//! `allowed_humans`. The bot refuses that mention without starting the agent
//! and acknowledges it, so the board receiving `POST /v1/ack` for it proves
//! the inbox response was received, parsed and handled. Ready is that
//! acknowledge's arrival; a bot that never sends it fails the measurement.

use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// The budgets. PROVISIONAL: the owner has not set limits yet. These are
/// generic starting points for the four measures; the first measured build (on
/// an Apple silicon Mac mini) passes each with headroom. They are replaced by
/// the limits the owner agrees, which then also go into the README.
const BUDGETS: [Budget; 4] = [
    Budget {
        name: "binary size",
        unit: Unit::Bytes,
        limit: 15_000_000,
        measure: binary_size,
    },
    Budget {
        name: "idle memory",
        unit: Unit::Bytes,
        limit: 30_000_000,
        measure: idle_memory,
    },
    Budget {
        name: "start to ready",
        unit: Unit::Micros,
        limit: 50_000,
        measure: start_to_ready,
    },
    Budget {
        name: "message overhead",
        unit: Unit::Micros,
        limit: 20_000,
        measure: message_overhead,
    },
];

/// Starts of the bot whose time to ready is measured; the median counts.
const START_RUNS: usize = 21;
/// Mentions whose overhead is measured; the median counts.
const MESSAGE_RUNS: usize = 21;
/// How long the bot idles after it is ready before its memory is read.
const IDLE_WAIT: Duration = Duration::from_secs(3);
/// How long the bot may take to get ready, answer, or stop.
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// The agent the bot runs as on the fake board, the human who mentions it,
/// and the variable holding the agent's key.
const AGENT: &str = "budgets/bot";
const HUMAN: &str = "tester";
/// The human whose mention waits in the inbox at start: not in
/// `allowed_humans`, so the bot only acknowledges it.
const STRANGER: &str = "stranger";
/// The ID of that mention. Mentions written to the stream use 1000 and up.
const READY_MENTION: u64 = 1;
const KEY_ENV: &str = "COOKOUT_KEY_BUDGETS";
const FAKE_AGENT: &str = "budgets-fake-agent";
/// The file the fake agent writes its own run time to, in the project.
const AGENT_NANOS: &str = "agent-nanos";

struct Budget {
    name: &'static str,
    unit: Unit,
    /// Measured values must stay strictly below this, in `unit`.
    limit: u64,
    measure: fn(&Path) -> Result<Measurement, String>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Unit {
    Bytes,
    Micros,
}

impl Unit {
    /// Formats `value` in MB (10^6 bytes) or ms, two decimals.
    fn format(self, value: u64) -> String {
        match self {
            Unit::Bytes => format!("{:.2} MB", value as f64 / 1e6),
            Unit::Micros => format!("{:.2} ms", value as f64 / 1e3),
        }
    }
}

#[derive(Debug)]
enum Measurement {
    Value {
        value: u64,
        detail: String,
    },
    // No budget skips today; kept so a measurement that cannot be made
    // honestly says so instead of printing a number.
    #[allow(dead_code)]
    Skip(String),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Verdict {
    Pass,
    Fail,
    Skip,
}

impl Verdict {
    fn label(self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::Fail => "FAIL",
            Verdict::Skip => "SKIP",
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [binary] = args.as_slice() else {
        eprintln!("usage: budgets <path to agent-bots release binary>");
        return ExitCode::from(2);
    };
    match run(&BUDGETS, Path::new(binary), &mut io::stdout()) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("budgets: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Measures every budget, prints one line each, and returns whether none failed.
fn run(budgets: &[Budget], binary: &Path, out: &mut impl Write) -> io::Result<bool> {
    let mut all_ok = true;
    for budget in budgets {
        let (verdict, line) = assess(budget, (budget.measure)(binary));
        writeln!(out, "{line}")?;
        out.flush()?;
        all_ok &= verdict != Verdict::Fail;
    }
    Ok(all_ok)
}

/// Judges one measurement against its budget and formats the report line.
fn assess(budget: &Budget, measured: Result<Measurement, String>) -> (Verdict, String) {
    let limit = budget.unit.format(budget.limit);
    let mut line = format!("{:<18}", budget.name);
    let verdict = match measured {
        Ok(Measurement::Value { value, detail }) => {
            let verdict = judge(value, budget.limit);
            let _ = write!(
                line,
                " {:>10}  limit {limit:>9}  {}",
                budget.unit.format(value),
                verdict.label()
            );
            if !detail.is_empty() {
                let _ = write!(line, "  ({detail})");
            }
            verdict
        }
        Ok(Measurement::Skip(reason)) => {
            let _ = write!(line, " {:>10}  limit {limit:>9}  SKIP  ({reason})", "-");
            Verdict::Skip
        }
        Err(error) => {
            let _ = write!(line, " {:>10}  limit {limit:>9}  FAIL  ({error})", "error");
            Verdict::Fail
        }
    };
    (verdict, line)
}

/// The limits read "under": a value equal to the limit fails.
fn judge(value: u64, limit: u64) -> Verdict {
    if value < limit {
        Verdict::Pass
    } else {
        Verdict::Fail
    }
}

fn binary_size(binary: &Path) -> Result<Measurement, String> {
    let size = std::fs::metadata(binary)
        .map_err(|error| format!("{}: {error}", binary.display()))?
        .len();
    Ok(Measurement::Value {
        value: size,
        detail: String::new(),
    })
}

fn idle_memory(binary: &Path) -> Result<Measurement, String> {
    let setup = Setup::new(binary)?;
    let (bot, _) = setup.start()?;
    thread::sleep(IDLE_WAIT);
    let kib = resident_kib(bot.pid())?;
    bot.stop()?;
    Ok(Measurement::Value {
        value: kib * 1024,
        detail: format!("RSS {} s after ready", IDLE_WAIT.as_secs()),
    })
}

fn start_to_ready(binary: &Path) -> Result<Measurement, String> {
    let setup = Setup::new(binary)?;
    let mut samples = Vec::with_capacity(START_RUNS);
    for _ in 0..START_RUNS {
        let (bot, took) = setup.start()?;
        samples.push(took);
        bot.stop()?;
    }
    Ok(median_of(samples, "", START_RUNS))
}

/// From the moment a mention is written to the bot's event stream to the
/// moment its reply reaches the board, minus the time the agent took by its
/// own count. Starting the agent's process counts as the bot's overhead.
fn message_overhead(binary: &Path) -> Result<Measurement, String> {
    let setup = Setup::new(binary)?;
    let (mut bot, _) = setup.start()?;
    let nanos_file = setup.project().join(AGENT_NANOS);
    let mut samples = Vec::with_capacity(MESSAGE_RUNS);
    let mut agent_total = Duration::ZERO;
    for i in 0..MESSAGE_RUNS {
        let _ = std::fs::remove_file(&nanos_file);
        // A new thread each time, so every mention starts a fresh run.
        let id = 1000 + i as u64;
        let sent = setup.board.mention(id)?;
        let (answered, replied) = setup.board.wait_for(&mut bot, |seen| match seen {
            Seen::Reply {
                thread,
                answered,
                at,
            } if thread == id => Some((answered, at)),
            _ => None,
        })?;
        if !answered {
            return Err(format!(
                "the reply to mention {id} is not the agent's answer: {}",
                bot.log_tail()
            ));
        }
        setup.board.wait_for(&mut bot, |seen| match seen {
            Seen::Ack { message, .. } if message == id => Some(()),
            _ => None,
        })?;
        let agent = read_agent_time(&nanos_file)?;
        agent_total += agent;
        let total = replied.saturating_duration_since(sent);
        samples.push(total.saturating_sub(agent));
    }
    bot.stop()?;
    let agent_mean = agent_total / MESSAGE_RUNS as u32;
    Ok(median_of(
        samples,
        &format!(
            ", agent's own time {} on average taken out",
            Unit::Micros.format(agent_mean.as_micros() as u64)
        ),
        MESSAGE_RUNS,
    ))
}

fn median_of(mut samples: Vec<Duration>, extra: &str, runs: usize) -> Measurement {
    samples.sort();
    let micros = |d: Duration| Unit::Micros.format(d.as_micros() as u64);
    Measurement::Value {
        value: samples[samples.len() / 2].as_micros() as u64,
        detail: format!(
            "median of {runs}, min {}, max {}{extra}",
            micros(samples[0]),
            micros(samples[samples.len() - 1]),
        ),
    }
}

fn read_agent_time(path: &Path) -> Result<Duration, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("the fake agent left no {AGENT_NANOS}: {error}"))?;
    text.trim()
        .parse()
        .map(Duration::from_nanos)
        .map_err(|_| format!("the fake agent wrote {text:?} to {AGENT_NANOS}"))
}

/// Resident set size in KiB, from `ps`.
fn resident_kib(pid: u32) -> Result<u64, String> {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .map_err(|error| format!("ps: {error}"))?;
    let text = String::from_utf8_lossy(&output.stdout);
    text.trim()
        .parse()
        .map_err(|_| format!("ps printed {text:?} for pid {pid}"))
}

/// A scratch folder with the bot's config, its project and state, and the
/// fake board it points at. The folder is removed on drop.
struct Setup {
    binary: PathBuf,
    dir: PathBuf,
    board: Board,
}

impl Setup {
    fn new(binary: &Path) -> Result<Self, String> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let fake_agent = std::env::current_exe()
            .map_err(|error| format!("locating this binary: {error}"))?
            .with_file_name(FAKE_AGENT);
        if !fake_agent.is_file() {
            return Err(format!("{} is missing", fake_agent.display()));
        }
        let dir = std::env::temp_dir().join(format!(
            "agent-bots-budgets-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let board = Board::start()?;
        let setup = Setup {
            binary: binary.to_path_buf(),
            dir,
            board,
        };
        std::fs::create_dir_all(setup.project())
            .map_err(|error| format!("creating {}: {error}", setup.dir.display()))?;
        let config = format!(
            "state_path = {state}\n\
             prompt_template = \"{{task}}\"\n\
             \n\
             [executors.claude]\n\
             command = {agent}\n\
             \n\
             [cookout]\n\
             url = \"http://{addr}\"\n\
             allowed_humans = [\"{HUMAN}\"]\n\
             \n\
             [[cookout.agent]]\n\
             name = \"{AGENT}\"\n\
             key_env = \"{KEY_ENV}\"\n\
             project = {project}\n\
             executor = \"claude\"\n",
            state = toml_string(&setup.dir.join("state").join("agent-bots.db")),
            agent = toml_string(&fake_agent),
            addr = setup.board.addr,
            project = toml_string(&setup.project()),
        );
        std::fs::write(setup.config(), config)
            .map_err(|error| format!("writing the config: {error}"))?;
        Ok(setup)
    }

    fn project(&self) -> PathBuf {
        self.dir.join("project")
    }

    fn config(&self) -> PathBuf {
        self.dir.join("agent-bots.toml")
    }

    /// Starts the bot and returns it once it is ready, with how long that took.
    fn start(&self) -> Result<(Bot, Duration), String> {
        let log_path = self.dir.join("bot.log");
        let log = File::create(&log_path).map_err(|error| format!("bot.log: {error}"))?;
        self.board.drain();
        let started = Instant::now();
        // A clean environment: no platform token reaches the bot.
        let child = Command::new(&self.binary)
            .arg(self.config())
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", &self.dir)
            .env(KEY_ENV, "ak_budgets")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .map_err(|error| format!("starting {}: {error}", self.binary.display()))?;
        let mut bot = Bot { child, log_path };
        let ready = self.board.wait_for(&mut bot, |seen| match seen {
            Seen::Ack { message, at } if message == READY_MENTION => Some(at),
            _ => None,
        })?;
        Ok((bot, ready.saturating_duration_since(started)))
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A TOML basic string holding `path`.
fn toml_string(path: &Path) -> String {
    let text = path.display().to_string();
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// A running `agent-bots`. Stopped on drop.
struct Bot {
    child: Child,
    log_path: PathBuf,
}

impl Bot {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// An error if the bot has exited, with the end of its log.
    fn check_running(&mut self) -> Result<(), String> {
        match self.child.try_wait() {
            Ok(None) => Ok(()),
            Ok(Some(status)) => Err(format!(
                "agent-bots exited with {status}: {}",
                self.log_tail()
            )),
            Err(error) => Err(error.to_string()),
        }
    }

    fn log_tail(&self) -> String {
        let log = std::fs::read_to_string(&self.log_path).unwrap_or_default();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(3)..].join(" / ")
    }

    /// Sends SIGINT, which the bot handles as a clean shutdown, and checks it
    /// exits successfully.
    fn stop(mut self) -> Result<(), String> {
        let status = self.interrupt()?;
        if status.success() {
            Ok(())
        } else {
            Err(format!(
                "agent-bots exited with {status} after SIGINT: {}",
                self.log_tail()
            ))
        }
    }

    fn interrupt(&mut self) -> Result<std::process::ExitStatus, String> {
        if let Some(status) = self.child.try_wait().map_err(|e| e.to_string())? {
            return Ok(status);
        }
        Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status()
            .map_err(|error| format!("kill: {error}"))?;
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().map_err(|e| e.to_string())? {
                return Ok(status);
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                return Err("agent-bots did not exit within 10 s of SIGINT".to_owned());
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Drop for Bot {
    fn drop(&mut self) {
        let _ = self.interrupt();
    }
}

/// What the fake board saw, with when it saw it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Seen {
    /// `POST /v1/messages` replying in `thread`; `answered` when the reply
    /// carries the fake agent's answer rather than an error.
    Reply {
        thread: u64,
        answered: bool,
        at: Instant,
    },
    /// `POST /v1/ack` for `message`. For [`READY_MENTION`] this marks the
    /// bot ready.
    Ack { message: u64, at: Instant },
}

/// A fake cookout board on loopback: it answers the requests the bot's
/// cookout source makes and reports them as [`Seen`].
struct Board {
    addr: SocketAddr,
    seen: Receiver<Seen>,
    /// The bot's open event stream.
    stream: Arc<Mutex<Option<TcpStream>>>,
    stop: Arc<AtomicBool>,
}

impl Board {
    fn start() -> Result<Self, String> {
        let listener =
            TcpListener::bind(("127.0.0.1", 0)).map_err(|error| format!("fake board: {error}"))?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let (tx, seen) = mpsc::channel();
        let stream = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let (open, stopping) = (stream.clone(), stop.clone());
        thread::spawn(move || {
            let next_id = Arc::new(AtomicU64::new(1_000_000));
            for socket in listener.incoming() {
                if stopping.load(Ordering::Relaxed) {
                    return;
                }
                let Ok(socket) = socket else { continue };
                let (tx, open, next_id) = (tx.clone(), open.clone(), next_id.clone());
                thread::spawn(move || {
                    let _ = serve(socket, &tx, &open, &next_id);
                });
            }
        });
        Ok(Board {
            addr,
            seen,
            stream,
            stop,
        })
    }

    fn drain(&self) {
        while self.seen.try_recv().is_ok() {}
    }

    /// Writes a mention of the agent with message ID `id` to the open event
    /// stream; returns when it was written.
    fn mention(&self, id: u64) -> Result<Instant, String> {
        let event = mention_event(id);
        let mut open = self.stream.lock().unwrap();
        let stream = open.as_mut().ok_or("the bot has no event stream open")?;
        let sent = Instant::now();
        stream
            .write_all(event.as_bytes())
            .and_then(|()| stream.flush())
            .map_err(|error| format!("writing the mention: {error}"))?;
        Ok(sent)
    }

    /// Waits for the first [`Seen`] that `pick` takes, failing when the bot
    /// exits or [`WAIT_TIMEOUT`] passes.
    fn wait_for<T>(&self, bot: &mut Bot, pick: impl Fn(Seen) -> Option<T>) -> Result<T, String> {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            match self.seen.recv_timeout(Duration::from_millis(20)) {
                Ok(seen) => {
                    if let Some(found) = pick(seen) {
                        return Ok(found);
                    }
                }
                Err(RecvTimeoutError::Timeout) => bot.check_running()?,
                Err(RecvTimeoutError::Disconnected) => return Err("the fake board stopped".into()),
            }
            if Instant::now() > deadline {
                bot.check_running()?;
                return Err(format!(
                    "no answer from agent-bots within {} s: {}",
                    WAIT_TIMEOUT.as_secs(),
                    bot.log_tail()
                ));
            }
        }
    }
}

impl Drop for Board {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        // Wakes the accept loop so it sees `stop`.
        let _ = TcpStream::connect_timeout(&self.addr, IO_TIMEOUT);
        if let Some(stream) = self.stream.lock().unwrap().take() {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }
}

/// One request read off the socket.
#[derive(Debug, PartialEq)]
struct Request {
    method: String,
    path: String,
    body: String,
}

fn read_request(reader: &mut impl BufRead) -> io::Result<Request> {
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Err(io::Error::other(format!("bad request line {line:?}")));
    };
    let path = target.split('?').next().unwrap_or(target).to_owned();
    let method = method.to_owned();
    let mut length = 0;
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let header = line.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().map_err(io::Error::other)?;
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok(Request {
        method,
        path,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

/// Answers one connection. The event stream's socket is kept in `open`; every
/// other request is answered and the connection closed.
fn serve(
    socket: TcpStream,
    seen: &Sender<Seen>,
    open: &Mutex<Option<TcpStream>>,
    next_id: &AtomicU64,
) -> io::Result<()> {
    socket.set_read_timeout(Some(IO_TIMEOUT))?;
    let mut writer = socket.try_clone()?;
    let request = read_request(&mut BufReader::new(socket))?;
    let arrived = Instant::now();
    let (status, body) = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/v1/events") => {
            // Held until the stream is stored: once `connected` is out the
            // bot reads its inbox and may get ready, and a mention must find
            // the stream then.
            let mut open = open.lock().unwrap();
            writer.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n\
                  : open\n\nevent: connected\ndata: {\"type\":\"connected\",\"connectionId\":1}\n\n",
            )?;
            writer.flush()?;
            *open = Some(writer);
            return Ok(());
        }
        ("GET", "/v1/whoami") => (
            200,
            format!(r#"{{"identity":{{"name":"{AGENT}","kind":"agent","owner":"budgets"}}}}"#),
        ),
        ("GET", "/v1/inbox") => (
            200,
            format!(
                r#"{{"items":[{}],"alerts":[]}}"#,
                mention_item(READY_MENTION, STRANGER)
            ),
        ),
        ("POST", "/v1/messages") => {
            let thread = json_u64(&request.body, "replyTo").unwrap_or(0);
            let _ = seen.send(Seen::Reply {
                thread,
                answered: request.body.contains(r#""text":"done"#),
                at: arrived,
            });
            let id = next_id.fetch_add(1, Ordering::Relaxed);
            let message = message_json(id, AGENT, "done", Some(thread));
            (
                201,
                format!(r#"{{"message":{message},"unknownMentions":[]}}"#),
            )
        }
        ("POST", "/v1/ack") => {
            let message = json_u64(&request.body, "messageId").unwrap_or(0);
            let _ = seen.send(Seen::Ack {
                message,
                at: arrived,
            });
            (
                200,
                format!(
                    r#"{{"readPosition":{{"channel":"general","thread":null,"messageId":{message}}}}}"#
                ),
            )
        }
        ("DELETE", path) if path.starts_with("/v1/events/") => {
            (200, r#"{"closed":true}"#.to_owned())
        }
        _ => (
            404,
            r#"{"error":{"code":"not_found","message":"no"}}"#.to_owned(),
        ),
    };
    write!(
        writer,
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )?;
    writer.flush()
}

/// The number after `"key":` in a flat JSON object, if there is one.
fn json_u64(json: &str, key: &str) -> Option<u64> {
    let rest = json.split_once(&format!("\"{key}\":"))?.1.trim_start();
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

fn message_json(id: u64, author: &str, text: &str, reply_to: Option<u64>) -> String {
    let (kind, reply_to) = match reply_to {
        Some(thread) => ("reply", thread.to_string()),
        None => ("top-level", "null".to_owned()),
    };
    format!(
        r#"{{"id":{id},"channel":"general","author":{{"name":"{author}","owner":null}},"kind":"{kind}","text":"{text}","mentions":["{AGENT}"],"createdAt":"2026-01-01T00:00:00.000Z","replyTo":{reply_to}}}"#
    )
}

/// An inbox item: `author` mentions the agent in a new thread.
fn mention_item(id: u64, author: &str) -> String {
    let message = message_json(id, author, &format!("@{AGENT} ping"), None);
    format!(
        r#"{{"reasons":["mention"],"channel":{{"name":"general"}},"parent":{message},"message":{message}}}"#
    )
}

/// An `inbox-item` event: `HUMAN` mentions the agent in a new thread.
fn mention_event(id: u64) -> String {
    let item = mention_item(id, HUMAN);
    format!("event: inbox-item\nid: {id}\ndata: {{\"type\":\"inbox-item\",\"item\":{item}}}\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn fixed(value: u64) -> Result<Measurement, String> {
        Ok(Measurement::Value {
            value,
            detail: String::new(),
        })
    }

    fn budget_with_limit(limit: u64, measure: fn(&Path) -> Result<Measurement, String>) -> Budget {
        Budget {
            name: "test",
            unit: Unit::Bytes,
            limit,
            measure,
        }
    }

    #[test]
    fn a_value_at_or_over_the_limit_fails() {
        assert_eq!(judge(99, 100), Verdict::Pass);
        assert_eq!(judge(100, 100), Verdict::Fail);
        assert_eq!(judge(101, 100), Verdict::Fail);
    }

    #[test]
    fn a_real_measurement_against_a_tiny_limit_fails_the_run() {
        // This test's own executable stands in for the agent-bots binary.
        let binary = std::env::current_exe().unwrap();
        let budgets = [budget_with_limit(1, binary_size)];
        let mut out = Vec::new();
        let all_ok = run(&budgets, &binary, &mut out).unwrap();
        let report = String::from_utf8(out).unwrap();
        print!("{report}");
        assert!(!all_ok);
        assert!(report.contains("FAIL"), "{report}");

        let budgets = [budget_with_limit(u64::MAX, binary_size)];
        assert!(run(&budgets, &binary, &mut Vec::new()).unwrap());
    }

    #[test]
    fn the_shipped_limits_fail_values_above_them() {
        for budget in &BUDGETS {
            let (verdict, line) = assess(budget, fixed(budget.limit + 1));
            assert_eq!(verdict, Verdict::Fail, "{line}");
            let (verdict, line) = assess(budget, fixed(budget.limit - 1));
            assert_eq!(verdict, Verdict::Pass, "{line}");
        }
    }

    #[test]
    fn a_skip_does_not_fail_the_run_but_an_error_does() {
        let skip: fn(&Path) -> _ = |_| Ok(Measurement::Skip("not yet".to_owned()));
        let error: fn(&Path) -> _ = |_| Err("broken".to_owned());
        let mut out = Vec::new();
        assert!(run(&[budget_with_limit(1, skip)], Path::new("x"), &mut out).unwrap());
        assert!(String::from_utf8(out).unwrap().contains("SKIP  (not yet)"));
        assert!(
            !run(
                &[budget_with_limit(1, error)],
                Path::new("x"),
                &mut Vec::new()
            )
            .unwrap()
        );
    }

    #[test]
    fn units_format_as_mb_and_ms() {
        assert_eq!(Unit::Bytes.format(12_345_678), "12.35 MB");
        assert_eq!(Unit::Micros.format(1_500), "1.50 ms");
    }

    /// One request to the fake board; returns the raw response.
    fn ask(board: &Board, request: &str) -> String {
        let mut stream = TcpStream::connect(board.addr).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    fn next_seen(board: &Board) -> Seen {
        board.seen.recv_timeout(IO_TIMEOUT).unwrap()
    }

    #[test]
    fn the_fake_board_lists_a_strangers_mention_and_reports_replies_and_acks() {
        let board = Board::start().unwrap();
        let whoami = ask(&board, "GET /v1/whoami HTTP/1.1\r\n\r\n");
        assert!(whoami.starts_with("HTTP/1.1 200"), "{whoami}");
        assert!(whoami.contains(r#""name":"budgets/bot","kind":"agent""#));

        let inbox = ask(&board, "GET /v1/inbox HTTP/1.1\r\n\r\n");
        assert!(inbox.starts_with("HTTP/1.1 200"), "{inbox}");
        assert!(inbox.contains(r#""reasons":["mention"]"#), "{inbox}");
        assert!(inbox.contains(r#""id":1,"#), "{inbox}");
        assert!(inbox.contains(r#""author":{"name":"stranger""#), "{inbox}");

        let body = r#"{"channel":"general","text":"done","replyTo":1007}"#;
        let posted = ask(
            &board,
            &format!(
                "POST /v1/messages HTTP/1.1\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            ),
        );
        assert!(posted.starts_with("HTTP/1.1 201"), "{posted}");
        assert!(matches!(
            next_seen(&board),
            Seen::Reply { thread: 1007, .. }
        ));

        let body = r#"{"messageId":1007}"#;
        ask(
            &board,
            &format!(
                "POST /v1/ack HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            ),
        );
        assert!(matches!(next_seen(&board), Seen::Ack { message: 1007, .. }));
    }

    #[test]
    fn a_mention_goes_out_on_the_open_stream() {
        let board = Board::start().unwrap();
        assert!(board.mention(1).is_err(), "no stream is open yet");
        let mut stream = TcpStream::connect(board.addr).unwrap();
        stream
            .write_all(b"GET /v1/events?as=runner HTTP/1.1\r\n\r\n")
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        while !line.starts_with("data: {\"type\":\"connected\"") {
            line.clear();
            reader.read_line(&mut line).unwrap();
        }
        board.mention(1001).unwrap();
        let mut event = String::new();
        while !event.contains("data: ") {
            reader.read_line(&mut event).unwrap();
        }
        assert!(event.contains("event: inbox-item"), "{event}");
        assert!(event.contains(r#""reasons":["mention"]"#), "{event}");
        assert!(event.contains(r#""id":1001"#), "{event}");
        assert!(event.contains(r#""author":{"name":"tester""#), "{event}");
    }

    #[test]
    fn reads_numbers_out_of_flat_json() {
        assert_eq!(json_u64(r#"{"replyTo":42,"x":1}"#, "replyTo"), Some(42));
        assert_eq!(json_u64(r#"{"replyTo": 7}"#, "replyTo"), Some(7));
        assert_eq!(json_u64(r#"{"replyTo":null}"#, "replyTo"), None);
        assert_eq!(json_u64("{}", "replyTo"), None);
    }
}
