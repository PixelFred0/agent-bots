//! The watch loop through a fake source: what a source cannot get wrong
//! because core does it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use super::*;
use crate::core::config::{Config, Destination, ExecutorKind};
use crate::core::poll::EventJob;
use crate::core::store::Registration;
use crate::executors::{ProgressSender, RunOutput};
use crate::test_support::poll::RecordingPoster;

const REGISTERED: u64 = 2002;
const CAP: usize = 2;

/// Lists the same events at every poll; `BASELINE` sets
/// [`EventSource::BASELINE_FIRST_POLL`].
struct Fake<const BASELINE: bool> {
    events: Vec<u64>,
    polls: Mutex<usize>,
}

fn fake<const BASELINE: bool>(events: &[u64]) -> Fake<BASELINE> {
    Fake {
        events: events.to_vec(),
        polls: Mutex::new(0),
    }
}

#[async_trait]
impl<const BASELINE: bool> EventSource for Fake<BASELINE> {
    const NAME: &'static str = "fake";
    const TITLE: &'static str = "Fake";
    const BASELINE_FIRST_POLL: bool = BASELINE;
    type Watch = ();
    type Event = u64;
    type Key = u64;

    fn watches(&self) -> Vec<()> {
        vec![()]
    }

    fn settings(&self, _: &()) -> WatchSettings {
        WatchSettings {
            name: "w".into(),
            store_key: "w".into(),
            destination: Destination::Discord(REGISTERED),
            poll_secs: 60,
            max_runs_per_hour: CAP,
            looks_for: "events".into(),
        }
    }

    async fn poll(&self, _: &mut (), _: DateTime<Utc>) -> anyhow::Result<Vec<u64>> {
        *self.polls.lock().unwrap() += 1;
        Ok(self.events.clone())
    }

    fn key(event: &u64) -> u64 {
        *event
    }

    fn describe(event: &u64) -> String {
        format!("event {event}")
    }

    async fn job(&self, _: &(), event: &u64) -> EventJob {
        EventJob {
            prompt: format!("prompt {event}"),
            title: format!("event {event}"),
            header: Rich::new().text(format!("ran {event}")),
            failed_header: Rich::new().text(format!("failed {event}")),
        }
    }

    fn skipped_notice(&self, _: &(), skipped: &[u64]) -> Rich {
        Rich::new().text(format!("skipped {skipped:?}"))
    }
}

/// Records each job; `during` runs inside each run, the way the owner could
/// change a registration while it executes.
#[derive(Default)]
struct Recording {
    jobs: Mutex<Vec<Job>>,
    #[allow(clippy::type_complexity)]
    during: Option<Box<dyn Fn() + Send + Sync>>,
}

#[async_trait]
impl Executor for Recording {
    async fn run(&self, job: &Job, _: &ProgressSender) -> anyhow::Result<RunOutput> {
        self.jobs.lock().unwrap().push(job.clone());
        if let Some(during) = &self.during {
            during();
        }
        Ok(RunOutput {
            reply: "Looked at it.".into(),
            reference: None,
        })
    }
}

impl Recording {
    fn titles(&self) -> Vec<String> {
        let jobs = self.jobs.lock().unwrap();
        jobs.iter().map(|job| job.title.clone()).collect()
    }
}

/// `[discord.auto_register]` over `root` (holding `example-project`), with
/// the given claude permission mode.
fn config(root: &Path, mode: &str) -> Config {
    std::fs::create_dir_all(root.join("example-project")).unwrap();
    Config::parse(&format!(
        r#"
prompt_template = "{{task}}"
[discord]
[discord.auto_register]
guild_id = 1
projects_root = "{root}"
executor = "claude"
[executors.claude]
permission_mode = "{mode}"
"#,
        root = root.display()
    ))
    .unwrap()
}

fn register(store: &Store, root: &Path, executor: ExecutorKind) {
    let registration = Registration {
        channel_id: REGISTERED,
        project: root.join("example-project"),
        executor,
        worktree: None,
    };
    store.register_channel("discord", &registration).unwrap();
}

/// Every executor kind runs on `executor`, so only the read-only rule keeps
/// a job off one that is not read-only.
fn runner(config: Config, store: Arc<Store>, executor: Arc<Recording>) -> ProactiveRunner {
    let executor: Arc<dyn Executor> = executor;
    let executors = HashMap::from([
        (ExecutorKind::Claude, executor.clone()),
        (ExecutorKind::T3, executor),
    ]);
    crate::test_support::proactive::runner(Arc::new(config), Arc::new(executors)).with_store(store)
}

struct World {
    _dir: tempfile::TempDir,
    root: PathBuf,
    store: Arc<Store>,
}

/// A projects root and a store with the channel registered on `executor`.
fn world(executor: ExecutorKind) -> World {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    register(&store, &root, executor);
    World {
        _dir: dir,
        root,
        store,
    }
}

fn now() -> DateTime<Utc> {
    crate::test_support::poll::utc("2026-12-01T10:00:00Z")
}

async fn watcher<S: EventSource<Watch = ()>>(source: &S, store: &Arc<Store>) -> Watcher<S> {
    Watcher::start(source, (), Some(store.clone()), now()).await
}

fn post_texts(poster: RecordingPoster) -> Vec<String> {
    let posts = poster.posts.into_inner().unwrap();
    posts.into_iter().map(|(_, text)| text).collect()
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn an_event_run_never_uses_a_target_that_is_not_read_only() {
    for (executor, mode) in [
        (ExecutorKind::T3, "plan"),
        (ExecutorKind::Claude, "acceptEdits"),
    ] {
        let world = world(executor);
        let recording = Arc::new(Recording::default());
        let runner = runner(
            config(&world.root, mode),
            world.store.clone(),
            recording.clone(),
        );
        let source = fake::<false>(&[1]);
        let mut watcher = watcher(&source, &world.store).await;
        let poster = RecordingPoster::default();
        watcher.tick(&source, &runner, &poster, &now).await.unwrap();
        assert_eq!(*source.polls.lock().unwrap(), 0, "{executor} {mode}");
        assert!(recording.titles().is_empty(), "{executor} {mode}");
        assert!(post_texts(poster).is_empty(), "{executor} {mode}");
    }

    // Read-only: the job runs in the route's project, nowhere else.
    let world = world(ExecutorKind::Claude);
    let recording = Arc::new(Recording::default());
    let runner = runner(
        config(&world.root, "plan"),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<false>(&[1]);
    let mut watcher = watcher(&source, &world.store).await;
    watcher
        .tick(&source, &runner, &RecordingPoster::default(), &now)
        .await
        .unwrap();
    let jobs = recording.jobs.lock().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].project, world.root.join("example-project"));
    assert_eq!(jobs[0].prompt, "prompt 1");
    assert_eq!(jobs[0].worktree, None);
    assert_eq!(jobs[0].continue_from, None);
}

/// Discord channel [`REGISTERED`] under `discord.channels` on `executor`,
/// with the given claude permission mode and a Sentry watch posting there,
/// as the file says it.
fn configured(root: &Path, executor: ExecutorKind, mode: &str) -> String {
    std::fs::create_dir_all(root.join("example-project")).unwrap();
    format!(
        r#"
prompt_template = "{{task}}"
[discord]
[[discord.channels]]
channel_id = {REGISTERED}
project = "{project}"
executor = "{executor}"
[executors.claude]
permission_mode = "{mode}"
[[sentry.watch]]
org = "example-org"
project = "example-project"
channel_id = {REGISTERED}
"#,
        project = root.join("example-project").display()
    )
}

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "cookout",
    feature = "github",
    feature = "sentry",
    feature = "posthog"
))]
#[tokio::test]
async fn a_configured_target_that_is_not_read_only_is_refused_too() {
    for (executor, mode) in [
        (ExecutorKind::T3, "plan"),
        (ExecutorKind::Claude, "acceptEdits"),
    ] {
        let world = world(ExecutorKind::Claude);
        let text = configured(&world.root, executor, mode);
        // The config load refuses it; a config that got past that check
        // (a bug there, or a later change) is still refused here.
        assert!(Config::parse(&text).is_err(), "{executor} {mode}");
        let config: Config = toml::from_str(&text).unwrap();
        let recording = Arc::new(Recording::default());
        let runner = runner(config, world.store.clone(), recording.clone());
        let source = fake::<false>(&[1]);
        let mut watcher = watcher(&source, &world.store).await;
        let poster = RecordingPoster::default();
        watcher.tick(&source, &runner, &poster, &now).await.unwrap();
        assert_eq!(*source.polls.lock().unwrap(), 0, "{executor} {mode}");
        assert!(recording.titles().is_empty(), "{executor} {mode}");
        assert!(post_texts(poster).is_empty(), "{executor} {mode}");
    }

    // claude in plan mode: the configured route runs the job.
    let world = world(ExecutorKind::T3);
    let text = configured(&world.root, ExecutorKind::Claude, "plan");
    let recording = Arc::new(Recording::default());
    let runner = runner(
        Config::parse(&text).unwrap(),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<false>(&[1]);
    let mut watcher = watcher(&source, &world.store).await;
    watcher
        .tick(&source, &runner, &RecordingPoster::default(), &now)
        .await
        .unwrap();
    let jobs = recording.jobs.lock().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].project, world.root.join("example-project"));
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn runs_stop_at_the_cap_and_one_notice_lists_the_rest() {
    let world = world(ExecutorKind::Claude);
    let recording = Arc::new(Recording::default());
    let runner = runner(
        config(&world.root, "plan"),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<false>(&[1, 2, 3, 4]);
    let mut watcher = watcher(&source, &world.store).await;
    let poster = RecordingPoster::default();
    watcher.tick(&source, &runner, &poster, &now).await.unwrap();
    assert_eq!(recording.titles(), vec!["event 1", "event 2"]);
    let posts = post_texts(poster);
    assert_eq!(posts.len(), 3, "{posts:?}");
    assert!(posts[0].starts_with("ran 1\n"), "{posts:?}");
    assert!(posts[1].starts_with("ran 2\n"), "{posts:?}");
    assert_eq!(posts[2], "skipped [3, 4]");
    // The skipped ones count as seen, here and after a restart.
    let mut seen: Vec<String> = world
        .store
        .seen_since("fake", "w", 0)
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    seen.sort();
    assert_eq!(seen, vec!["1", "2", "3", "4"]);
    let mut restarted = self::watcher(&source, &world.store).await;
    let poster = RecordingPoster::default();
    restarted
        .tick(&source, &runner, &poster, &now)
        .await
        .unwrap();
    assert_eq!(recording.titles().len(), 2);
    assert!(post_texts(poster).is_empty());
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn an_event_runs_once_however_often_it_is_listed() {
    let world = world(ExecutorKind::Claude);
    let recording = Arc::new(Recording::default());
    let runner = runner(
        config(&world.root, "plan"),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<false>(&[1, 1]);
    let mut watcher = watcher(&source, &world.store).await;
    let poster = RecordingPoster::default();
    watcher.tick(&source, &runner, &poster, &now).await.unwrap();
    let later = fake::<false>(&[1, 2]);
    watcher.tick(&later, &runner, &poster, &now).await.unwrap();
    assert_eq!(recording.titles(), vec!["event 1", "event 2"]);
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn a_target_that_stops_being_read_only_mid_batch_runs_nothing_more() {
    let world = world(ExecutorKind::Claude);
    let (store, root) = (world.store.clone(), world.root.clone());
    let recording = Arc::new(Recording {
        jobs: Mutex::default(),
        // Re-registered with t3 while the first run executes.
        during: Some(Box::new(move || register(&store, &root, ExecutorKind::T3))),
    });
    let runner = runner(
        config(&world.root, "plan"),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<false>(&[1, 2]);
    let mut watcher = watcher(&source, &world.store).await;
    let poster = RecordingPoster::default();
    watcher.tick(&source, &runner, &poster, &now).await.unwrap();
    assert_eq!(recording.titles(), vec!["event 1"]);
    let seen: Vec<String> = world
        .store
        .seen_since("fake", "w", 0)
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(seen, vec!["1"], "the one not run is not seen");

    // Read-only again: the one left over runs at the next poll.
    register(&world.store, &world.root, ExecutorKind::Claude);
    let quiet = Arc::new(Recording::default());
    let runner = self::runner(
        config(&world.root, "plan"),
        world.store.clone(),
        quiet.clone(),
    );
    watcher.tick(&source, &runner, &poster, &now).await.unwrap();
    assert_eq!(quiet.titles(), vec!["event 2"]);
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn a_baseline_source_records_its_first_poll_without_runs() {
    let world = world(ExecutorKind::Claude);
    let recording = Arc::new(Recording::default());
    let runner = runner(
        config(&world.root, "plan"),
        world.store.clone(),
        recording.clone(),
    );
    let source = fake::<true>(&[1, 2]);
    let mut watcher = watcher(&source, &world.store).await;
    let poster = RecordingPoster::default();
    watcher.tick(&source, &runner, &poster, &now).await.unwrap();
    assert!(recording.titles().is_empty());
    // A restart does not take the first poll again.
    let mut restarted = self::watcher(&source, &world.store).await;
    let later = fake::<true>(&[1, 2, 3]);
    restarted
        .tick(&later, &runner, &poster, &now)
        .await
        .unwrap();
    assert_eq!(recording.titles(), vec!["event 3"]);
    assert_eq!(post_texts(poster).len(), 1);
}
