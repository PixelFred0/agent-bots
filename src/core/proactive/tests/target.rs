use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use super::*;
use crate::core::proactive::{Outcome, Rich};
use crate::core::store::{Registration, Store};

const REGISTERED: u64 = 2002;

/// A config with one Discord channel (1001), `[discord.auto_register]`
/// over a projects root holding `example-project` and `other`, and the
/// given claude permission mode.
fn config(root: &Path, mode: &str) -> Config {
    for folder in ["example-project", "other"] {
        std::fs::create_dir_all(root.join(folder)).unwrap();
    }
    Config::parse(&format!(
        r#"
prompt_template = "{{task}}"
[discord]
[[discord.channels]]
channel_id = 1001
project = "{root}/other"
executor = "claude"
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

fn register(store: &Store, root: &Path, id: u64, executor: ExecutorKind) {
    store
        .register_channel(
            "discord",
            &Registration {
                channel_id: id,
                project: root.join("example-project"),
                executor,
                worktree: None,
            },
        )
        .unwrap();
}

fn runner(config: Config, store: Arc<Store>) -> ProactiveRunner {
    crate::test_support::proactive::runner(Arc::new(config), Arc::new(HashMap::new()))
        .with_store(store)
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn a_registered_channel_is_idle_until_it_registers_and_again_after_it_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let runner = runner(config(&root, "plan"), store.clone());
    let destination = Destination::Discord(REGISTERED);
    let mut presence = Presence::default();

    // At startup: not registered yet, idle (no error, no exit).
    let target = runner
        .target_for(&destination, "test", false, &mut presence)
        .await;
    assert!(target.is_none());
    assert_eq!(presence, Presence::Missing);

    // Registered later: used with the registration's project and executor.
    register(&store, &root, REGISTERED, ExecutorKind::Claude);
    let target = runner
        .target_for(&destination, "test", false, &mut presence)
        .await
        .unwrap();
    assert_eq!(target.route.project(), root.join("example-project"));
    assert_eq!(target.route.executor(), ExecutorKind::Claude);
    assert_eq!(presence, Presence::Ready);

    // Removed: the next run is skipped.
    assert!(store.unregister_channel("discord", REGISTERED).unwrap());
    let target = runner
        .target_for(&destination, "test", false, &mut presence)
        .await;
    assert!(target.is_none());
    assert_eq!(presence, Presence::Missing);
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn a_config_channel_wins_over_a_registration_with_the_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    register(&store, &root, 1001, ExecutorKind::T3);
    let runner = runner(config(&root, "plan"), store);
    let target = runner
        .resolve(&Destination::Discord(1001))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target.route.project(), root.join("other"));
    assert_eq!(target.route.executor(), ExecutorKind::Claude);

    // Without auto_register no registration is ever used.
    let mut config = config(&root, "plan");
    config.discord.auto_register = None;
    let store = Arc::new(Store::open_in_memory().unwrap());
    register(&store, &root, REGISTERED, ExecutorKind::Claude);
    let runner = super::tests::runner(config, store);
    assert!(
        runner
            .resolve(&Destination::Discord(REGISTERED))
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn event_runs_use_a_registered_channel_only_when_it_is_read_only_at_each_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let destination = Destination::Discord(REGISTERED);

    // Claude but not in plan mode: refused for events, fine for check-ins.
    register(&store, &root, REGISTERED, ExecutorKind::Claude);
    let edit = runner(config(&root, "acceptEdits"), store.clone());
    let mut presence = Presence::default();
    assert!(
        edit.target_for(&destination, "test", true, &mut presence)
            .await
            .is_none()
    );
    assert_eq!(presence, Presence::Refused);
    assert!(
        edit.target_for(&destination, "test", false, &mut Presence::default())
            .await
            .is_some()
    );

    // Plan mode: usable at resolution ...
    let plan = runner(config(&root, "plan"), store.clone());
    let mut presence = Presence::default();
    assert!(
        plan.target_for(&destination, "test", true, &mut presence)
            .await
            .is_some()
    );
    // ... and checked again before the next run: re-registered with t3.
    register(&store, &root, REGISTERED, ExecutorKind::T3);
    assert!(
        plan.target_for(&destination, "test", true, &mut presence)
            .await
            .is_none()
    );
    assert_eq!(presence, Presence::Refused);
}

/// A watch handler whose triage unregisters the channel during its first
/// run, the way the owner could while it executes.
struct Unregistering<'a> {
    store: Arc<Store>,
    route: TargetRoute,
    recheck: TargetRecheck<'a>,
    ran: std::sync::Mutex<Vec<u64>>,
}

#[async_trait]
impl crate::core::poll::EventHandler<u64> for Unregistering<'_> {
    fn describe(&self, event: &u64) -> String {
        event.to_string()
    }
    async fn triage(&self, event: &u64) -> Outcome {
        self.ran.lock().unwrap().push(*event);
        self.store
            .unregister_channel("discord", REGISTERED)
            .unwrap();
        Outcome::Silent
    }
    fn skipped_notice(&self, _: &[u64]) -> Rich {
        Rich::new()
    }
    async fn ready(&self) -> bool {
        crate::core::poll::Recheck::still_valid(&self.recheck, &*self.route).await
    }
}

#[cfg(all(feature = "discord", feature = "github"))]
#[tokio::test]
async fn a_registration_removed_during_a_run_stops_the_rest_of_the_batch_unseen() {
    use crate::core::poll::{RunBudget, WatchStore, act_on_events_at};
    use crate::test_support::poll::RecordingPoster;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = Arc::new(Store::open_in_memory().unwrap());
    register(&store, &root, REGISTERED, ExecutorKind::Claude);
    let runner = runner(config(&root, "plan"), store.clone());
    let destination = Destination::Discord(REGISTERED);
    let target = runner
        .target_for(&destination, "test", true, &mut Presence::default())
        .await
        .unwrap();
    let handler = Unregistering {
        store: store.clone(),
        route: target.route,
        recheck: TargetRecheck {
            runner: &runner,
            destination: &destination,
            label: "test",
        },
        ran: Default::default(),
    };
    let watch = WatchStore::new(store.clone(), "github", "owner/name".into(), "test".into());
    let now = chrono::Utc::now();
    let unrun = act_on_events_at(
        vec![1u64, 2, 3],
        &mut RunBudget::new(10),
        Some(&watch),
        &|e: &u64| e.to_string(),
        &|| now,
        10,
        &handler,
        &RecordingPoster::default(),
        &destination,
        "test",
    )
    .await;
    assert_eq!(handler.ran.into_inner().unwrap(), vec![1]);
    assert_eq!(unrun, vec![2, 3]);
    let seen: Vec<String> = store
        .seen_since("github", "owner/name", 0)
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(seen, vec!["1"], "the two not run are not seen");
}
