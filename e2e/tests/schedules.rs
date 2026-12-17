//! End-to-end tests of `kumikit.schedules` (exit criterion E5):
//! - `command.run` "new" returns a declarative form with open workspaces and providers.
//! - `command.run` "create" saves a job and registers a kernel schedule.
//! - `schedule.run` fires the job and starts a thread whose `turn.started` carries
//!   `from: { plugin: "kumikit.schedules" }` and completes.
//! - A `reuse_thread` job sends subsequent runs into the same thread.
//! - Pausing (`schedule.setEnabled`) and deleting (`kumikit.schedules/delete`) work.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const DEADLINE: Duration = Duration::from_secs(60);

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn exe(name: &str) -> String {
    if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    }
}

struct Bins {
    kumikit: PathBuf,
    probe_dir: PathBuf,
    probe_wasm: PathBuf,
    schedules_wasm: PathBuf,
}

impl Bins {
    fn locate() -> Self {
        let k = std::env::var_os("KUMIKIT_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| repo_root().parent().unwrap().join("kumikit"));
        let b = Bins {
            kumikit: k.join("target/debug").join(exe("kumikit")),
            probe_dir: k.join("test-plugins/probe"),
            probe_wasm: k.join("target/kumikit-test/wasm32-wasip2/release/kumikit_test_probe.wasm"),
            schedules_wasm: repo_root().join("target/wasm32-wasip2/release/kumikit_schedules.wasm"),
        };
        for f in [&b.kumikit, &b.probe_wasm, &b.schedules_wasm] {
            assert!(f.is_file(), "{} is missing", f.display());
        }
        b
    }

    fn pack(&self, dir: &Path, out: &Path) {
        let o = Command::new(&self.kumikit)
            .args(["plugin", "pack"])
            .arg(dir)
            .arg("-o")
            .arg(out)
            .output()
            .unwrap();
        assert!(
            o.status.success(),
            "kumikit plugin pack {}: {}",
            dir.display(),
            String::from_utf8_lossy(&o.stderr)
        );
    }
}

struct Core {
    tmp: TempDir,
    workspace: PathBuf,
    core: Child,
    bridge: Child,
    stdin: ChildStdin,
    rx: mpsc::Receiver<Value>,
    next_id: u64,
    events: Vec<Value>,
}

impl Core {
    fn start(bins: &Bins) -> Self {
        let tmp = tempfile::Builder::new().prefix("kksch").tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let socket = if cfg!(windows) {
            format!(
                r"\\.\pipe\kksch-{}",
                tmp.path().file_name().unwrap().to_string_lossy()
            )
        } else {
            tmp.path().join("s.sock").to_string_lossy().into_owned()
        };
        let workspace = tmp.path().join("ws");
        std::fs::create_dir_all(&workspace).unwrap();

        let mut core = Command::new(&bins.kumikit)
            .args(["serve", "--socket", &socket, "--data-dir"])
            .arg(tmp.path().join("data"))
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = core.stdout.take().unwrap();
        let (ready_tx, ready_rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if line.starts_with("ready") {
                    let _ = ready_tx.send(());
                }
            }
        });
        ready_rx.recv_timeout(DEADLINE).expect("no ready line");

        let mut bridge = Command::new(&bins.kumikit)
            .args(["bridge", "--socket", &socket])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = bridge.stdin.take().unwrap();
        let out = bridge.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line)
                    && tx.send(v).is_err()
                {
                    break;
                }
            }
        });
        let mut c = Core {
            tmp,
            workspace,
            core,
            bridge,
            stdin,
            rx,
            next_id: 0,
            events: Vec::new(),
        };
        c.call(
            "core.hello",
            json!({ "protocol": "0.25", "client": { "name": "kumikit-schedules-e2e", "version": "0" } }),
        );
        c
    }

    fn recv(&mut self, deadline: Instant) -> Value {
        let left = deadline
            .checked_duration_since(Instant::now())
            .expect("deadline passed");
        self.rx.recv_timeout(left).expect("bridge closed")
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        self.try_call(method, params)
            .unwrap_or_else(|e| panic!("{method}: {e}"))
    }

    /// Like `call`, but hands back the protocol error.
    fn try_call(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        self.next_id += 1;
        let id = self.next_id;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        writeln!(self.stdin, "{req}").unwrap();
        self.stdin.flush().unwrap();
        let deadline = Instant::now() + DEADLINE;
        loop {
            let m = self.recv(deadline);
            if m["method"] == "events.event" {
                self.events.push(m["params"].clone());
            } else if m["id"] == json!(id) {
                return match m.get("error") {
                    Some(e) => Err(e.clone()),
                    None => Ok(m["result"].clone()),
                };
            }
        }
    }

    fn event(&mut self, topic: &str, deadline: Instant) -> Value {
        if let Some(i) = self.events.iter().position(|e| e["topic"] == topic) {
            return self.events.remove(i);
        }
        loop {
            let m = self.recv(deadline);
            if m["method"] == "events.event" {
                if m["params"]["topic"] == topic {
                    return m["params"].clone();
                }
                self.events.push(m["params"].clone());
            }
        }
    }

    fn install_dir(&mut self, bins: &Bins, name: &str, dir: &Path) -> Value {
        let kkp = self.tmp.path().join(format!("{name}.kkp"));
        bins.pack(dir, &kkp);
        let p = self.call("plugin.install", json!({ "path": kkp }))["plugin"].clone();
        self.call(
            "plugin.enable",
            json!({ "plugin": p["id"], "grant": p["requested"] }),
        )["plugin"]
            .clone()
    }

    /// The row of `kumikit.schedules`'s schedule `key` in `schedule.list`.
    fn schedule(&mut self, key: &str) -> Value {
        let list = self.call("schedule.list", json!({}));
        list["schedules"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["plugin"] == "kumikit.schedules" && s["key"] == key)
            .unwrap_or_else(|| panic!("no schedule {key}: {list}"))
            .clone()
    }

    fn run_schedule(&mut self, key: &str) {
        self.call(
            "schedule.run",
            json!({ "plugin": "kumikit.schedules", "key": key }),
        );
    }

    /// Asks until `ready` answers; a run ends a moment after its last event.
    fn until<T>(&mut self, what: &str, mut ready: impl FnMut(&mut Self) -> Option<T>) -> T {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(v) = ready(self) {
                return v;
            }
            assert!(Instant::now() < deadline, "never happened: {what}");
            std::thread::yield_now();
        }
    }

    /// The next thread created in the workspace, as announced.
    fn created_thread(&mut self, ws_topic: &str) -> Value {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let ev = self.event(ws_topic, deadline);
            if ev["kind"] == "thread.created" {
                return ev["data"]["thread"].clone();
            }
        }
    }

    /// Waits for the thread's next turn to end; returns the turn's `turn.started` data.
    fn finished_turn(&mut self, topic: &str) -> Value {
        let deadline = Instant::now() + DEADLINE;
        let mut started = Value::Null;
        loop {
            let ev = self.event(topic, deadline);
            if ev["kind"] == "turn.started" {
                started = ev["data"].clone();
            } else if ev["kind"] == "turn.ended" {
                assert_eq!(ev["data"]["outcome"], "done", "{ev}");
                return started;
            }
        }
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        let _ = self.bridge.kill();
        let _ = self.bridge.wait();
        let _ = self.core.kill();
        let _ = self.core.wait();
    }
}

/// A core with the probe provider, `kumikit.schedules` and one open workspace.
fn core_with_schedules(bins: &Bins) -> (Core, String) {
    let mut core = Core::start(bins);

    // Install probe provider (has an `echo` model).
    let probe_stage = core.tmp.path().join("stage-probe");
    std::fs::create_dir_all(&probe_stage).unwrap();
    std::fs::copy(
        bins.probe_dir.join("plugin.toml"),
        probe_stage.join("plugin.toml"),
    )
    .unwrap();
    std::fs::copy(&bins.probe_wasm, probe_stage.join("plugin.wasm")).unwrap();
    core.install_dir(bins, "probe", &probe_stage);

    // Install kumikit.schedules.
    let sch_src = repo_root().join("schedules");
    let sch_stage = core.tmp.path().join("stage-schedules");
    std::fs::create_dir_all(&sch_stage).unwrap();
    std::fs::copy(sch_src.join("plugin.toml"), sch_stage.join("plugin.toml")).unwrap();
    std::fs::copy(sch_src.join("README.md"), sch_stage.join("README.md")).unwrap();
    std::fs::copy(&bins.schedules_wasm, sch_stage.join("plugin.wasm")).unwrap();
    let installed = core.install_dir(bins, "schedules", &sch_stage);
    assert_eq!(installed["id"], "kumikit.schedules");

    let ws = core.call(
        "workspace.open",
        json!({ "path": core.workspace.to_string_lossy() }),
    )["workspace"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    (core, ws)
}

#[test]
fn scheduled_prompts_create_run_reuse_pause_and_delete() {
    let bins = Bins::locate();
    let (mut core, ws) = core_with_schedules(&bins);

    // 1. Command `new` returns a declarative form pre-populated with our workspace and provider.
    let form_res = core.call(
        "command.run",
        json!({ "plugin": "kumikit.schedules", "command": "new", "args": {} }),
    );
    let view = &form_res["view"];
    assert_eq!(view["model"], "form");
    assert_eq!(view["submit"], "create");
    assert_eq!(view["values"]["workspace"], ws);

    // 2. Create a `new_thread` schedule via `command.run` `create`.
    let created = core.call(
        "command.run",
        json!({
            "plugin": "kumikit.schedules",
            "command": "create",
            "args": {
                "key": "daily-check",
                "description": "Daily status check",
                "workspace": ws,
                "provider": "test.probe/probe",
                "model": "echo",
                "prompt": "hello from schedule",
                "cron": "0 9 * * *",
                "timeZone": "UTC",
                "mode": "new_thread",
                "missed": "skip"
            }
        }),
    );
    assert!(
        created["message"].as_str().unwrap().contains("daily-check"),
        "{created}"
    );

    // 3. `schedule.list` shows it with its nextRun.
    let listed = core.call("schedule.list", json!({}));
    let sched = listed["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["plugin"] == "kumikit.schedules" && s["key"] == "daily-check")
        .unwrap_or_else(|| panic!("schedule missing: {listed}"));
    assert_eq!(sched["enabled"], true);
    assert!(sched["nextRun"].as_str().is_some());

    // 4. Fire it now via `schedule.run` and wait for the scheduled thread to finish.
    let ws_topic = format!("workspace:{ws}");
    core.call("events.subscribe", json!({ "topic": ws_topic, "after": 0 }));
    core.call(
        "schedule.run",
        json!({ "plugin": "kumikit.schedules", "key": "daily-check" }),
    );
    let deadline = Instant::now() + DEADLINE;
    let thread_id = loop {
        let ev = core.event(&ws_topic, deadline);
        if ev["kind"] == "thread.created"
            && let Some(tid) = ev["data"]["thread"]["id"].as_str()
        {
            break tid.to_owned();
        }
    };
    let t_topic = format!("thread:{thread_id}");
    core.call("events.subscribe", json!({ "topic": t_topic, "after": 0 }));
    let mut events = Vec::new();
    loop {
        let ev = core.event(&t_topic, deadline);
        let done = ev["kind"] == "turn.ended";
        if done {
            assert_eq!(ev["data"]["outcome"], "done", "{ev}");
        }
        events.push(ev);
        if done {
            break;
        }
    }
    let started = events
        .iter()
        .find(|e| e["kind"] == "turn.started")
        .expect("no turn.started");
    assert_eq!(started["data"]["from"]["plugin"], "kumikit.schedules");
    let text = events
        .iter()
        .find(|e| e["kind"] == "text.done")
        .expect("no text.done");
    assert_eq!(text["data"]["text"], "hello from schedule");

    // 5. Create a `reuse_thread` job via `kumikit.schedules/create` and run it twice.
    core.call(
        "kumikit.schedules/create",
        json!({
            "key": "hourly-ping",
            "workspace": ws,
            "provider": "test.probe/probe",
            "model": "echo",
            "prompt": "ping",
            "cron": "@hourly",
            "mode": "reuse_thread"
        }),
    );
    core.call(
        "schedule.run",
        json!({ "plugin": "kumikit.schedules", "key": "hourly-ping" }),
    );
    let reused_tid = loop {
        let ev = core.event(&ws_topic, Instant::now() + DEADLINE);
        if ev["kind"] == "thread.created"
            && let Some(tid) = ev["data"]["thread"]["id"].as_str()
        {
            break tid.to_owned();
        }
    };
    let reused_topic = format!("thread:{reused_tid}");
    core.call(
        "events.subscribe",
        json!({ "topic": reused_topic, "after": 0 }),
    );
    loop {
        let ev = core.event(&reused_topic, Instant::now() + DEADLINE);
        if ev["kind"] == "turn.ended" {
            break;
        }
    }
    let outcome_deadline = Instant::now() + DEADLINE;
    loop {
        assert!(
            Instant::now() < outcome_deadline,
            "schedule never recorded ran"
        );
        let list = core.call("schedule.list", json!({}));
        let row = list["schedules"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["key"] == "hourly-ping")
            .unwrap();
        if row["lastOutcome"] == "ran" {
            break;
        }
        std::thread::yield_now();
    }
    core.call(
        "schedule.run",
        json!({ "plugin": "kumikit.schedules", "key": "hourly-ping" }),
    );
    loop {
        let ev = core.event(&reused_topic, Instant::now() + DEADLINE);
        if ev["kind"] == "turn.ended" {
            break;
        }
    }
    let threads = core.call("thread.list", json!({ "workspace": ws }))["threads"]
        .as_array()
        .unwrap()
        .len();
    // 1 thread from `daily-check` + 1 reused thread from two runs of `hourly-ping`.
    assert_eq!(threads, 2, "reuse_thread should not open a third thread");

    // 6. Pause and delete.
    core.call(
        "schedule.setEnabled",
        json!({ "plugin": "kumikit.schedules", "key": "daily-check", "enabled": false }),
    );
    let listed = core.call("schedule.list", json!({}));
    let paused = listed["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["key"] == "daily-check")
        .unwrap();
    assert_eq!(paused["enabled"], false);

    core.call("kumikit.schedules/delete", json!({ "key": "daily-check" }));
    let jobs = core.call("kumikit.schedules/list", json!({}))["jobs"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["key"], "hourly-ping");
}

/// What a user sees of a schedule: when it runs next, the thread it opens, the message it
/// sends, and how a run that cannot start is reported.
#[test]
fn schedules_run_when_and_where_the_job_says() {
    let bins = Bins::locate();
    let (mut core, ws) = core_with_schedules(&bins);
    let ws_topic = format!("workspace:{ws}");
    core.call("events.subscribe", json!({ "topic": ws_topic, "after": 0 }));

    // The whole form of `new`, with the open workspaces and the providers to choose from.
    let form = core.call(
        "command.run",
        json!({ "plugin": "kumikit.schedules", "command": "new", "args": {} }),
    );
    assert!(form.get("message").is_none(), "{form}");
    let props = &form["view"]["schema"]["properties"];
    assert_eq!(props["workspace"]["enum"], json!([ws]));
    assert_eq!(props["provider"]["enum"], json!(["test.probe/probe"]));
    assert_eq!(
        form["view"]["values"],
        json!({
            "workspace": ws,
            "provider": "test.probe/probe",
            "cron": "@daily",
            "mode": "new_thread",
            "missed": "skip",
        })
    );

    // The next run is in the job's time zone (Tokyo has no DST: 09:30 is 00:30 UTC), and
    // the message names the same time as the Schedules page.
    let created = core.call(
        "command.run",
        json!({
            "plugin": "kumikit.schedules",
            "command": "create",
            "args": {
                "key": "Tokyo_1",
                "description": "Morning report",
                "workspace": ws,
                "provider": "test.probe/probe",
                "model": "echo",
                "prompt": "report \"now\"\nplease",
                "cron": "30 9 * * *",
                "timeZone": "Asia/Tokyo",
                "missed": "once",
            }
        }),
    );
    let row = core.schedule("Tokyo_1");
    let next = row["nextRun"].as_str().unwrap().to_owned();
    assert!(next.contains("T00:30:00"), "{next}");
    assert_eq!(
        created["message"],
        format!("Scheduled `Tokyo_1` (next run {next}).")
    );
    assert!(created.get("view").is_none(), "{created}");
    assert_eq!(row["cron"], "30 9 * * *");
    assert_eq!(row["timeZone"], "Asia/Tokyo");
    assert_eq!(row["missed"], "once");
    assert_eq!(row["description"], "Morning report");

    // A run opens an ordinary top-level thread with the job's title, provider and model,
    // and sends exactly the prompt, as the plugin.
    core.run_schedule("Tokyo_1");
    let thread = core.created_thread(&ws_topic);
    assert_eq!(thread["workspace"], ws);
    assert_eq!(thread["title"], "Morning report");
    assert_eq!(thread["provider"], "test.probe/probe");
    assert_eq!(thread["model"], "echo");
    for unset in [
        "parent",
        "side",
        "permissionMode",
        "worktreePath",
        "options",
    ] {
        assert!(thread.get(unset).is_none(), "{unset}: {thread}");
    }
    let topic = format!("thread:{}", thread["id"].as_str().unwrap());
    core.call("events.subscribe", json!({ "topic": topic, "after": 0 }));
    let turn = core.finished_turn(&topic);
    assert_eq!(turn["input"], json!({ "text": "report \"now\"\nplease" }));
    assert_eq!(turn["from"], json!({ "plugin": "kumikit.schedules" }));
    // Running it by hand does not move the next scheduled run.
    core.until("the run is recorded", |c| {
        (c.schedule("Tokyo_1")["lastOutcome"] == "ran").then_some(())
    });
    assert_eq!(core.schedule("Tokyo_1")["nextRun"], next);

    // Without a provider the core chooses one; without a description the title is the prompt.
    core.call(
        "kumikit.schedules/create",
        json!({ "key": "reused", "workspace": ws, "model": "echo", "prompt": "ping", "cron": "@hourly", "mode": "reuse_thread" }),
    );
    core.run_schedule("reused");
    let first = core.created_thread(&ws_topic);
    assert_eq!(first["title"], "Prompt: ping");
    assert_eq!(first["provider"], "test.probe/probe");
    let first = first["id"].as_str().unwrap().to_owned();
    let remembered = |c: &mut Core| {
        let jobs = c.call("kumikit.schedules/list", json!({}));
        let job = jobs["jobs"].as_array().unwrap().iter();
        let mut job = job.filter(|j| j["key"] == "reused");
        job.next().unwrap()["threadId"].as_str().map(str::to_owned)
    };
    core.until("the job remembers its thread", |c| {
        remembered(c).filter(|t| *t == first)
    });
    core.until("the run is recorded", |c| {
        (c.schedule("reused")["lastOutcome"] == "ran").then_some(())
    });

    // When the user deleted the reused thread, the next run opens a new one and keeps it.
    let topic = format!("thread:{first}");
    core.call("events.subscribe", json!({ "topic": topic, "after": 0 }));
    core.finished_turn(&topic);
    core.call("thread.delete", json!({ "thread": first }));
    core.run_schedule("reused");
    let second = core.created_thread(&ws_topic)["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(second, first);
    core.until("the job remembers the new thread", |c| {
        remembered(c).filter(|t| *t == second)
    });

    // A run that cannot open its thread is recorded as failed.
    core.call(
        "kumikit.schedules/create",
        json!({ "key": "nowhere", "workspace": "no-such-workspace", "prompt": "x", "cron": "@daily" }),
    );
    core.run_schedule("nowhere");
    let outcome = core.until("the failed run is recorded", |c| {
        let o = c.schedule("nowhere")["lastOutcome"].clone();
        o.is_string().then_some(o)
    });
    assert_eq!(outcome, "failed");

    // A bad job is refused with its reason, and nothing is scheduled.
    for (method, params) in [
        (
            "command.run",
            json!({ "plugin": "kumikit.schedules", "command": "create", "args": { "key": "bad key" } }),
        ),
        ("kumikit.schedules/create", json!({ "key": "bad key" })),
    ] {
        let e = core.try_call(method, params).unwrap_err();
        let message = e["message"].as_str().unwrap();
        assert!(message.contains("key may contain only"), "{e}");
    }
    // Clients reach methods and commands only by their declared names, never a timer.
    for method in ["timer/Tokyo_1", "command/new", "fire"] {
        let e = core
            .try_call(&format!("kumikit.schedules/{method}"), json!({}))
            .unwrap_err();
        assert_eq!(e["data"]["code"], "method_not_found", "{method}: {e}");
    }
}
