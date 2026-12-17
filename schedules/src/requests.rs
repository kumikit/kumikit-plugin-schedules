//! What the plugin asks the core for, as protocol methods through `core.request`.
//!
//! Every function takes the `request` to call (`kumikit_plugin::core::request` in the
//! plugin), so tests run natively against a scripted core.

use kumikit_plugin::{Error, ErrorCode};
use serde_json::{Value, json};

use crate::jobs::{Job, ThreadMode};

fn call(
    request: &mut impl FnMut(&str, &str) -> Result<String, Error>,
    method: &str,
    params: &Value,
) -> Result<Value, Error> {
    let raw = request(method, &params.to_string())?;
    serde_json::from_str(&raw).map_err(|e| unexpected(method, &e.to_string()))
}

fn unexpected(method: &str, why: &str) -> Error {
    Error::new(
        ErrorCode::Internal,
        format!("unexpected {method} result: {why}"),
    )
}

/// The string `field` of every object in the array `list` of a result.
fn each<'a>(
    method: &str,
    result: &'a Value,
    list: &str,
    field: &'a str,
) -> Result<Vec<&'a str>, Error> {
    result[list]
        .as_array()
        .ok_or_else(|| unexpected(method, &format!("no `{list}`")))?
        .iter()
        .map(|item| {
            item[field]
                .as_str()
                .ok_or_else(|| unexpected(method, &format!("`{list}` without `{field}`")))
        })
        .collect()
}

/// Id and name of every open workspace the plugin may act in.
pub fn workspaces(
    mut request: impl FnMut(&str, &str) -> Result<String, Error>,
) -> Result<Vec<(String, String)>, Error> {
    let method = "workspace.list";
    let result = call(&mut request, method, &json!({}))?;
    let ids = each(method, &result, "workspaces", "id")?;
    let names = each(method, &result, "workspaces", "name")?;
    Ok(ids
        .into_iter()
        .zip(names)
        .map(|(id, name)| (id.to_owned(), name.to_owned()))
        .collect())
}

/// Qualified ids (`<plugin>/<local>`) of the providers.
pub fn provider_ids(
    mut request: impl FnMut(&str, &str) -> Result<String, Error>,
) -> Result<Vec<String>, Error> {
    let method = "provider.list";
    let result = call(&mut request, method, &json!({}))?;
    let ids = each(method, &result, "providers", "id")?;
    Ok(ids.into_iter().map(str::to_owned).collect())
}

/// Runs a job once: sends its prompt to the thread it remembers, or to a new one.
/// Returns the new thread's id when the job should remember it.
pub fn run(
    job: &Job,
    mut request: impl FnMut(&str, &str) -> Result<String, Error>,
) -> Result<Option<String>, Error> {
    let reuse = job.mode == ThreadMode::ReuseThread;
    if reuse && let Some(thread) = job.thread_id.as_deref() {
        match send(&mut request, thread, &job.prompt) {
            Ok(()) => return Ok(None),
            // The user deleted the thread: start over in a new one.
            Err(e) if e.code == ErrorCode::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    let thread = create_thread(&mut request, job)?;
    send(&mut request, &thread, &job.prompt)?;
    Ok(reuse.then_some(thread))
}

fn create_thread(
    request: &mut impl FnMut(&str, &str) -> Result<String, Error>,
    job: &Job,
) -> Result<String, Error> {
    let method = "thread.create";
    let mut params = json!({ "workspace": job.workspace, "title": job.description });
    if let Some(provider) = &job.provider {
        params["provider"] = json!(provider);
    }
    if let Some(model) = &job.model {
        params["model"] = json!(model);
    }
    let result = call(request, method, &params)?;
    result["thread"]["id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| unexpected(method, "no `thread.id`"))
}

fn send(
    request: &mut impl FnMut(&str, &str) -> Result<String, Error>,
    thread: &str,
    text: &str,
) -> Result<(), Error> {
    let params = json!({ "thread": thread, "input": { "text": text } });
    // The turn may start now or be queued behind a running one; both are a run. The message
    // is sent either way, so the result is not read: failing here would open a second thread
    // or report a run that did happen as failed.
    request("thread.send", &params.to_string()).map(|_| ())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::VecDeque;

    use kumikit_protocol::methods::{
        ProviderListResult, ThreadCreateParams, ThreadCreateResult, ThreadSendParams,
        ThreadSendResult, WorkspaceListResult,
    };
    use serde::Serialize;
    use serde::de::DeserializeOwned;

    use super::*;

    /// A core that answers from a script and keeps what it was asked.
    #[derive(Default)]
    struct FakeCore {
        answers: VecDeque<Result<String, Error>>,
        asked: Vec<(String, Value)>,
    }

    impl FakeCore {
        fn new(answers: impl IntoIterator<Item = Result<Value, Error>>) -> Self {
            FakeCore {
                answers: answers
                    .into_iter()
                    .map(|a| a.map(|v| v.to_string()))
                    .collect(),
                asked: Vec::new(),
            }
        }

        fn request(&mut self, method: &str, params: &str) -> Result<String, Error> {
            self.asked
                .push((method.to_owned(), serde_json::from_str(params).unwrap()));
            self.answers.pop_front().unwrap()
        }

        fn methods(&self) -> Vec<&str> {
            self.asked.iter().map(|(m, _)| m.as_str()).collect()
        }
    }

    /// `value` as the protocol type `T` writes it: proves the fields exist and are spelled
    /// right, because `T` would drop any it does not know.
    fn as_protocol<T: DeserializeOwned + Serialize>(value: &Value) -> Value {
        let typed: T = serde_json::from_value(value.clone()).unwrap();
        let written = serde_json::to_value(typed).unwrap();
        assert_eq!(&written, value);
        written
    }

    fn created(id: &str) -> Result<Value, Error> {
        Ok(as_protocol::<ThreadCreateResult>(&json!({
            "thread": {
                "id": id,
                "workspace": "ws-1",
                "title": "Daily",
                "provider": "p/a",
                "model": "m",
                "status": "idle",
                "created": "2026-12-17T09:00:00Z",
                "updated": "2026-12-17T09:00:00Z",
            }
        })))
    }

    fn sent() -> Result<Value, Error> {
        Ok(as_protocol::<ThreadSendResult>(
            &json!({ "turn": "turn-1", "queued": false }),
        ))
    }

    fn fails(code: ErrorCode) -> Result<Value, Error> {
        Err(Error::new(code, "no"))
    }

    fn job(mode: ThreadMode, thread_id: Option<&str>) -> Job {
        Job {
            key: "daily".into(),
            description: "Daily".into(),
            workspace: "ws-1".into(),
            provider: None,
            model: None,
            prompt: "line one\n\"two\"".into(),
            cron: "@daily".into(),
            time_zone: None,
            mode,
            missed: Default::default(),
            thread_id: thread_id.map(str::to_owned),
        }
    }

    #[test]
    fn a_run_creates_a_thread_and_sends_the_prompt_to_it() {
        let mut core = FakeCore::new([created("t-1"), sent()]);
        let mut j = job(ThreadMode::NewThread, None);
        j.provider = Some("p/a".into());
        j.model = Some("m".into());
        assert_eq!(run(&j, |m, p| core.request(m, p)).unwrap(), None);
        assert_eq!(core.methods(), ["thread.create", "thread.send"]);
        assert_eq!(
            as_protocol::<ThreadCreateParams>(&core.asked[0].1),
            json!({ "workspace": "ws-1", "provider": "p/a", "model": "m", "title": "Daily" })
        );
        assert_eq!(
            as_protocol::<ThreadSendParams>(&core.asked[1].1),
            json!({ "thread": "t-1", "input": { "text": "line one\n\"two\"" } })
        );
    }

    #[test]
    fn an_unset_provider_or_model_is_left_to_the_core() {
        let mut core = FakeCore::new([created("t-1"), sent()]);
        run(&job(ThreadMode::NewThread, None), |m, p| core.request(m, p)).unwrap();
        assert_eq!(
            as_protocol::<ThreadCreateParams>(&core.asked[0].1),
            json!({ "workspace": "ws-1", "title": "Daily" })
        );
    }

    #[test]
    fn a_reused_thread_is_remembered_then_used() {
        let mut core = FakeCore::new([created("t-1"), sent()]);
        let new = run(&job(ThreadMode::ReuseThread, None), |m, p| {
            core.request(m, p)
        });
        assert_eq!(new.unwrap().as_deref(), Some("t-1"));

        // A queued message is a run too.
        let queued = json!({ "turn": "turn-2", "queued": true, "entry": "q-1" });
        let mut core = FakeCore::new([Ok(as_protocol::<ThreadSendResult>(&queued))]);
        let new = run(&job(ThreadMode::ReuseThread, Some("t-1")), |m, p| {
            core.request(m, p)
        });
        assert_eq!(new.unwrap(), None);
        assert_eq!(core.methods(), ["thread.send"]);
        assert_eq!(core.asked[0].1["thread"], "t-1");
    }

    #[test]
    fn a_deleted_reused_thread_is_replaced() {
        let mut core = FakeCore::new([fails(ErrorCode::NotFound), created("t-2"), sent()]);
        let new = run(&job(ThreadMode::ReuseThread, Some("t-1")), |m, p| {
            core.request(m, p)
        });
        assert_eq!(new.unwrap().as_deref(), Some("t-2"));
        assert_eq!(
            core.methods(),
            ["thread.send", "thread.create", "thread.send"]
        );
        assert_eq!(core.asked[2].1["thread"], "t-2");
    }

    #[test]
    fn other_failures_end_the_run_without_a_second_thread() {
        let mut core = FakeCore::new([fails(ErrorCode::PermissionDenied)]);
        let e = run(&job(ThreadMode::ReuseThread, Some("t-1")), |m, p| {
            core.request(m, p)
        });
        assert_eq!(e.unwrap_err().code, ErrorCode::PermissionDenied);
        assert_eq!(core.methods(), ["thread.send"]);

        let mut core = FakeCore::new([fails(ErrorCode::NotFound)]);
        let e = run(&job(ThreadMode::NewThread, None), |m, p| core.request(m, p));
        assert_eq!(e.unwrap_err().code, ErrorCode::NotFound);
        assert_eq!(core.methods(), ["thread.create"]);

        let mut core = FakeCore::new([Ok(json!({ "id": "t-1" }))]);
        let e = run(&job(ThreadMode::NewThread, None), |m, p| core.request(m, p));
        assert_eq!(e.unwrap_err().code, ErrorCode::Internal);
        assert_eq!(core.methods(), ["thread.create"]);
    }

    #[test]
    fn reads_workspaces_and_providers() {
        let list = as_protocol::<WorkspaceListResult>(&json!({ "workspaces": [
            { "id": "ws-1", "name": "Repo", "root": "/repo" },
            { "id": "ws-2", "name": "Chats", "root": "/chats", "kind": "chat" },
        ] }));
        let mut core = FakeCore::new([Ok(list), Ok(json!({}))]);
        assert_eq!(
            workspaces(|m, p| core.request(m, p)).unwrap(),
            [
                ("ws-1".into(), "Repo".into()),
                ("ws-2".into(), "Chats".into())
            ]
        );
        let e = workspaces(|m, p| core.request(m, p)).unwrap_err();
        assert_eq!(e.code, ErrorCode::Internal);
        assert_eq!(core.asked[0], ("workspace.list".into(), json!({})));

        let list = as_protocol::<ProviderListResult>(&json!({ "providers": [
            { "id": "p/a", "name": "A", "plugin": "p", "backend": "b" },
        ] }));
        let mut core = FakeCore::new([Ok(list)]);
        assert_eq!(provider_ids(|m, p| core.request(m, p)).unwrap(), ["p/a"]);
        assert_eq!(core.asked[0], ("provider.list".into(), json!({})));
    }
}
