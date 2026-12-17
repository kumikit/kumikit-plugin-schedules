//! `kumikit.schedules`: scheduled prompts built only with the public `kumikit-plugin` SDK
//! (plugin API 0.6), using `kumikit:host/timers`, `kumikit:host/core` and `kumikit:host/kv`.

pub mod jobs;
pub mod requests;

use kumikit_plugin::timers::{self, Missed, Schedule};
use kumikit_plugin::{CallContext, CommandResult, Error, ErrorCode, Plugin, core, kv};
use serde_json::{Value, json};

use crate::jobs::{Job, MissedPolicy};

const JOB_PREFIX: &str = "job:";

struct Schedules;

fn err(code: ErrorCode, msg: impl Into<String>) -> Error {
    Error::new(code, msg)
}

fn kv_key(key: &str) -> String {
    format!("{JOB_PREFIX}{key}")
}

fn load_job(key: &str) -> Result<Option<Job>, Error> {
    let Some(bytes) = kv::get(&kv_key(key))? else {
        return Ok(None);
    };
    let job: Job = serde_json::from_slice(&bytes)
        .map_err(|e| err(ErrorCode::Internal, format!("corrupt job {key}: {e}")))?;
    Ok(Some(job))
}

fn save_job(job: &Job) -> Result<(), Error> {
    let bytes = serde_json::to_vec(job).map_err(|e| err(ErrorCode::Internal, e.to_string()))?;
    kv::set(&kv_key(&job.key), &bytes)
}

fn list_jobs() -> Result<Vec<Job>, Error> {
    let mut out = Vec::new();
    for k in kv::list(JOB_PREFIX)? {
        if let Some(bytes) = kv::get(&k)?
            && let Ok(job) = serde_json::from_slice::<Job>(&bytes)
        {
            out.push(job);
        }
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(out)
}

fn create_job(input: &Value) -> Result<(Job, Option<String>), Error> {
    let job = jobs::parse_create_input(input).map_err(|e| err(ErrorCode::InvalidArgument, e))?;
    let next_run = timers::set(
        &job.key,
        &Schedule {
            cron: job.cron.clone(),
            time_zone: job.time_zone.clone(),
            description: job.description.clone(),
            missed: match job.missed {
                MissedPolicy::Skip => Missed::Skip,
                MissedPolicy::Once => Missed::Once,
            },
        },
    )?;
    save_job(&job)?;
    Ok((job, next_run))
}

fn delete_job(key: &str) -> Result<(), Error> {
    jobs::validate_key(key).map_err(|e| err(ErrorCode::InvalidArgument, e))?;
    timers::delete(key)?;
    kv::delete(&kv_key(key))?;
    Ok(())
}

fn run_command(id: &str, input: &Value) -> Result<CommandResult, Error> {
    match id {
        "new" => {
            let workspaces = requests::workspaces(core::request)?;
            let providers = requests::provider_ids(core::request)?;
            let view = jobs::new_form_view(&workspaces, &providers);
            Ok(CommandResult::view(view.to_string()))
        }
        "create" => {
            let (job, next_run) = create_job(input)?;
            Ok(CommandResult::message(match next_run {
                Some(t) => format!("Scheduled `{}` (next run {t}).", job.key),
                None => format!("Scheduled `{}`.", job.key),
            }))
        }
        other => Err(err(
            ErrorCode::NotFound,
            format!("unknown command: {other}"),
        )),
    }
}

fn fire(key: &str) -> Result<(), Error> {
    let Some(mut job) = load_job(key)? else {
        return Err(err(ErrorCode::NotFound, format!("no saved job `{key}`")));
    };
    if let Some(thread) = requests::run(&job, core::request)? {
        job.thread_id = Some(thread);
        save_job(&job)?;
    }
    Ok(())
}

impl Plugin for Schedules {
    fn activate() -> Result<(), Error> {
        Ok(())
    }

    fn deactivate() {}

    fn handle(method: String, params: String, _ctx: CallContext) -> Result<String, Error> {
        // The scheduler ignores the result. `due` is not needed: a run sends the same prompt
        // whenever it fires.
        if let Some(key) = method.strip_prefix("timer/") {
            fire(key)?;
            return Ok("null".into());
        }
        let input: Value = serde_json::from_str(&params).unwrap_or_else(|_| json!({}));
        if let Some(id) = method.strip_prefix("command/") {
            return run_command(id, &input)?.to_json();
        }
        match method.as_str() {
            "list" => {
                let jobs = list_jobs()?;
                Ok(json!({ "jobs": jobs }).to_string())
            }
            "create" => {
                let (job, next_run) = create_job(&input)?;
                Ok(json!({ "job": job, "nextRun": next_run }).to_string())
            }
            "delete" => {
                let key = input
                    .get("key")
                    .and_then(Value::as_str)
                    .ok_or_else(|| err(ErrorCode::InvalidArgument, "key is required"))?;
                delete_job(key)?;
                Ok(json!({ "deleted": key }).to_string())
            }
            other => Err(err(ErrorCode::NotFound, format!("unknown method: {other}"))),
        }
    }
}

kumikit_plugin::export_plugin!(Schedules);
