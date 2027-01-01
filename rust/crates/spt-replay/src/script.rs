//! Scenarios in JavaScript. A recorder runs them, so nobody has to understand
//! their text, and none of their steps or commands does anything.
use crate::{HOME, Notes, class, convert::Act, legacy, problem, vars::Variables};
use regex_lite::Regex;
use serde_json::{Value, json};
use spt_config::{Config, Setting};
use spt_js::Event;

/// What the steps of a scenario do.
pub(crate) fn read(
    source: &[u8],
    vars: &Variables,
    config: &Config,
    notes: &mut Notes,
) -> Vec<Act> {
    let source = String::from_utf8_lossy(source);
    let events = match spt_js::record(&source, &vars.0, HOME) {
        Ok(events) => events,
        Err(text) => {
            let unknown = Regex::new("Error: '?([A-Za-z0-9_$]+)'? is not defined");
            let unknown = unknown.ok().and_then(|unknown| {
                let found = unknown.captures(&text)?;
                Some(format!("scenario has unresolved variable {}", &found[1]))
            });
            notes.fail(match unknown {
                Some(text) => problem(class::VARIABLE, text),
                None if text.contains("parallel scenarios") => {
                    let text = "parallel scenarios are not implemented for replay";
                    problem(class::PARALLEL, text)
                }
                None => problem(class::SCRIPT, text),
            });
            return Vec::new();
        }
    };
    let mut acts = Vec::new();
    let mut loads = 0;
    for event in events {
        acts.push(match event {
            Event::Load(load) => {
                loads += 1;
                let name = format!("archive-step-{loads:03}");
                let mut settings = Vec::new();
                for patch in load.config.iter().chain(&load.appended) {
                    match config.settings(patch) {
                        Ok(more) => settings.extend(more),
                        Err(e) => {
                            let e = name_wrong(patch, config).unwrap_or(e);
                            let text = format!("load step {loads} of the scenario: {e}");
                            notes.fail(problem(class::SETTING, text));
                        }
                    }
                }
                for Setting { value, .. } in &mut settings {
                    expand(value, vars);
                }
                let id = settings.iter().rfind(|one| one.path == "load-step-id");
                let id = id.and_then(|id| crate::convert::text(&id.value));
                Act::Load {
                    class: Some(load.class),
                    settings,
                    name: id.filter(|id| !id.is_empty()).unwrap_or(name),
                }
            }
            Event::Command(command) => Act::Command(command),
            Event::Sleep(millis) => Act::Sleep(millis),
        });
    }
    acts
}

/// The configuration does not say which setting it does not know.
fn name_wrong(patch: &Value, config: &Config) -> Option<String> {
    let mut all = Vec::new();
    legacy::flatten(patch, &mut Vec::new(), &mut all);
    all.into_iter().find_map(|(path, value)| {
        let error = config.settings(&json!({path.join("-"): value})).err()?;
        Some(format!("{error}: {}", path.join(".")))
    })
}

/// A variable in a string is that of the launch script, if that has it.
fn expand(value: &mut Value, vars: &Variables) {
    match value {
        Value::String(text) => *text = vars.expand_known(text),
        Value::Array(list) => list.iter_mut().for_each(|one| expand(one, vars)),
        _ => {}
    }
}
