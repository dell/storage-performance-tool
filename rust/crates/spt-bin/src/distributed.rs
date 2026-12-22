//! The controller retains file access and script execution. Only the fixed
//! set of admitted sessions can receive a private participant configuration.
use super::*;
use spt_bin::distributed::DistributedStep;
use spt_build_info::EngineBuildInfo;
use spt_cli::{Run, verify::Verify};
use spt_cluster::fleet::Fleet;
use spt_orchestrator::RemoteWorker;

fn resolve(
    scenario: &Scenario,
    peers: &[&str],
    class: &str,
    overlay: &serde_json::Value,
) -> Result<(Config, bool), StepError> {
    let (mut config, precondition) = scenario.resolve(class, overlay)?;
    scenario.check_submission(&config)?;
    let workers = &config.values()["load"]["step"]["node"]["addrs"];
    if !workers.is_null() && !workers.as_array().is_some_and(Vec::is_empty) {
        return Err("use --test-hosts to select workers outside the scenario".into());
    }
    if !peers.is_empty() {
        config.merge(&json!({"load-step-node-addrs":peers}))?;
    }
    Ok((config, precondition))
}

// CLI overrides are keyed by launch destination. Only after admission
// does an address become the entry or a remote participant.
fn host_overrides(config: &mut Config, run: &Run, names: &[&str]) -> Result<(), StepError> {
    for (i, name) in names.iter().enumerate() {
        let Some(list) = run.host_interfaces.get(*name) else {
            continue;
        };
        let key = if i == 0 {
            "entry".to_owned()
        } else if *name == "entry" {
            format!("entry:{}", config.values()["load"]["step"]["node"]["port"])
        } else {
            name.to_string()
        };
        let value = if list.is_empty() {
            "none".to_owned()
        } else {
            list.join(",")
        };
        config.merge(&json!({(format!("storage-net-nodeInterfaces-{key}")):value}))?;
    }
    Ok(())
}

fn plans<'a>(
    steps: &'a [(Config, bool)],
    scenario: &Scenario,
) -> Result<Vec<DistributedStep<'a>>, (u8, String)> {
    steps
        .iter()
        .map(|(config, precondition)| {
            DistributedStep::validate(config, &scenario.home, *precondition).map_err(step_error)
        })
        .collect()
}

pub fn run(
    rt: &Runtime,
    scenario: &mut Scenario,
    run: &Run,
    options: &Verify,
    source: Option<&str>,
) -> Outcome {
    let display = Arc::new(std::sync::OnceLock::new());
    let ui = display.clone();
    let (headless, minimal) = (run.headless, run.minimal);
    scenario.publish = Arc::new(move |row| {
        ui.get_or_init(|| spt_tui::Display::new(headless, minimal))
            .update(&row);
    });
    let result = dispatch(rt.handle(), scenario, Some(run), options, source)
        .and_then(|()| remove_temporary_items(run));
    if result.is_ok()
        || display.get().is_some()
        || (!matches!(result, Err((2, _))) && run.output.join("log").is_dir())
    {
        display
            .get_or_init(|| spt_tui::Display::new(headless, minimal))
            .finish(result.is_ok(), &run.output);
    }
    result
}

pub fn dispatch(
    rt: &tokio::runtime::Handle,
    scenario: &Scenario,
    run: Option<&Run>,
    options: &Verify,
    source: Option<&str>,
) -> Outcome {
    let resolved = resolve_steps(scenario, run, options, source)?;
    // With a flexible minimum, an unbound host may receive only one
    // endpoint after slicing. Validate the unsliced settings on a copy,
    // then build the real plans from the original values after admission.
    if options.minimum < options.hosts.len()
        && let Some(run) = run
    {
        let mut checks = resolved.clone();
        for (config, _) in &mut checks {
            let net = &config.values()["storage"]["net"];
            if net["node"]["slice"] == true
                && let Some(first) = net["node"]["addrs"].get(0)
            {
                config
                    .merge(&json!({"storage-net-node-addrs":[first]}))
                    .map_err(argument)?;
            }
            if let Some(host) = options.hosts.iter().find(|h| {
                run.host_interfaces
                    .get(&h.address)
                    .is_some_and(|list| !list.is_empty())
            }) {
                host_overrides(config, run, &[&host.address]).map_err(step_error)?;
            }
        }
        plans(&checks, scenario)?;
        return Preflight {
            resolved: &resolved,
            prepared: vec![],
        }
        .dispatch(rt, scenario, Some(run), options, source);
    }
    preflight(&resolved, scenario)?.dispatch(rt, scenario, run, options, source)
}

pub fn resolve_steps(
    scenario: &Scenario,
    run: Option<&Run>,
    options: &Verify,
    source: Option<&str>,
) -> Result<Vec<(Config, bool)>, (u8, String)> {
    // Resolve generated phases exactly once. With a flexible minimum,
    // validate the unsliced steps now, then plan the admitted subset.
    let fixed = options.minimum == options.hosts.len();
    let names: Vec<_> = options
        .hosts
        .iter()
        .map(|host| host.address.as_str())
        .collect();
    let peers = if fixed { &names[1..] } else { &[] };
    let resolved = if source.is_some() {
        Vec::new()
    } else if let Some(run) = run {
        run.steps
            .iter()
            .map(|step| {
                let (mut config, precondition) =
                    resolve(scenario, peers, &step.class, &step.overlay)?;
                if fixed {
                    host_overrides(&mut config, run, &names)?;
                }
                Ok((config, precondition))
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(step_error)?
    } else {
        vec![resolve(scenario, peers, "Load", &json!({})).map_err(step_error)?]
    };
    Ok(resolved)
}

pub struct Preflight<'a> {
    resolved: &'a [(Config, bool)],
    prepared: Vec<DistributedStep<'a>>,
}

pub fn preflight<'a>(
    resolved: &'a [(Config, bool)],
    scenario: &Scenario,
) -> Result<Preflight<'a>, (u8, String)> {
    Ok(Preflight {
        resolved,
        prepared: plans(resolved, scenario)?,
    })
}

impl Preflight<'_> {
    pub fn dispatch(
        self,
        rt: &tokio::runtime::Handle,
        scenario: &Scenario,
        run: Option<&Run>,
        options: &Verify,
        source: Option<&str>,
    ) -> Outcome {
        let Self { resolved, prepared } = self;
        let fixed = options.minimum == options.hosts.len();
        let results = rt.block_on(controller::launch(options, &scenario.cancel))?;
        let mut members = Vec::new();
        let mut names = Vec::new();
        let mut reference = None;
        for (host, result) in options.hosts.iter().zip(results) {
            match result {
                Ok(admitted) => {
                    reference.get_or_insert(admitted.build);
                    members.push(admitted.member);
                    names.push(host.address.as_str());
                }
                Err(reason) => {
                    spt_tui::diagnostic(format!("Worker {} unavailable: {reason}", host.label))
                }
            }
        }
        let mut fleet = Fleet::new(members);
        let result = if names.len() < options.minimum {
            Err(failure("too few workers admitted".into()))
        } else {
            // The first admitted engine is the Entry Node, including on remote-only runs.
            let mut execution = Execution {
                rt,
                scenario,
                fleet: &mut fleet,
                build: reference.as_ref().unwrap(),
                peers: &names[1..],
                monitor: run.is_none(),
            };
            if !fixed {
                execution
                    .replan(resolved, run, &names)
                    .and_then(|steps| execution.phases(run, source, plans(&steps, scenario)?))
            } else {
                execution.phases(run, source, prepared)
            }
        };
        let closed = rt.block_on(fleet.close()).map_err(|e| failure(e.into()));
        if result.is_err() && closed.is_err() {
            spt_tui::diagnostic("Worker shutdown could not be confirmed.".to_owned());
        }
        result.and(closed)
    }
}

struct Execution<'a> {
    rt: &'a tokio::runtime::Handle,
    monitor: bool,
    scenario: &'a Scenario,
    fleet: &'a mut Fleet<RemoteWorker>,
    build: &'a EngineBuildInfo,
    peers: &'a [&'a str],
}

impl Execution<'_> {
    fn execute(&mut self, plan: DistributedStep<'_>) -> Result<(), String> {
        let cancel = &self.scenario.cancel;
        let (inputs, mut collection) = plan.prepare(self.build, cancel)?;
        if self.monitor {
            collection.include_entry(&inputs[0])?;
        }
        let execution = self.rt.block_on(collection.observe(
            self.fleet,
            inputs,
            cancel.clone(),
            &self.scenario.publish,
        ))?;
        collection.finish(
            execution.receipts,
            execution.started,
            &self.scenario.publish,
            cancel.load(Relaxed),
        )
    }

    fn replan(
        &self,
        resolved: &[(Config, bool)],
        run: Option<&Run>,
        names: &[&str],
    ) -> Result<Vec<(Config, bool)>, (u8, String)> {
        let mut steps = resolved.to_vec();
        for (config, _) in &mut steps {
            if !self.peers.is_empty() {
                config
                    .merge(&json!({"load-step-node-addrs":self.peers}))
                    .map_err(argument)?;
            }
            if let Some(run) = run {
                host_overrides(config, run, names).map_err(step_error)?;
            }
        }
        Ok(steps)
    }

    fn phases(
        &mut self,
        run: Option<&Run>,
        source: Option<&str>,
        prepared: Vec<DistributedStep<'_>>,
    ) -> Outcome {
        let scenario = self.scenario;
        if let Some(source) = source {
            let redacted;
            let config = if scenario.trusted {
                scenario.base.values()
            } else {
                redacted = scenario.base.redacted();
                &redacted
            };
            return spt_js::execute(
                source,
                config,
                &scenario.home,
                scenario.trusted,
                scenario.cancel.clone(),
                |class, overlay| {
                    let (config, precondition) = resolve(scenario, self.peers, &class, &overlay)
                        .map_err(StepError::message)?;
                    let plan = DistributedStep::validate(&config, &scenario.home, precondition)
                        .map_err(StepError::message)?;
                    self.execute(plan)
                },
            )
            .map_err(|e| failure(format!("scenario failed ({e})")));
        }
        for (i, plan) in prepared.into_iter().enumerate() {
            pause(
                &scenario.cancel,
                i,
                run.map_or(0, |r| r.phase_pause_seconds),
            )?;
            self.execute(plan).map_err(failure)?;
        }
        Ok(())
    }
}
