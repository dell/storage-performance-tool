//! The controller retains file access and script execution. Only the fixed
//! set of admitted sessions can receive a private participant configuration.
use super::*;
use spt_bin::distributed::DistributedStep;
use spt_build_info::EngineBuildInfo;
use spt_cli::{Run, verify::Verify};
use spt_cluster::fleet::Fleet;
use spt_orchestrator::RemoteWorker;

pub fn run(
    rt: &Runtime,
    scenario: &mut Scenario,
    run: &Run,
    options: &Verify,
    source: Option<&str>,
) -> Outcome {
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
    let display = Arc::new(spt_tui::Display::new(run.headless, run.minimal));
    let ui = display.clone();
    scenario.publish = Arc::new(move |row| ui.update(&row));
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
        };
        execution.phases(run, source)
    };
    let closed = rt.block_on(fleet.close()).map_err(|e| failure(e.into()));
    if result.is_err() && closed.is_err() {
        spt_tui::diagnostic("Worker shutdown could not be confirmed.".to_owned());
    }
    let result = result
        .and(closed)
        .and_then(|()| remove_temporary_items(run));
    display.finish(result.is_ok(), &run.output);
    result
}

struct Execution<'a> {
    rt: &'a Runtime,
    scenario: &'a Scenario,
    fleet: &'a mut Fleet<RemoteWorker>,
    build: &'a EngineBuildInfo,
    peers: &'a [&'a str],
}

impl Execution<'_> {
    fn resolve(
        &self,
        class: &str,
        overlay: &serde_json::Value,
    ) -> Result<(Config, bool), StepError> {
        let (mut config, precondition) = self.scenario.resolve(class, overlay)?;
        let workers = &config.values()["load"]["step"]["node"]["addrs"];
        if !workers.is_null() && !workers.as_array().is_some_and(Vec::is_empty) {
            return Err("use --test-hosts to select workers outside the scenario".into());
        }
        if !self.peers.is_empty() {
            config.merge(&json!({"load-step-node-addrs":self.peers}))?;
        }
        Ok((config, precondition))
    }

    fn execute(&mut self, plan: DistributedStep<'_>) -> Result<(), String> {
        let cancel = &self.scenario.cancel;
        let (inputs, collection) = plan.prepare(self.build, cancel)?;
        let started = SystemTime::now();
        let receipts = self.rt.block_on(collection.observe(
            self.fleet,
            inputs,
            cancel.clone(),
            &self.scenario.publish,
        ))?;
        collection.finish(
            receipts,
            started,
            &self.scenario.publish,
            cancel.load(Relaxed),
        )
    }

    fn phases(&mut self, run: &Run, source: Option<&str>) -> Outcome {
        let scenario = self.scenario;
        if let Some(source) = source {
            return spt_js::execute(
                source,
                scenario.base.values(),
                &scenario.home,
                true,
                scenario.cancel.clone(),
                |class, overlay| {
                    let (config, precondition) =
                        self.resolve(&class, &overlay).map_err(StepError::message)?;
                    let plan = DistributedStep::validate(&config, &scenario.home, precondition)
                        .map_err(StepError::message)?;
                    self.execute(plan)
                },
            )
            .map_err(|e| failure(format!("scenario failed ({e})")));
        }
        let resolved = run
            .steps
            .iter()
            .map(|step| self.resolve(&step.class, &step.overlay))
            .collect::<Result<Vec<_>, _>>()
            .map_err(step_error)?;
        let plans = resolved
            .iter()
            .map(|(config, precondition)| {
                DistributedStep::validate(config, &scenario.home, *precondition)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(step_error)?;
        for (i, plan) in plans.into_iter().enumerate() {
            pause(&scenario.cancel, i, run.phase_pause_seconds)?;
            self.execute(plan).map_err(failure)?;
        }
        Ok(())
    }
}
