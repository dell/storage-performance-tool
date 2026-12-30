//! The controller retains file access and script execution. Only the fixed
//! set of admitted sessions can receive a private participant configuration.
use super::*;
use spt_bin::distributed::DistributedStep;
use spt_build_info::EngineBuildInfo;
use spt_cli::{Run, verify::Verify};
use spt_cluster::fleet::Fleet;
use spt_orchestrator::RemoteWorker;

/// Resolve one step for the whole fleet, in launch order.
fn resolve(
    scenario: &Scenario,
    run: Option<&Run>,
    hosts: &[&str],
    class: &str,
    overlay: &serde_json::Value,
) -> Result<(Config, bool), StepError> {
    let (mut config, precondition) = scenario.resolve(class, overlay)?;
    scenario.check_submission(&config)?;
    let node = &config.values()["load"]["step"]["node"];
    let workers = &node["addrs"];
    if !workers.is_null() && !workers.as_array().is_some_and(Vec::is_empty) {
        return Err("use --test-hosts to select workers outside the scenario".into());
    }
    let port = node["port"].clone();
    if hosts.len() > 1 {
        config.merge(&json!({"load-step-node-addrs":&hosts[1..]}))?;
    }
    for (i, host) in hosts.iter().enumerate() {
        let Some(list) = run.and_then(|run| run.host_interfaces.get(*host)) else {
            continue;
        };
        let key = if i == 0 {
            "entry".to_owned()
        } else {
            spt_cluster::override_key(host, &port)
        };
        let value = if list.is_empty() {
            "none".to_owned()
        } else {
            list.join(",")
        };
        config.merge(&json!({(format!("storage-net-nodeInterfaces-{key}")):value}))?;
    }
    Ok((config, precondition))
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
    preflight(&resolved, scenario, options)?.dispatch(rt, scenario, run, options, source)
}

fn hosts(options: &Verify) -> Vec<&str> {
    options
        .hosts
        .iter()
        .map(|host| host.address.as_str())
        .collect()
}

/// Resolve generated phases exactly once. A script resolves its steps itself.
pub fn resolve_steps(
    scenario: &Scenario,
    run: Option<&Run>,
    options: &Verify,
    source: Option<&str>,
) -> Result<Vec<(Config, bool)>, (u8, String)> {
    let hosts = hosts(options);
    if source.is_some() {
        return Ok(Vec::new());
    }
    let Some(run) = run else {
        return Ok(vec![
            resolve(scenario, None, &hosts, "Load", &json!({})).map_err(step_error)?,
        ]);
    };
    run.steps
        .iter()
        .map(|step| resolve(scenario, Some(run), &hosts, &step.class, &step.overlay))
        .collect::<Result<_, _>>()
        .map_err(step_error)
}

/// Reassign resolved steps to the hosts at `kept`, in launch order.
fn reassign(steps: &[(Config, bool)], kept: &[usize]) -> Result<Vec<(Config, bool)>, (u8, String)> {
    steps
        .iter()
        .map(|(config, precondition)| Ok((spt_cluster::admitted(config, kept)?, *precondition)))
        .collect::<Result<_, &str>>()
        .map_err(|e| argument(e.into()))
}

pub struct Preflight<'a> {
    resolved: &'a [(Config, bool)],
    prepared: Vec<DistributedStep<'a>>,
}

/// Give hosts that every step treats alike the same number.
fn kinds(steps: &[(Config, bool)]) -> Result<Vec<usize>, &'static str> {
    let steps = steps
        .iter()
        .map(|(config, _)| spt_cluster::participant_interfaces(config))
        .collect::<Result<Vec<_>, _>>()?;
    let hosts = steps.first().map_or(0, Vec::len);
    let same = |a: usize, b: usize| steps.iter().all(|step| step.get(a) == step.get(b));
    Ok((0..hosts)
        .map(|host| (0..host).find(|&other| same(host, other)).unwrap_or(host))
        .collect())
}

/// Whether some allowed selection of hosts can run every step. Hosts of the
/// same kind are planned alike, so only one of several selections with the
/// same sequence of kinds is tried. The search has a limit, so for a large
/// fleet `true` can also mean unknown.
fn viable(kinds: &[usize], minimum: usize, mut runs: impl FnMut(&[usize]) -> bool) -> bool {
    // Planning one host takes a few milliseconds with many endpoints.
    let (mut planned, mut listed): (usize, usize) = (512, 64 << 10);
    let hosts = kinds.len();
    let mut tried = std::collections::HashSet::new();
    for n in (minimum.max(1)..=hosts).rev() {
        let mut kept: Vec<usize> = (0..n).collect();
        loop {
            listed = listed.saturating_sub(n);
            if tried.insert(kept.iter().map(|&i| kinds[i]).collect::<Vec<_>>()) {
                planned = planned.saturating_sub(n);
                if planned == 0 || runs(&kept) {
                    return true;
                }
            }
            if listed == 0 {
                return true;
            }
            // The next selection of this size, in ascending order.
            let Some(i) = (0..n).rev().find(|&i| kept[i] < hosts - n + i) else {
                break;
            };
            let next = kept[i] + 1;
            for (offset, host) in kept[i..].iter_mut().enumerate() {
                *host = next + offset;
            }
        }
    }
    false
}

/// Refuse a run before contacting any host. With a flexible minimum a
/// smaller fleet may be able to run a step that the whole fleet cannot,
/// for example one operation. The admitted fleet is planned again.
pub fn preflight<'a>(
    resolved: &'a [(Config, bool)],
    scenario: &Scenario,
    options: &Verify,
) -> Result<Preflight<'a>, (u8, String)> {
    // Every host is planned with a configuration per endpoint.
    let _trust = spt_driver_s3::SharedTrust::hold();
    let prepared = match plans(resolved, scenario) {
        Ok(prepared) => prepared,
        Err(reason) => {
            let runs = |kept: &[usize]| {
                reassign(resolved, kept)
                    .and_then(|steps| plans(&steps, scenario).map(drop))
                    .is_ok()
            };
            if options.minimum == options.hosts.len()
                || !kinds(resolved).is_ok_and(|kinds| viable(&kinds, options.minimum, runs))
            {
                return Err(reason);
            }
            Vec::new()
        }
    };
    Ok(Preflight { resolved, prepared })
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
        let hosts = hosts(options);
        let results = rt.block_on(controller::launch(options, &scenario.cancel))?;
        let mut members = Vec::new();
        let mut admitted = Vec::new();
        let mut reference = None;
        for (i, (host, result)) in options.hosts.iter().zip(results).enumerate() {
            match result {
                Ok(worker) => {
                    reference.get_or_insert(worker.build);
                    members.push(worker.member);
                    admitted.push(i);
                }
                Err(reason) => {
                    spt_tui::diagnostic(format!("Worker {} unavailable: {reason}", host.label))
                }
            }
        }
        let mut fleet = Fleet::new(members);
        let result = if admitted.len() < options.minimum {
            Err(failure("too few workers admitted".into()))
        } else {
            // The first admitted engine is the Entry Node, including on remote-only runs.
            let mut execution = Execution {
                rt,
                scenario,
                fleet: &mut fleet,
                build: reference.as_ref().unwrap(),
                hosts: &hosts,
                admitted: &admitted,
                monitor: run.is_none(),
            };
            if prepared.len() == resolved.len() && admitted.len() == hosts.len() {
                execution.phases(run, source, prepared)
            } else {
                reassign(resolved, &admitted)
                    .and_then(|steps| execution.phases(run, source, plans(&steps, scenario)?))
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
    hosts: &'a [&'a str],
    admitted: &'a [usize],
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
                    let (config, precondition) =
                        resolve(scenario, run, self.hosts, &class, &overlay)
                            .map_err(StepError::message)?;
                    let config = spt_cluster::admitted(&config, self.admitted)?;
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

#[cfg(test)]
mod tests {
    use super::viable;

    #[test]
    fn every_selection_of_a_small_fleet_is_tried_once() {
        for hosts in 1..=6 {
            for minimum in 1..=hosts {
                let mut seen = std::collections::HashSet::new();
                let kinds: Vec<_> = (0..hosts).collect();
                let found = viable(&kinds, minimum, |kept| {
                    assert!(kept.is_sorted_by(|a, b| a < b) && kept.iter().all(|&i| i < hosts));
                    assert!(kept.len() >= minimum && seen.insert(kept.to_vec()));
                    false
                });
                let expected = (0u32..1 << hosts).filter(|m| m.count_ones() as usize >= minimum);
                assert!(
                    !found && seen.len() == expected.count(),
                    "{hosts} {minimum}"
                );
            }
        }
        assert!(viable(&[0, 1, 2], 1, |kept| kept == [0, 2]));
        // An incomplete search must not refuse the run.
        let kinds: Vec<_> = (0..200).collect();
        assert!(viable(&kinds, 100, |_| false));
        assert!(viable(&[[0; 30], [1; 30]].concat(), 25, |_| false));
    }

    #[test]
    fn hosts_that_are_planned_alike_are_tried_once() {
        let mut kinds = [0; 44];
        kinds[42..].fill(1);
        let mut tried = Vec::new();
        assert!(!viable(&kinds, 43, |kept| {
            tried.push(kept.iter().filter(|&&i| kinds[i] == 1).count());
            false
        }));
        assert_eq!(tried, [2, 1, 2]);
        // Every host counts, although all of them are alike.
        assert!(viable(&[0; 1000], 1, |kept| kept.len() == 999));
    }
}
