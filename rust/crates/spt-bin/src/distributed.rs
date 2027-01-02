//! The controller retains file access and script execution. Only the fixed
//! set of admitted sessions can receive a private participant configuration.
use super::{results::Ledger, *};
use spt_api::Publisher;
use spt_bin::{
    Resolved,
    beside::{self, Runner},
    distributed::{DistributedStep, Slices},
};
use spt_build_info::EngineBuildInfo;
use spt_cli::{Run, verify::Verify};
use spt_cluster::fleet::Fleet;
use spt_engine::Control;
use spt_orchestrator::RemoteWorker;
use spt_results::Host;
use std::sync::Mutex;

/// Resolve one step for the whole fleet, in launch order.
fn resolve(
    scenario: &Scenario,
    run: Option<&Run>,
    hosts: &[&str],
    class: &str,
    overlays: &[serde_json::Value],
    appended: &[serde_json::Value],
) -> Result<Resolved, StepError> {
    let mut step = scenario.resolve(class, overlays, appended)?;
    scenario.check_submission(&step)?;
    let node = &step.config.values()["load"]["step"]["node"];
    let workers = &node["addrs"];
    if !workers.is_null() && !workers.as_array().is_some_and(Vec::is_empty) {
        return Err("use --test-hosts to select workers outside the scenario".into());
    }
    let port = node["port"].clone();
    let mut changes = json!({});
    if hosts.len() > 1 {
        changes["load-step-node-addrs"] = json!(&hosts[1..]);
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
        changes[format!("storage-net-nodeInterfaces-{key}")] = json!(value);
    }
    for config in std::iter::once(&mut step.config).chain(&mut step.loads) {
        config.merge(&changes)?;
    }
    Ok(step)
}

fn plans<'a>(
    steps: &'a [Resolved],
    scenario: &Scenario,
) -> Result<Vec<DistributedStep<'a>>, (u8, String)> {
    steps
        .iter()
        .map(|step| DistributedStep::validate(step, &scenario.home).map_err(step_error))
        .collect()
}

pub fn run(
    rt: &Runtime,
    scenario: &mut Scenario,
    run: &mut Run,
    options: &Verify,
    source: Option<&str>,
) -> Outcome {
    let display = Arc::new(std::sync::OnceLock::new());
    let ui = display.clone();
    let (headless, minimal) = (run.headless, run.minimal);
    let ledger = Arc::new(Ledger::default());
    let kept = ledger.clone();
    let listener = Arc::new(std::sync::OnceLock::<super::Listener>::new());
    let served = listener.clone();
    scenario.publish = Arc::new(move |mut row| {
        if let Some(served) = served.get() {
            (served.publish)(row.clone());
            // The share of the entry node is only for those who ask for it.
            if let Some(rows) = row.as_array_mut() {
                rows.retain(|row| row["scope"] == "fleet");
            }
        }
        kept.keep(&row);
        ui.get_or_init(|| spt_tui::Display::new(headless, minimal))
            .update(&row);
    });
    let resolved = resolve_steps(scenario, Some(run), options, source)?;
    let ready = preflight(&resolved, scenario, options)?;
    if super::generate::scenario(run, &scenario.base, Some(options))? {
        return Ok(());
    }
    if let Some(served) = super::listen(rt, run, scenario)? {
        let _ = listener.set(served);
    }
    verification::stage(run, &scenario.cancel)?;
    let _input = deletion::stage(run, &scenario.cancel)?;
    let who = Some((&*run, &*ledger));
    let result = ready
        .dispatch(rt.handle(), scenario, who, options, source)
        .and_then(|()| remove_temporary_items(run));
    let known = (&*ledger, &*scenario.cancel);
    let (result, report) = results::conclude(rt, run, known, source, result);
    if result.is_ok()
        || display.get().is_some()
        || (!matches!(result, Err((2, _))) && run.output.join("log").is_dir())
    {
        display
            .get_or_init(|| spt_tui::Display::new(headless, minimal))
            .finish(result.is_ok(), &run.output);
    }
    if !report.is_empty() {
        spt_tui::report(report);
    }
    result
}

pub fn dispatch(
    rt: &tokio::runtime::Handle,
    scenario: &Scenario,
    options: &Verify,
    source: Option<&str>,
) -> Outcome {
    let resolved = resolve_steps(scenario, None, options, source)?;
    preflight(&resolved, scenario, options)?.dispatch(rt, scenario, None, options, source)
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
) -> Result<Vec<Resolved>, (u8, String)> {
    let hosts = hosts(options);
    if source.is_some() {
        return Ok(Vec::new());
    }
    let Some(run) = run else {
        return Ok(vec![
            resolve(scenario, None, &hosts, "Load", &[], &[]).map_err(step_error)?,
        ]);
    };
    run.steps
        .iter()
        .map(|step| {
            let overlay = std::slice::from_ref(&step.overlay);
            resolve(
                scenario,
                Some(run),
                &hosts,
                &step.class,
                overlay,
                &step.loads,
            )
        })
        .collect::<Result<_, _>>()
        .map_err(step_error)
}

/// Refuse the steps that a script would run, before it contacts any host.
pub fn check(scenario: &Scenario, run: &Run, options: &Verify, loads: &[spt_js::Load]) -> Outcome {
    let hosts = hosts(options);
    let steps = loads.iter().map(|load| {
        let (config, appended) = (&load.config, &load.appended);
        resolve(scenario, Some(run), &hosts, &load.class, config, appended)
    });
    let steps = steps.collect::<Result<Vec<_>, _>>().map_err(step_error)?;
    preflight(&steps, scenario, options).map(drop)
}

/// Reassign resolved steps to the hosts at `kept`, in launch order.
fn reassign(steps: &[Resolved], kept: &[usize]) -> Result<Vec<Resolved>, (u8, String)> {
    steps
        .iter()
        .map(|step| admitted(step, kept))
        .collect::<Result<_, _>>()
        .map_err(|e| argument(e.into()))
}

fn admitted(step: &Resolved, kept: &[usize]) -> Result<Resolved, &'static str> {
    let loads = step.loads.iter();
    Ok(Resolved {
        config: spt_cluster::admitted(&step.config, kept)?,
        kind: step.kind,
        loads: loads
            .map(|load| spt_cluster::admitted(load, kept))
            .collect::<Result<_, _>>()?,
    })
}

pub struct Preflight<'a> {
    resolved: &'a [Resolved],
    prepared: Vec<DistributedStep<'a>>,
}

/// Choose `n` hosts in launch order so that each one fits its place. `kinds`
/// numbers the hosts that are planned alike. The first host that fits a
/// place leaves the most hosts for the next ones, so none is reconsidered.
fn select(
    kinds: &[usize],
    n: usize,
    mut fits: impl FnMut(usize, usize) -> bool,
) -> Option<Vec<usize>> {
    let mut kept: Vec<usize> = Vec::with_capacity(n);
    for place in 0..n {
        let first = kept.last().map_or(0, |host| host + 1);
        let last = (kinds.len() + place).checked_sub(n)?;
        let mut refused = std::collections::HashSet::new();
        kept.push((first..=last).find(|&host| {
            !refused.contains(&kinds[host])
                && (fits(place, host) || {
                    refused.insert(kinds[host]);
                    false
                })
        })?);
    }
    Some(kept)
}

/// Whether some allowed selection of hosts can run every step. What a host
/// receives depends on the size of the fleet, its place and its NIC Set.
fn viable(steps: &[Resolved], scenario: &Scenario, minimum: usize) -> bool {
    let loads = steps.iter().flat_map(Resolved::each);
    let Ok(interfaces) = loads
        .map(spt_cluster::participant_interfaces)
        .collect::<Result<Vec<_>, _>>()
    else {
        return false;
    };
    let hosts = interfaces.first().map_or(0, Vec::len);
    let same = |a: usize, b: usize| interfaces.iter().all(|load| load.get(a) == load.get(b));
    let kinds: Vec<usize> = (0..hosts)
        .map(|host| (0..host).find(|&other| same(host, other)).unwrap_or(host))
        .collect();
    (minimum.max(1)..=hosts).rev().any(|n| {
        let first: Vec<usize> = (0..n).collect();
        let Ok(fleet) = reassign(steps, &first) else {
            return false;
        };
        let Ok(plans) = fleet.iter().map(Slices::new).collect::<Result<Vec<_>, _>>() else {
            return false;
        };
        let kept = select(&kinds, n, |place, host| {
            let mut sets = interfaces.iter().map(|load| &*load[host]);
            plans
                .iter()
                .all(|step| step.fits(place, &mut sets, &scenario.home))
        });
        // Repeated seeds depend on the number of hosts only.
        kept.and_then(|kept| reassign(steps, &kept).ok())
            .is_some_and(|fleet| {
                fleet
                    .iter()
                    .all(|step| DistributedStep::possible(step, &scenario.home))
            })
    })
}

/// Refuse a run before contacting any host. With a flexible minimum a
/// smaller fleet may be able to run a step that the whole fleet cannot,
/// for example one operation. The admitted fleet is planned again.
pub fn preflight<'a>(
    resolved: &'a [Resolved],
    scenario: &Scenario,
    options: &Verify,
) -> Result<Preflight<'a>, (u8, String)> {
    // Every host is planned with a configuration per endpoint.
    let _trust = spt_driver_s3::SharedTrust::hold();
    let prepared = match plans(resolved, scenario) {
        Ok(prepared) => prepared,
        Err(reason) => {
            if options.minimum == options.hosts.len()
                || !viable(resolved, scenario, options.minimum)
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
        run: Option<(&Run, &Ledger)>,
        options: &Verify,
        source: Option<&str>,
    ) -> Outcome {
        let Self { resolved, prepared } = self;
        let (run, ledger) = run.unzip();
        let hosts = hosts(options);
        let results = rt.block_on(controller::launch(options, &scenario.cancel))?;
        if let Some((run, ledger)) = run.zip(ledger) {
            ledger.stop_after(rt, run.auto_terminate_seconds, &scenario.cancel);
        }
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
        if let Some((ledger, build)) = ledger.zip(reference.as_ref()) {
            let hosts = admitted.iter().map(|&i| Host {
                host: options.hosts[i].address.clone(),
                original: options.hosts[i].label.clone(),
            });
            ledger.admit(hosts.collect(), build);
        }
        let crew = Crew(Mutex::new(vec![Fleet::new(members)]));
        let spoiled = AtomicBool::new(false);
        let result = if admitted.len() < options.minimum {
            Err(failure("too few workers admitted".into()))
        } else {
            // The first admitted engine is the Entry Node, including on remote-only runs.
            let execution = Execution {
                rt,
                scenario,
                crew: &crew,
                options,
                build: reference.as_ref().unwrap(),
                hosts: &hosts,
                admitted: &admitted,
                run,
                spoiled: &spoiled,
            };
            if prepared.len() == resolved.len() && admitted.len() == hosts.len() {
                execution.phases(source, prepared)
            } else {
                reassign(resolved, &admitted)
                    .and_then(|steps| execution.phases(source, plans(&steps, scenario)?))
            }
        };
        let Err(reason) = crew.close(rt) else {
            return result;
        };
        // The planned end of a run is a good result, but not without a worker.
        let good = match &result {
            Ok(()) => true,
            Err(_) => ledger.is_some_and(|ledger| ledger.is_expired(&result)),
        };
        // One that was lost in a phase that only tidies up is no reason to
        // doubt the result.
        if good && !spoiled.load(Relaxed) {
            return Err(failure(reason.into()));
        }
        spt_tui::diagnostic("Worker shutdown could not be confirmed.".to_owned());
        result
    }
}

/// The workers that have nothing to do now. Each fleet has one on every host,
/// and works on one step at a time.
struct Crew(Mutex<Vec<Fleet<RemoteWorker>>>);

impl Crew {
    /// One that has lost a worker only waits for its end here. But phases that
    /// follow each other have no other one.
    fn take(&self, whole: bool) -> Option<Fleet<RemoteWorker>> {
        let mut all = self.0.lock().unwrap();
        let usable = |fleet: &Fleet<_>| !(whole && fleet.has_lost());
        all.iter().rposition(usable).map(|i| all.remove(i))
    }

    fn put(&self, fleet: Fleet<RemoteWorker>) {
        self.0.lock().unwrap().push(fleet);
    }

    /// Whether a worker did not come to the end of a step.
    fn has_lost(&self) -> bool {
        self.0.lock().unwrap().iter().any(Fleet::has_lost)
    }

    fn close(self, rt: &tokio::runtime::Handle) -> Result<(), &'static str> {
        let fleets = self.0.into_inner().unwrap().into_iter();
        let ends = fleets.map(|fleet| rt.block_on(fleet.close()));
        ends.fold(Ok(()), Result::and)
    }
}

struct Execution<'a> {
    rt: &'a tokio::runtime::Handle,
    scenario: &'a Scenario,
    crew: &'a Crew,
    options: &'a Verify,
    build: &'a EngineBuildInfo,
    hosts: &'a [&'a str],
    admitted: &'a [usize],
    run: Option<&'a Run>,
    /// A phase that may fail has lost a worker.
    spoiled: &'a AtomicBool,
}

/// The steps of a script.
impl Runner for Execution<'_> {
    type Step = Resolved;

    fn check(&self, load: &spt_js::Load) -> Result<Resolved, StepError> {
        let step = resolve(
            self.scenario,
            self.run,
            self.hosts,
            &load.class,
            &load.config,
            &load.appended,
        )?;
        let step = admitted(&step, self.admitted)?;
        DistributedStep::validate(&step, &self.scenario.home)?;
        Ok(step)
    }

    fn id(step: &Resolved) -> &str {
        let id = &step.config.values()["load"]["step"]["id"];
        id.as_str().unwrap_or_default()
    }

    fn threads(step: &Resolved) -> usize {
        DistributedStep::threads(step)
    }

    fn run(&self, step: Resolved, control: Control, publish: &Publisher) -> Result<(), StepError> {
        let plan = DistributedStep::validate(&step, &self.scenario.home)?;
        // A step that gets no workers leaves no directory.
        let fleet = match self.crew.take(true) {
            Some(fleet) => fleet,
            None => self.recruit().map_err(StepError::Execution)?,
        };
        self.execute(fleet, plan, control, publish)
            .map_err(StepError::Execution)
    }
}

impl Execution<'_> {
    /// Workers for another step at the same time.
    fn recruit(&self) -> Result<Fleet<RemoteWorker>, String> {
        let options = self.options.only(self.admitted);
        let launch = controller::launch(&options, &self.scenario.cancel);
        let stopped = || self.scenario.cancel.load(Relaxed);
        let workers = self.rt.block_on(launch);
        let workers = workers.map_err(|(_, reason)| match stopped() {
            true => spt_bin::CANCELLED.to_owned(),
            false => reason,
        })?;
        let mut problem = None;
        let mut members = Vec::with_capacity(workers.len());
        for (worker, host) in workers.into_iter().zip(&options.hosts) {
            match worker {
                Ok(worker) => {
                    if worker.build != *self.build {
                        problem = Some("the workers on a host have different builds".to_owned());
                    }
                    members.push(worker.member);
                }
                Err(reason) => {
                    problem = Some(format!("Worker {} unavailable: {reason}", host.label));
                }
            }
        }
        let fleet = Fleet::new(members);
        let Some(problem) = problem else {
            return Ok(fleet);
        };
        let _ = self.rt.block_on(fleet.close());
        Err(match stopped() {
            true => spt_bin::CANCELLED.to_owned(),
            false => format!("no workers for another step at the same time. {problem}"),
        })
    }

    fn execute(
        &self,
        mut fleet: Fleet<RemoteWorker>,
        plan: DistributedStep<'_>,
        control: Control,
        publish: &Publisher,
    ) -> Result<(), String> {
        let result = self.execute_on(&mut fleet, plan, control, publish);
        self.crew.put(fleet);
        result
    }

    fn execute_on(
        &self,
        fleet: &mut Fleet<RemoteWorker>,
        plan: DistributedStep<'_>,
        control: Control,
        publish: &Publisher,
    ) -> Result<(), String> {
        let cancel = &self.scenario.cancel;
        let (inputs, mut collection) = plan.prepare(self.build, control)?;
        if self.run.is_none_or(|run| run.api_port.is_some()) {
            collection.include_entry(&inputs[0])?;
        }
        let observed = collection.observe(fleet, inputs, cancel.clone(), control.signals, publish);
        let execution = self.rt.block_on(observed)?;
        collection.finish(execution.receipts, execution.started, publish, cancel)
    }

    fn phases(&self, source: Option<&str>, prepared: Vec<DistributedStep<'_>>) -> Outcome {
        let scenario = self.scenario;
        let execute = |plan: DistributedStep<'_>| {
            let control = Control::from(&scenario.cancel);
            let fleet = self.crew.take(false).expect("no other step has it");
            self.execute(fleet, plan, control, &scenario.publish)
                .map_err(failure)
        };
        if let Some(source) = source {
            return beside::script(scenario, self, source).map_err(|e| failure(script_error(e)));
        }
        let Some(run) = self.run else {
            return prepared.into_iter().try_for_each(execute);
        };
        let mut plans: Vec<_> = prepared.into_iter().map(Some).collect();
        phases::run(run, &scenario.cancel, |i, settings| {
            let Some(settings) = settings else {
                let result = execute(plans[i].take().expect("a phase is executed once"));
                if self.crew.has_lost() && run.steps[i].best_effort {
                    self.spoiled.store(true, Relaxed);
                }
                return result;
            };
            let phase = &run.steps[i];
            let overlay = std::slice::from_ref(&settings);
            let step = resolve(
                scenario,
                self.run,
                self.hosts,
                &phase.class,
                overlay,
                &phase.loads,
            );
            let step = step.map_err(step_error)?;
            let step = admitted(&step, self.admitted).map_err(|e| argument(e.into()))?;
            execute(DistributedStep::validate(&step, &scenario.home).map_err(step_error)?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::select;

    #[test]
    fn a_selection_is_found_exactly_when_one_exists() {
        let mut found = [0; 2];
        for case in 0..4000u64 {
            let mut rng = fastrand::Rng::with_seed(case);
            let hosts = rng.usize(1..=6);
            let n = rng.usize(1..=hosts);
            let kinds: Vec<usize> = (0..hosts).map(|_| rng.usize(0..3)).collect();
            let table: Vec<bool> = (0..n * 3).map(|_| rng.u8(0..10) < 6).collect();
            let expected = (0u32..1 << hosts).any(|mask| {
                let kept: Vec<_> = (0..hosts).filter(|i| mask >> i & 1 == 1).collect();
                kept.len() == n
                    && (kept.iter().enumerate()).all(|(place, &i)| table[place * 3 + kinds[i]])
            });
            let mut asked = std::collections::HashSet::new();
            let kept = select(&kinds, n, |place, host| {
                let fits = table[place * 3 + kinds[host]];
                assert!(asked.insert((place, kinds[host])));
                fits
            });
            assert_eq!(kept.is_some(), expected, "case {case}");
            if let Some(kept) = kept {
                assert!(kept.len() == n && kept.is_sorted_by(|a, b| a < b));
                let fit = |(place, &i): (usize, &usize)| table[place * 3 + kinds[i]];
                assert!(kept.iter().enumerate().all(fit));
            }
            found[usize::from(expected)] += 1;
        }
        assert!(found.iter().all(|&n| n > 500), "{found:?}");
        assert_eq!(select(&[0], 2, |_, _| true), None);
    }
}
