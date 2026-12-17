use serde_json::Value;
use std::{io, time::Duration};

pub(super) struct Settings {
    pub warmup: f64,
    pub min_turnovers: f64,
    pub min_duration: Duration,
    pub period: Option<Duration>,
    pub summary: bool,
    pub quantiles: Vec<f64>,
    pub size: String,
    pub count_limit: u64,
    pub time_limit: u64,
    pub run_id: String,
    pub cluster_id: String,
}

fn invalid(path: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!("invalid {}", path.trim_start_matches('/').replace('/', ".")),
    )
}

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|n| n.is_finite() && *n >= 0.0)
}

fn duration(value: &Value) -> Option<Duration> {
    if value.is_number() {
        return Some(Duration::from_millis(
            (number(value)? * 1000.).round() as u64
        ));
    }
    let text = value.as_str()?.trim();
    let (digits, unit) = text.split_at(text.bytes().take_while(u8::is_ascii_digit).count());
    if unit.eq_ignore_ascii_case("ms") {
        return Some(Duration::from_millis(digits.parse().ok()?));
    }
    let multiplier = match unit.to_ascii_lowercase().as_str() {
        "" | "s" | ".seconds" => 1,
        "m" | ".minutes" => 60,
        "h" | ".hours" => 3_600,
        "d" | ".days" => 86_400,
        _ => return None,
    };
    Some(Duration::from_secs(
        digits.parse::<u64>().ok()?.checked_mul(multiplier)?,
    ))
}

impl Settings {
    pub fn read(config: &Value) -> io::Result<Self> {
        let seconds = |path: &str, default| {
            config
                .pointer(path)
                .map_or(Ok(Duration::from_secs(default)), |v| {
                    duration(v).ok_or_else(|| invalid(path))
                })
        };
        let turnovers = |path: &str, default| {
            config
                .pointer(path)
                .map_or(Ok(default), |v| number(v).ok_or_else(|| invalid(path)))
        };
        let persist = |path: &str| {
            config
                .pointer(path)
                .map_or(Ok(true), |v| v.as_bool().ok_or_else(|| invalid(path)))
        };
        let period = seconds("/output/metrics/average/period", 10)?.as_secs();
        let average = persist("/output/metrics/average/persist")?;
        let mut quantiles = vec![0.5, 0.9, 0.99, 0.999];
        let path = "/output/metrics/quantiles";
        if let Some(values) = config.pointer(path) {
            let list = values
                .as_array()
                .filter(|l| !l.is_empty())
                .ok_or_else(|| invalid(path))?;
            for value in list {
                let q = number(value)
                    .filter(|q| *q < 1.0)
                    .ok_or_else(|| invalid(path))?;
                if q > 0.0 {
                    quantiles.push(q);
                }
            }
        } else {
            quantiles.extend([0.25, 0.75]);
        }
        quantiles.sort_by(f64::total_cmp);
        quantiles.dedup();
        let scalar = |path: &str, default: &str| match config.pointer(path) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => default.to_owned(),
        };
        Ok(Self {
            warmup: turnovers("/output/metrics/steady/warmup/turnovers", 1.)?,
            min_turnovers: turnovers("/output/metrics/steady/min/turnovers", 20.)?,
            min_duration: seconds("/output/metrics/steady/min/duration", 20)?,
            period: (average && period != 0).then_some(Duration::from_secs(period)),
            summary: persist("/output/metrics/summary/persist")?,
            quantiles,
            size: scalar("/item/data/size", "1MB"),
            count_limit: scalar("/load/op/limit/count", "0")
                .parse()
                .map_err(|_| invalid("load.op.limit.count"))?,
            time_limit: seconds("/load/step/limit/time", 0)?.as_secs(),
            run_id: scalar("/run/id", "0"),
            cluster_id: scalar("/run/cluster/id", ""),
        })
    }
}
