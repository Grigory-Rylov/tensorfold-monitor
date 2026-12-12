use std::collections::HashMap;

pub type Labels = HashMap<String, String>;

/// One sample: name, labels, value.
pub struct PromSample {
    pub labels: Labels,
    pub value: f64,
}

pub type PromMetrics = HashMap<String, Vec<PromSample>>;

pub fn parse(text: &str) -> PromMetrics {
    let mut out: PromMetrics = HashMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(sp) = line.rfind(' ') else { continue };
        let head = &line[..sp];
        let raw = &line[sp + 1..];
        let Ok(value) = raw.trim().parse::<f64>() else { continue };
        let (name, labels) = match head.find('{') {
            Some(i) => {
                let name = &head[..i];
                let mut labels = Labels::new();
                let body = head[i + 1..].trim_end_matches('}');
                for part in body.split(',') {
                    if let Some(eq) = part.find('=') {
                        let k = part[..eq].trim().to_string();
                        let v = part[eq + 1..].trim().trim_matches('"').to_string();
                        labels.insert(k, v);
                    }
                }
                (name, labels)
            }
            None => (head, Labels::new()),
        };
        out.entry(name.to_string())
            .or_default()
            .push(PromSample { labels, value });
    }
    out
}

pub fn metric<'a>(m: &'a PromMetrics, name: &str) -> Option<f64> {
    m.get(name).and_then(|v| v.first()).map(|s| s.value)
}

pub fn labeled<'a>(m: &'a PromMetrics, name: &str) -> impl Iterator<Item = &'a PromSample> {
    m.get(name).into_iter().flatten()
}

/// Buckets ordered by `le`; returns seconds at quantile q in (0,1).
pub fn hist_percentile(mut buckets: Vec<(f64, f64)>, q: f64) -> Option<f64> {
    buckets.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    let total = buckets.last()?.1;
    if total <= 0.0 {
        return None;
    }
    let target = q * total;
    let (mut prev_le, mut prev_c) = (0.0, 0.0);
    for (le, c) in buckets {
        if c >= target {
            if c == prev_c {
                return Some(le);
            }
            let frac = (target - prev_c) / (c - prev_c);
            if le.is_infinite() {
                return Some(prev_le);
            }
            return Some(prev_le + frac * (le - prev_le));
        }
        prev_le = le;
        prev_c = c;
    }
    None
}

pub fn ttft_buckets(m: &PromMetrics) -> Vec<(f64, f64)> {
    labeled(m, "tensorfold:time_to_first_token_seconds_bucket")
        .filter_map(|s| {
            let le = s.labels.get("le")?;
            let le = if le == "+Inf" {
                f64::INFINITY
            } else {
                le.parse::<f64>().ok()?
            };
            Some((le, s.value))
        })
        .collect()
}
