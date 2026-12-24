//! The Prometheus text format as written by `prometheus/common/expfmt`.

use std::fmt::Write;

use crate::go::strconv::format_float;

pub(super) const CONTENT_TYPE: &str =
    "text/plain; version=0.0.4; charset=utf-8; escaping=underscores";

pub(super) type Labels = Vec<(String, String)>;

pub(super) enum Sample {
    Value(f64),
    Histogram {
        /// Upper bounds and cumulative counts, without `+Inf`.
        buckets: Vec<(f64, u64)>,
        sum: f64,
        count: u64,
    },
}

pub(super) struct Family {
    pub name: String,
    pub help: String,
    pub kind: &'static str,
    /// Labels must be sorted by their names before escaping.
    pub samples: Vec<(Labels, Sample)>,
}

/// Families must be sorted by name and nonempty.
pub(super) fn write(out: &mut String, families: &mut [Family]) {
    for family in families {
        family.samples.sort_by(|(a, _), (b, _)| {
            let values =
                |labels: &Labels| labels.iter().map(|(_, v)| v.clone()).collect::<Vec<_>>();
            a.len()
                .cmp(&b.len())
                .then_with(|| values(a).cmp(&values(b)))
        });
        let name = &family.name;
        let help = family.help.replace('\\', "\\\\").replace('\n', "\\n");
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {}", family.kind);
        for (labels, sample) in &family.samples {
            match sample {
                Sample::Value(v) => write_line(out, name, "", labels, None, *v),
                Sample::Histogram {
                    buckets,
                    sum,
                    count,
                } => {
                    for (bound, n) in buckets {
                        write_line(out, name, "_bucket", labels, Some(*bound), *n as f64);
                    }
                    if buckets
                        .last()
                        .is_none_or(|(bound, _)| *bound != f64::INFINITY)
                    {
                        write_line(
                            out,
                            name,
                            "_bucket",
                            labels,
                            Some(f64::INFINITY),
                            *count as f64,
                        );
                    }
                    write_line(out, name, "_sum", labels, None, *sum);
                    write_line(out, name, "_count", labels, None, *count as f64);
                }
            }
        }
    }
}

fn write_line(
    out: &mut String,
    name: &str,
    suffix: &str,
    labels: &Labels,
    le: Option<f64>,
    value: f64,
) {
    out.push_str(name);
    out.push_str(suffix);
    let mut separator = '{';
    for (key, value) in labels {
        let value = value
            .replace('\\', "\\\\")
            .replace('\n', "\\n")
            .replace('"', "\\\"");
        let _ = write!(out, "{separator}{key}=\"{value}\"");
        separator = ',';
    }
    if let Some(bound) = le {
        let _ = write!(out, "{separator}le=\"{}\"", format_float(bound));
        separator = ',';
    }
    if separator == ',' {
        out.push('}');
    }
    let _ = writeln!(out, " {}", format_float(value));
}
