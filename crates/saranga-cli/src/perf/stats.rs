//! `LiveStatistics` and `RateSampler`: per-second rates and latency
//! percentiles of the producers and listeners, printed, and written to the
//! `--json` report and the `--hdr` histogram log.

use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Instant;

use saranga_storage::table::TableOut;

use super::hdr::{Histogram, LogWriter, Recorder};

/// Java's `System.lineSeparator()`.
pub const LINE_SEPARATOR: &str = if cfg!(windows) { "\r\n" } else { "\n" };

/// `System.currentTimeMillis`.
pub fn now_ms() -> i64 {
    crate::client::jms::now_millis()
}

/// What a producer's load generator counts and records
/// (`AsyncJms2ProducerFacade`'s counters and the generator's recorders).
#[derive(Debug, Default)]
pub struct ProducerStats {
    pub sent: AtomicI64,
    pub completed: AtomicI64,
    pub not_available: AtomicI64,
    pub negative_latencies: AtomicI64,
    pub send_completed_latencies: Recorder,
    /// Only for a producer with a target rate.
    pub wait_latencies: Option<Recorder>,
    pub fatal: AtomicBool,
}

/// What a `RecordingMessageListener` counts and records.
#[derive(Debug)]
pub struct ListenerStats {
    pub received: AtomicI64,
    pub negative_latencies: AtomicI64,
    pub latencies: Recorder,
    /// Shared by all the listeners of a benchmark: a broken connection.
    pub fatal: Arc<AtomicBool>,
}

/// `RateSampler`: the change of a counter between two samples.
struct RateSampler {
    sampling: Box<dyn Fn() -> i64 + Send>,
    last_sample: i64,
    last_sample_time: Instant,
    rate: i64,
    time_span_ns: i64,
}

impl RateSampler {
    fn of(sampling: impl Fn() -> i64 + Send + 'static) -> Self {
        let last_sample = sampling();
        Self {
            sampling: Box::new(sampling),
            last_sample,
            last_sample_time: Instant::now(),
            rate: 0,
            time_span_ns: 0,
        }
    }

    fn run(&mut self) {
        let now = Instant::now();
        let sample = (self.sampling)();
        self.rate = sample - self.last_sample;
        self.time_span_ns = now.duration_since(self.last_sample_time).as_nanos() as i64;
        self.last_sample = sample;
        self.last_sample_time = now;
    }

    fn report_rate(&self, interval_ns: i64) -> i64 {
        if self.time_span_ns == 0 {
            return 0;
        }
        ((self.rate as i128 * interval_ns as i128) / self.time_span_ns as i128) as i64
    }
}

/// One kind of latency: the histograms taken from each recorder, their
/// sum over the interval and over the whole (not warming up) run.
struct Latencies {
    per_source: Vec<Option<Histogram>>,
    interval: Histogram,
    accumulated: Histogram,
}

impl Latencies {
    fn new(sources: usize) -> Self {
        Self {
            per_source: vec![None; sources],
            interval: Histogram::default(),
            accumulated: Histogram::default(),
        }
    }

    /// `getIntervalHistogram` of each recorder, then `aggregateLatencies`.
    fn sample<'a>(
        &mut self,
        recorders: impl Iterator<Item = &'a Recorder>,
        warmup: bool,
        last_sample_time: i64,
        sample_time: i64,
    ) {
        for (slot, recorder) in self.per_source.iter_mut().zip(recorders) {
            *slot = Some(recorder.interval(slot.take()));
        }
        self.interval.reset();
        self.interval.start_ms = last_sample_time;
        self.interval.end_ms = sample_time;
        for h in self.per_source.iter().flatten() {
            self.interval.add(h);
        }
        if !warmup {
            self.accumulated.add(&self.interval);
        }
    }
}

pub struct LiveStatistics {
    producers: Vec<Arc<ProducerStats>>,
    listeners: Option<Vec<Arc<ListenerStats>>>,
    wait: Option<Latencies>,
    sent_latencies: Option<Latencies>,
    end_to_end: Option<Latencies>,
    sent: Option<RateSampler>,
    blocked: Option<RateSampler>,
    completed: Option<RateSampler>,
    received: Option<RateSampler>,
    interval_table: Option<TableOut>,
    interval_column_sizes: Vec<usize>,
    sample_time: i64,
    json: Option<std::io::BufWriter<std::fs::File>>,
    json_samples: u64,
    hdr: Option<LogWriter>,
}

/// `ReportInterval.sec`.
const SEC_NS: i64 = 1_000_000_000;

impl LiveStatistics {
    pub fn new(
        json: Option<&str>,
        hdr: Option<&str>,
        producers: Vec<Arc<ProducerStats>>,
        listeners: Option<Vec<Arc<ListenerStats>>>,
    ) -> anyhow::Result<Self> {
        let has_producers = !producers.is_empty();
        let sum = |f: fn(&ProducerStats) -> i64| {
            let p = producers.clone();
            move || p.iter().map(|s| f(s)).sum::<i64>()
        };
        let (sent, blocked, completed) = if has_producers {
            (
                Some(RateSampler::of(sum(|s| s.sent.load(Ordering::Relaxed)))),
                Some(RateSampler::of(sum(|s| {
                    s.not_available.load(Ordering::Relaxed)
                }))),
                Some(RateSampler::of(sum(|s| {
                    s.completed.load(Ordering::Relaxed)
                }))),
            )
        } else {
            (None, None, None)
        };
        let received = listeners.as_ref().map(|l| {
            let l = l.clone();
            RateSampler::of(move || l.iter().map(|s| s.received.load(Ordering::Relaxed)).sum())
        });
        let json = match json {
            Some(path) => {
                let mut w = std::io::BufWriter::new(std::fs::File::create(path)?);
                w.write_all(b"[\n")?;
                Some(w)
            }
            None => None,
        };
        let hdr = match hdr {
            Some(path) => {
                let mut w = LogWriter::create(path)?;
                w.output_log_format_version()?;
                w.output_legend()?;
                Some(w)
            }
            None => None,
        };
        Ok(Self {
            wait: (has_producers && producers[0].wait_latencies.is_some())
                .then(|| Latencies::new(producers.len())),
            sent_latencies: has_producers.then(|| Latencies::new(producers.len())),
            end_to_end: listeners.as_ref().map(|l| Latencies::new(l.len())),
            producers,
            listeners,
            sent,
            blocked,
            completed,
            received,
            interval_table: None,
            interval_column_sizes: Vec::new(),
            sample_time: now_ms(),
            json,
            json_samples: 0,
            hdr,
        })
    }

    fn any_fatal_error(&self) -> bool {
        self.producers
            .iter()
            .any(|p| p.fatal.load(Ordering::Relaxed))
            || self
                .listeners
                .iter()
                .flatten()
                .any(|l| l.fatal.load(Ordering::Relaxed))
    }

    fn negative_latencies(&self) -> i64 {
        let mut sum: i64 = self
            .producers
            .iter()
            .map(|p| p.negative_latencies.load(Ordering::Relaxed))
            .sum();
        if let Some(listeners) = &self.listeners {
            sum += listeners
                .iter()
                .map(|l| l.negative_latencies.load(Ordering::Relaxed))
                .sum::<i64>();
        }
        sum
    }

    pub fn sample_metrics(&mut self, warmup: bool) {
        let last = self.sample_time;
        self.sample_time = now_ms();
        for r in [
            &mut self.received,
            &mut self.completed,
            &mut self.blocked,
            &mut self.sent,
        ]
        .into_iter()
        .flatten()
        {
            r.run();
        }
        let now = self.sample_time;
        if let (Some(l), Some(listeners)) = (&mut self.end_to_end, &self.listeners) {
            l.sample(listeners.iter().map(|s| &s.latencies), warmup, last, now);
        }
        if let Some(l) = &mut self.sent_latencies {
            l.sample(
                self.producers.iter().map(|p| &p.send_completed_latencies),
                warmup,
                last,
                now,
            );
        }
        if let Some(l) = &mut self.wait {
            l.sample(
                self.producers
                    .iter()
                    .flat_map(|p| p.wait_latencies.as_ref()),
                warmup,
                last,
                now,
            );
        }
    }

    /// `outAtInterval` at `ReportInterval.sec`.
    ///
    /// Without latencies each interval is a row of one table, which
    /// [`Self::out_summary`] closes; with them, an interval takes more than
    /// a row, and is a pair of tables of its own.
    pub fn out_at_interval(
        &mut self,
        warmup: bool,
        out: &mut String,
        include_latencies: bool,
        ascii: bool,
    ) -> anyhow::Result<()> {
        let mut titles = vec!["warmup".to_owned()];
        let mut rates = vec![warmup.to_string()];
        add_rate(&mut titles, &mut rates, "sent", &self.sent);
        add_rate(&mut titles, &mut rates, "blocked", &self.blocked);
        add_rate(&mut titles, &mut rates, "completed", &self.completed);
        add_rate(&mut titles, &mut rates, "received", &self.received);
        if include_latencies {
            let mut latencies = Vec::new();
            add_latencies(
                &mut latencies,
                "send delay time",
                self.wait.as_ref().map(|l| &l.interval),
            );
            add_latencies(
                &mut latencies,
                "send ack time",
                self.sent_latencies.as_ref().map(|l| &l.interval),
            );
            add_latencies(
                &mut latencies,
                "transfer time",
                self.end_to_end.as_ref().map(|l| &l.interval),
            );
            out.push('\n');
            out.push_str(&render_tables(|w| {
                write_table(w, ascii, &titles, &[rates.clone()])?;
                write_table(w, ascii, &latency_titles("interval (us)"), &latencies)
            }));
        } else {
            let rendered = render_tables(|w| self.write_interval_row(w, ascii, &titles, &rates));
            out.push_str(&rendered);
        }
        self.append_json_interval(warmup)?;
        self.append_tagged_hdr(warmup)?;
        Ok(())
    }

    fn write_interval_row(
        &mut self,
        w: &mut dyn io::Write,
        ascii: bool,
        titles: &[String],
        rates: &[String],
    ) -> io::Result<()> {
        if self.interval_table.is_none() {
            self.interval_column_sizes = titles.iter().map(|t| t.len() + 2).collect();
            let table = TableOut::new("|", 2, self.interval_column_sizes.clone()).with_ascii(ascii);
            table.write_top_separator(w)?;
            table.write_row(w, &align_cells(titles, &self.interval_column_sizes), None)?;
            table.write_separator(w)?;
            self.interval_table = Some(table);
        }
        if let Some(table) = &self.interval_table {
            table.write_row(w, &align_cells(rates, &self.interval_column_sizes), None)?;
        }
        Ok(())
    }

    fn append_json_interval(&mut self, warmup: bool) -> anyhow::Result<()> {
        if self.json.is_none() {
            return Ok(());
        }
        let mut j = JsonObject::default();
        j.string("sampleType", "interval");
        j.raw("warmup", &warmup.to_string());
        j.raw("time", &self.sample_time.to_string());
        for (name, r) in [
            ("sent", &self.sent),
            ("delayed", &self.blocked),
            ("completed", &self.completed),
            ("received", &self.received),
        ] {
            if let Some(r) = r {
                j.raw(name, &r.report_rate(SEC_NS).to_string());
            }
        }
        add_percentiles(
            &mut j,
            "delaySendTime",
            self.wait.as_ref().map(|l| &l.interval),
        );
        add_percentiles(
            &mut j,
            "sendTime",
            self.sent_latencies.as_ref().map(|l| &l.interval),
        );
        add_percentiles(
            &mut j,
            "transferTime",
            self.end_to_end.as_ref().map(|l| &l.interval),
        );
        self.write_json(j)
    }

    fn write_json(&mut self, j: JsonObject) -> anyhow::Result<()> {
        let Some(w) = &mut self.json else {
            return Ok(());
        };
        if self.json_samples > 0 {
            w.write_all(b",\n")?;
        }
        self.json_samples += 1;
        w.write_all(j.finish().as_bytes())?;
        w.flush()?;
        Ok(())
    }

    fn append_tagged_hdr(&mut self, warmup: bool) -> anyhow::Result<()> {
        let Some(w) = &mut self.hdr else {
            return Ok(());
        };
        for (l, tag) in [
            (&mut self.wait, "delay send"),
            (&mut self.sent_latencies, "send"),
            (&mut self.end_to_end, "transfer"),
        ] {
            if let Some(l) = l {
                l.interval.tag = Some(if warmup {
                    format!("warmup {tag}")
                } else {
                    tag.to_owned()
                });
                w.output_interval_histogram(&l.interval)?;
            }
        }
        Ok(())
    }

    /// `outSummary`.
    pub fn out_summary(&mut self, out: &mut String, ascii: bool) -> anyhow::Result<()> {
        if let Some(closing) = self.interval_table.take() {
            out.push_str(&render_tables(|w| closing.write_bottom_separator(w)));
            out.push('\n');
        }
        out.push_str("\n--- SUMMARY");
        let failed = self.any_fatal_error();
        let _ = writeln!(
            out,
            "\n--- result: {}",
            if failed { "fail" } else { "success" }
        );
        let negative_latencies = self.negative_latencies();
        if negative_latencies > 0 {
            let _ = writeln!(
                out,
                "--- WARNING: {negative_latencies} negative latencies were not recorded, so the latency results are not valid: a clock stepped back, the clocks of two hosts differ, or messages were sent by another process"
            );
        }

        let mut totals = Vec::new();
        add_total(&mut totals, "sent", &self.sent);
        add_total(&mut totals, "blocked", &self.blocked);
        add_total(&mut totals, "completed", &self.completed);
        add_total(&mut totals, "received", &self.received);

        let mut latencies = Vec::new();
        add_latencies(
            &mut latencies,
            "delay send time",
            self.wait.as_ref().map(|l| &l.accumulated),
        );
        add_latencies(
            &mut latencies,
            "send time",
            self.sent_latencies.as_ref().map(|l| &l.accumulated),
        );
        add_latencies(
            &mut latencies,
            "transfer time",
            self.end_to_end.as_ref().map(|l| &l.accumulated),
        );

        let total_titles = vec!["total".to_owned(), "messages".to_owned()];
        let latency_header = latency_titles("aggregated (us)");
        out.push_str(&render_tables(|w| {
            write_table(w, ascii, &total_titles, &totals)?;
            write_table(w, ascii, &latency_header, &latencies)
        }));

        if self.json.is_some() {
            let mut j = JsonObject::default();
            j.string("sampleType", "summary");
            j.raw("time", &self.sample_time.to_string());
            j.string("result", if failed { "fail" } else { "success" });
            if negative_latencies > 0 {
                j.raw("negativeLatencies", &negative_latencies.to_string());
            }
            for (name, r) in [
                ("totalSent", &self.sent),
                ("totalBlocked", &self.blocked),
                ("totalCompleted", &self.completed),
                ("totalReceived", &self.received),
            ] {
                if let Some(r) = r {
                    j.raw(name, &r.last_sample.to_string());
                }
            }
            add_percentiles(
                &mut j,
                "totalDelaySendTime",
                self.wait.as_ref().map(|l| &l.accumulated),
            );
            add_percentiles(
                &mut j,
                "totalSendTime",
                self.sent_latencies.as_ref().map(|l| &l.accumulated),
            );
            add_percentiles(
                &mut j,
                "totalTransferTime",
                self.end_to_end.as_ref().map(|l| &l.accumulated),
            );
            self.write_json(j)?;
        }
        Ok(())
    }

    pub fn close(mut self) -> anyhow::Result<()> {
        if let Some(mut w) = self.json.take() {
            w.write_all(b"\n]")?;
            w.flush()?;
        }
        if let Some(w) = self.hdr.take() {
            w.close()?;
        }
        Ok(())
    }
}

fn add_rate(
    titles: &mut Vec<String>,
    rates: &mut Vec<String>,
    metric: &str,
    sampler: &Option<RateSampler>,
) {
    if let Some(s) = sampler {
        titles.push(format!("{metric} msg/sec"));
        rates.push(s.report_rate(SEC_NS).to_string());
    }
}

fn add_total(rows: &mut Vec<Vec<String>>, metric: &str, sampler: &Option<RateSampler>) {
    if let Some(s) = sampler {
        rows.push(vec![metric.to_owned(), s.last_sample.to_string()]);
    }
}

fn add_latencies(rows: &mut Vec<Vec<String>>, metric: &str, h: Option<&Histogram>) {
    if let Some(h) = h {
        rows.push(vec![
            metric.to_owned(),
            decimal2(h.mean()),
            decimal2(h.value_at_percentile(50.0) as f64),
            decimal2(h.value_at_percentile(90.0) as f64),
            decimal2(h.value_at_percentile(99.0) as f64),
            decimal2(h.value_at_percentile(99.9) as f64),
            decimal2(h.value_at_percentile(99.99) as f64),
            decimal2(h.max_value() as f64),
        ]);
    }
}

fn latency_titles(title: &str) -> Vec<String> {
    vec![
        title.to_owned(),
        "mean".to_owned(),
        "50.00%".to_owned(),
        "90.00%".to_owned(),
        "99.00%".to_owned(),
        "99.90%".to_owned(),
        "99.99%".to_owned(),
        "max".to_owned(),
    ]
}

fn render_tables(f: impl FnOnce(&mut dyn io::Write) -> io::Result<()>) -> String {
    let mut buf = Vec::new();
    let _ = f(&mut buf);
    String::from_utf8(buf)
        .unwrap_or_default()
        .trim_end()
        .to_owned()
}

fn write_table(
    w: &mut dyn io::Write,
    ascii: bool,
    titles: &[String],
    rows: &[Vec<String>],
) -> io::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut column_sizes: Vec<usize> = titles.iter().map(|t| t.len() + 2).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            column_sizes[i] = column_sizes[i].max(cell.len() + 2);
        }
    }
    let table = TableOut::new("|", 2, column_sizes.clone()).with_ascii(ascii);
    table.write_top_separator(w)?;
    table.write_row(w, &align_cells(titles, &column_sizes), None)?;
    table.write_separator(w)?;
    for row in rows {
        table.write_row(w, &align_cells(row, &column_sizes), None)?;
    }
    table.write_bottom_separator(w)
}

// The first column holds names, on the left, and the others numbers, on the right.
fn align_cells(cells: &[String], column_sizes: &[usize]) -> Vec<String> {
    let mut aligned = Vec::with_capacity(cells.len());
    if let Some(first) = cells.first() {
        aligned.push(format!(" {first}"));
    }
    for (i, cell) in cells.iter().enumerate().skip(1) {
        let pad = column_sizes[i].saturating_sub(cell.len() + 1);
        aligned.push(format!("{}{cell} ", " ".repeat(pad)));
    }
    aligned
}

/// `addPercentiles`: the mean as text, the percentiles as numbers.
fn add_percentiles(j: &mut JsonObject, metric: &str, h: Option<&Histogram>) {
    let Some(h) = h else {
        return;
    };
    let mut p = JsonObject::default();
    p.string("mean", &decimal2(h.mean()));
    for (name, percentile) in [
        ("50", 50.0),
        ("90", 90.0),
        ("99", 99.0),
        ("99.9", 99.9),
        ("99.99", 99.99),
    ] {
        p.raw(name, &h.value_at_percentile(percentile).to_string());
    }
    p.raw("max", &h.max_value().to_string());
    p.raw("count", &h.total_count().to_string());
    j.raw(metric, &p.finish());
}

/// `DecimalFormat("0.00")`: two decimals, half even on the exact value.
pub fn decimal2(v: f64) -> String {
    format!("{v:.2}")
}

/// A compact JSON object, its members in the order added.
#[derive(Default)]
struct JsonObject {
    s: String,
}

impl JsonObject {
    fn key(&mut self, k: &str) {
        self.s.push(if self.s.is_empty() { '{' } else { ',' });
        self.s.push('"');
        self.s.push_str(k);
        self.s.push_str("\":");
    }

    fn raw(&mut self, k: &str, v: &str) {
        self.key(k);
        self.s.push_str(v);
    }

    fn string(&mut self, k: &str, v: &str) {
        self.key(k);
        self.s.push('"');
        self.s.push_str(v);
        self.s.push('"');
    }

    fn finish(mut self) -> String {
        if self.s.is_empty() {
            self.s.push('{');
        }
        self.s.push('}');
        self.s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use saranga_storage::table::{BOX_BOTTOM_LEFT, BOX_TOP_LEFT, BOX_VERTICAL};

    #[test]
    fn formats() {
        assert_eq!(decimal2(0.125), "0.12");
        assert_eq!(decimal2(0.375), "0.38");
        assert_eq!(decimal2(12.0), "12.00");
        let mut j = JsonObject::default();
        j.string("a", "b");
        j.raw("c", "1");
        assert_eq!(j.finish(), r#"{"a":"b","c":1}"#);
    }

    #[test]
    fn summary_tables_unicode_and_ascii() {
        let mut s = LiveStatistics::new(None, None, Vec::new(), Some(Vec::new())).unwrap();
        s.sample_metrics(false);
        let mut out = String::new();
        s.out_summary(&mut out, false).unwrap();
        assert!(out.contains("--- SUMMARY"), "{out}");
        assert!(out.contains("--- result: success"), "{out}");
        assert!(out.contains(BOX_TOP_LEFT), "{out}");
        assert!(out.contains(&format!("{BOX_VERTICAL} received ")), "{out}");
        assert!(
            out.contains(&format!("{BOX_VERTICAL} transfer time ")),
            "{out}"
        );
        assert!(!out.contains("send time"), "{out}");
        s.close().unwrap();

        let mut s = LiveStatistics::new(None, None, Vec::new(), Some(Vec::new())).unwrap();
        s.sample_metrics(false);
        let mut out = String::new();
        s.out_summary(&mut out, true).unwrap();
        assert!(out.contains("| received "), "{out}");
        assert!(out.contains("| transfer time "), "{out}");
        assert!(!out.contains(BOX_VERTICAL), "{out}");
        s.close().unwrap();
    }

    #[test]
    fn intervals_are_rows_of_one_table() {
        let mut s = LiveStatistics::new(None, None, Vec::new(), Some(Vec::new())).unwrap();
        s.sample_metrics(true);
        let mut first = String::new();
        s.out_at_interval(true, &mut first, false, false).unwrap();
        assert_eq!(first.matches(BOX_TOP_LEFT).count(), 1, "{first}");
        assert!(first.contains("received msg/sec"), "{first}");
        assert!(first.contains(" true "), "{first}");

        s.sample_metrics(false);
        let mut second = String::new();
        s.out_at_interval(false, &mut second, false, false).unwrap();
        assert!(!second.contains(BOX_TOP_LEFT), "{second}");
        assert!(!second.contains("received msg/sec"), "{second}");
        assert!(second.contains(" false "), "{second}");
        assert_eq!(second.lines().count(), 1, "{second}");

        let mut summary = String::new();
        s.out_summary(&mut summary, false).unwrap();
        assert!(summary.starts_with(BOX_BOTTOM_LEFT), "{summary}");
        s.close().unwrap();
    }

    #[test]
    fn interval_with_latencies_is_own_tables() {
        let p = Arc::new(ProducerStats::default());
        let mut s = LiveStatistics::new(None, None, vec![p.clone()], None).unwrap();
        p.sent.store(10, Ordering::Relaxed);
        p.send_completed_latencies.record(100);
        std::thread::sleep(std::time::Duration::from_millis(5));
        s.sample_metrics(false);
        let mut out = String::new();
        s.out_at_interval(false, &mut out, true, false).unwrap();
        assert_eq!(out.matches(BOX_TOP_LEFT).count(), 2, "{out}");
        assert_eq!(out.matches(BOX_BOTTOM_LEFT).count(), 2, "{out}");
        assert!(out.contains("sent msg/sec"), "{out}");
        assert!(
            out.contains(&format!("{BOX_VERTICAL} send ack time ")),
            "{out}"
        );
        assert!(out.contains("100.00"), "{out}");

        let mut summary = String::new();
        s.out_summary(&mut summary, false).unwrap();
        assert!(summary.starts_with("\n--- SUMMARY"), "{summary}");
        s.close().unwrap();
    }

    #[test]
    fn negative_latencies_warning_and_json_field() {
        let dir = tempfile::tempdir().unwrap();
        let json_path = dir.path().join("report.json");
        let p = Arc::new(ProducerStats::default());
        p.negative_latencies.store(3, Ordering::Relaxed);
        let mut s =
            LiveStatistics::new(Some(json_path.to_str().unwrap()), None, vec![p], None).unwrap();
        s.sample_metrics(false);
        let mut out = String::new();
        s.out_summary(&mut out, true).unwrap();
        s.close().unwrap();
        assert!(
            out.contains("--- WARNING: 3 negative latencies were not recorded"),
            "{out}"
        );
        let json = std::fs::read_to_string(&json_path).unwrap();
        assert!(json.contains("\"negativeLatencies\":3"), "{json}");
    }
}
