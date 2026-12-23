use serde_json::json;
use std::{
    fs,
    io::{self, Write},
    time::Instant,
};

pub(super) struct Output<W> {
    pub writer: W,
    pub bytes: u64,
}
impl<W: Write> Write for Output<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.writer.write(buf)?;
        self.bytes = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("output size overflow"))?;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

pub(super) fn record(
    start: Instant,
    input: Option<u64>,
    output: u64,
    complete: bool,
) -> io::Result<()> {
    let peak = fs::read_to_string("/proc/self/status").ok().and_then(|s| {
        s.lines().find_map(|line| {
            line.strip_prefix("VmHWM:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
    });
    writeln!(
        io::stderr().lock(),
        "{}",
        json!({"event":"backtest_resources","complete":complete,
        "elapsed_us":start.elapsed().as_micros(),"peak_rss_kib":peak,"input_bytes":input,"output_bytes":output})
    )
}
