use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Warning,
    Error,
}

impl fmt::Display for LogLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Info => formatter.write_str("INFO"),
            Self::Warning => formatter.write_str("WARN"),
            Self::Error => formatter.write_str("ERROR"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub sequence: u64,
    pub elapsed: Duration,
    pub level: LogLevel,
    pub message: String,
}

pub struct LogBuffer {
    entries: VecDeque<LogEntry>,
    next_sequence: u64,
    started_at: Instant,
    capacity: usize,
}

impl LogBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(capacity.min(1024)),
            next_sequence: 1,
            started_at: Instant::now(),
            capacity,
        }
    }

    pub fn push(&mut self, level: LogLevel, message: impl Into<String>) {
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(LogEntry {
            sequence: self.next_sequence,
            elapsed: self.started_at.elapsed(),
            level,
            message: message.into(),
        });
        self.next_sequence += 1;
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn entries(&self) -> &VecDeque<LogEntry> {
        &self.entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_buffer_evicts_oldest_and_keeps_monotonic_sequence_across_clear() {
        let mut buf = LogBuffer::new(3);
        assert!(buf.entries().is_empty());

        for (level, msg) in [
            (LogLevel::Info, "a"),
            (LogLevel::Warning, "b"),
            (LogLevel::Error, "c"),
            (LogLevel::Info, "d"),
        ] {
            buf.push(level, msg);
        }

        let summary: Vec<_> = buf
            .entries()
            .iter()
            .map(|e| (e.sequence, e.level, e.message.as_str()))
            .collect();
        assert_eq!(
            summary,
            vec![
                (2, LogLevel::Warning, "b"),
                (3, LogLevel::Error, "c"),
                (4, LogLevel::Info, "d"),
            ]
        );

        buf.clear();
        assert!(buf.entries().is_empty());
        buf.push(LogLevel::Info, "after");
        assert_eq!(buf.entries().front().unwrap().sequence, 5);

        let mut single = LogBuffer::new(1);
        single.push(LogLevel::Info, "first");
        single.push(LogLevel::Error, "second");
        assert_eq!(single.entries().len(), 1);
        assert_eq!(single.entries().front().unwrap().message, "second");
    }

    #[test]
    fn log_level_formats_expected_labels() {
        assert_eq!(LogLevel::Info.to_string(), "INFO");
        assert_eq!(LogLevel::Warning.to_string(), "WARN");
        assert_eq!(LogLevel::Error.to_string(), "ERROR");
    }
}
