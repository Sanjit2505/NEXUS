use std::cmp::Reverse;
use std::collections::BinaryHeap;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum EventKind {
    TaskArrival { task_idx: usize },
    TaskComplete { task_idx: usize, machine_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SimEvent {
    pub time_s: i64,
    pub seq: u64,
    pub kind: EventKind,
}

#[derive(Debug, Default)]
pub struct SimulationClock {
    now_s: i64,
    next_seq: u64,
    queue: BinaryHeap<Reverse<SimEvent>>,
}

impl SimulationClock {
    pub fn new(start_s: i64) -> Self {
        Self {
            now_s: start_s,
            next_seq: 0,
            queue: BinaryHeap::new(),
        }
    }

    pub fn now_s(&self) -> i64 {
        self.now_s
    }

    pub fn peek_time_s(&self) -> Option<i64> {
        self.queue.peek().map(|Reverse(ev)| ev.time_s)
    }

    pub fn schedule(&mut self, time_s: i64, kind: EventKind) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.queue.push(Reverse(SimEvent {
            time_s: time_s.max(self.now_s),
            seq,
            kind,
        }));
    }

    pub fn pop_next(&mut self) -> Option<SimEvent> {
        let Reverse(ev) = self.queue.pop()?;
        self.now_s = ev.time_s;
        Some(ev)
    }
}
