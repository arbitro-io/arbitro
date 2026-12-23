//! What the messages of a workflow say, and under which names they travel.
//! The other clients read and write the same bytes.

use super::suspended::Parked;

/// Set in the step of a task that undoes that step.
pub(super) const COMPENSATION_BIT: u16 = 0x8000;

/// One attempt at one step of one instance:
/// `[id_len: u16][id][step: u16][attempt: u8][context]`.
#[derive(Clone, Copy)]
pub(super) struct Task<'a> {
    pub instance: &'a str,
    /// With [`COMPENSATION_BIT`] when it undoes the step.
    pub step: u16,
    pub attempt: u8,
    pub context: &'a [u8],
}

impl<'a> Task<'a> {
    /// The step it is about, done or undone.
    pub fn index(&self) -> u16 {
        self.step & !COMPENSATION_BIT
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = self.head(self.context.len());
        buf.extend_from_slice(self.context);
        buf
    }

    /// The task as it was, with `[len: u32][why]` before the context.
    pub fn dead_letter(&self, why: &str) -> Vec<u8> {
        let mut buf = self.head(4 + why.len() + self.context.len());
        buf.extend_from_slice(&(why.len() as u32).to_le_bytes());
        buf.extend_from_slice(why.as_bytes());
        buf.extend_from_slice(self.context);
        buf
    }

    fn head(&self, rest: usize) -> Vec<u8> {
        let mut buf = Vec::with_capacity(2 + self.instance.len() + 3 + rest);
        buf.extend_from_slice(&(self.instance.len() as u16).to_le_bytes());
        buf.extend_from_slice(self.instance.as_bytes());
        buf.extend_from_slice(&self.step.to_le_bytes());
        buf.push(self.attempt);
        buf
    }

    pub fn decode(payload: &'a [u8]) -> Option<Self> {
        let (len, rest) = payload.split_first_chunk::<2>()?;
        let (id, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
        let ([low, high, attempt], context) = rest.split_first_chunk::<3>()?;
        Some(Self {
            instance: std::str::from_utf8(id).ok()?,
            step: u16::from_le_bytes([*low, *high]),
            attempt: *attempt,
            context,
        })
    }
}

/// Which wait a timeout ends, and how much of it is left when it arrives:
/// `[step: u16][park: u64][left_ms: u64]`.
#[derive(Clone, Copy)]
pub(super) struct Due {
    pub step: u16,
    /// Seq of the park. `0`: whichever parks `step`.
    pub park: u64,
    pub left_ms: u64,
}

impl Due {
    /// Up to version 0.8 a timeout said none of this.
    const ANY: Self = Self { step: u16::MAX, park: 0, left_ms: 0 };

    pub fn ends(&self, parked: &Parked) -> bool {
        (self.step == u16::MAX || self.step == parked.step)
            && (self.park == 0 || self.park == parked.seq)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = self.step.to_le_bytes().to_vec();
        buf.extend_from_slice(&self.park.to_le_bytes());
        buf.extend_from_slice(&self.left_ms.to_le_bytes());
        buf
    }

    pub fn decode(payload: &[u8]) -> Option<Self> {
        if payload.is_empty() {
            return Some(Self::ANY);
        }
        let (step, rest) = payload.split_first_chunk::<2>()?;
        let (park, rest) = rest.split_first_chunk::<8>()?;
        Some(Self {
            step: u16::from_le_bytes(*step),
            park: u64::from_le_bytes(*park),
            left_ms: u64::from_le_bytes(*rest.first_chunk::<8>()?),
        })
    }
}

/// `[step: u16][state_len: u32][state][context]`.
pub(super) fn encode_park(step: u16, state: &[u8], context: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(6 + state.len() + context.len());
    buf.extend_from_slice(&step.to_le_bytes());
    buf.extend_from_slice(&(state.len() as u32).to_le_bytes());
    buf.extend_from_slice(state);
    buf.extend_from_slice(context);
    buf
}

fn decode_park(seq: u64, payload: &[u8]) -> Option<Parked> {
    let (step, rest) = payload.split_first_chunk::<2>()?;
    let (len, rest) = rest.split_first_chunk::<4>()?;
    let (state, context) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
    Some(Parked {
        seq,
        step: u16::from_le_bytes(*step),
        state: state.to_vec(),
        context: context.to_vec(),
        failures: 0,
    })
}

/// What a message of the task stream asks for.
pub(super) enum Event<'a> {
    Step(Task<'a>),
    Compensate(Task<'a>),
    Resume { id: &'a str, event: &'a [u8] },
    Timeout { id: &'a str, due: Due },
    Cancel { id: &'a str },
}

/// What a message of the state stream tells.
pub(super) enum News<'a> {
    Parked { id: &'a str, parked: Parked },
    /// The wait of the park with this seq is over. `0`: whichever came before.
    Over { id: &'a str, park: u64 },
}

/// Names of streams and consumers take no dots, subjects are made of them.
pub(super) struct Names(String);

impl Names {
    pub fn new(name: &[u8]) -> Self {
        Self(String::from_utf8_lossy(name).into_owned())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Of a stream, a group or a consumer.
    pub fn internal(&self, what: &str) -> String {
        format!("_wf_{}_{what}", self.0)
    }

    pub fn tasks(&self) -> String {
        format!("_wf.{}.>", self.0)
    }

    pub fn dead_letters(&self) -> String {
        format!("_wfdlq.{}.>", self.0)
    }

    pub fn state(&self) -> String {
        format!("_wfstate.{}.>", self.0)
    }

    pub fn task(&self, task: &Task<'_>) -> String {
        format!("_wf.{}.{}", self.0, Self::what(task))
    }

    pub fn dead_letter(&self, task: &Task<'_>) -> String {
        match task.step & COMPENSATION_BIT {
            0 => format!("_wfdlq.{}.{}", self.0, task.step),
            _ => format!("_wfdlq.{}.{}", self.0, Self::what(task)),
        }
    }

    fn what(task: &Task<'_>) -> String {
        match task.step & COMPENSATION_BIT {
            0 => format!("step.{}", task.step),
            _ => format!("compensate.{}", task.index()),
        }
    }

    pub fn resume(&self, id: &str) -> String {
        format!("_wf.{}.resume.{id}", self.0)
    }

    pub fn timeout(&self, id: &str) -> String {
        format!("_wf.{}.timeout.{id}", self.0)
    }

    pub fn cancel(&self, id: &str) -> String {
        format!("_wf.{}.cancel.{id}", self.0)
    }

    pub fn park(&self, id: &str) -> String {
        format!("_wfstate.{}.park.{id}", self.0)
    }

    pub fn over(&self, id: &str) -> String {
        format!("_wfstate.{}.remove.{id}", self.0)
    }

    /// Tells nothing. Whoever reads it has read all that came before.
    pub fn mark(&self) -> String {
        format!("_wfstate.{}.mark", self.0)
    }

    /// `None`: nothing of this version.
    pub fn event<'a>(&self, subject: &'a [u8], payload: &'a [u8]) -> Option<Event<'a>> {
        let (kind, id) = self.parts("_wf.", subject)?;
        match kind {
            "step" => Task::decode(payload).map(Event::Step),
            "compensate" => Task::decode(payload).map(Event::Compensate),
            "resume" => Some(Event::Resume { id, event: payload }),
            "timeout" => Due::decode(payload).map(|due| Event::Timeout { id, due }),
            "cancel" => Some(Event::Cancel { id }),
            _ => None,
        }
    }

    pub fn news<'a>(&self, subject: &'a [u8], seq: u64, payload: &'a [u8]) -> Option<News<'a>> {
        let (kind, id) = self.parts("_wfstate.", subject)?;
        match kind {
            "park" => decode_park(seq, payload).map(|parked| News::Parked { id, parked }),
            "remove" => {
                let park = payload.first_chunk().copied().map_or(0, u64::from_le_bytes);
                Some(News::Over { id, park })
            }
            _ => None,
        }
    }

    /// `{prefix}{name}.{kind}.{rest}`.
    fn parts<'a>(&self, prefix: &str, subject: &'a [u8]) -> Option<(&'a str, &'a str)> {
        let subject = std::str::from_utf8(subject).ok()?;
        let rest = subject.strip_prefix(prefix)?.strip_prefix(self.0.as_str())?;
        rest.strip_prefix('.')?.split_once('.')
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_comes_back_as_it_was_written() {
        let task = Task { instance: "ord-7", step: 3, attempt: 2, context: b"ctx" };
        let bytes = task.encode();
        // Fixed: the other clients read the same bytes.
        assert_eq!(bytes, b"\x05\x00ord-7\x03\x00\x02ctx");
        let back = Task::decode(&bytes).unwrap();
        assert_eq!((back.instance, back.step, back.attempt), ("ord-7", 3, 2));
        assert_eq!(back.context, b"ctx");
        for short in 0..bytes.len() - 3 {
            assert!(Task::decode(&bytes[..short]).is_none(), "{short} bytes");
        }
        assert_eq!(task.dead_letter("no"), b"\x05\x00ord-7\x03\x00\x02\x02\x00\x00\x00noctx");
    }

    #[test]
    fn a_park_comes_back_as_it_was_written() {
        let bytes = encode_park(4, b"state", b"ctx");
        assert_eq!(bytes, b"\x04\x00\x05\x00\x00\x00statectx");
        let parked = decode_park(9, &bytes).unwrap();
        assert_eq!((parked.seq, parked.step), (9, 4));
        assert_eq!((&parked.state[..], &parked.context[..]), (&b"state"[..], &b"ctx"[..]));
        assert!(decode_park(9, &bytes[..10]).is_none());
    }

    #[test]
    fn a_timeout_ends_its_own_wait_only() {
        let parked = decode_park(9, &encode_park(4, b"", b"")).unwrap();
        let due = |step, park| Due { step, park, left_ms: 0 };
        let back = Due::decode(&Due { left_ms: 7, ..due(4, 9) }.encode()).unwrap();
        assert_eq!((back.step, back.park, back.left_ms), (4, 9, 7));
        assert!(due(4, 9).ends(&parked) && due(4, 0).ends(&parked));
        assert!(!due(4, 8).ends(&parked) && !due(3, 0).ends(&parked));
        assert!(Due::decode(b"").unwrap().ends(&parked), "of an older version");
    }

    #[test]
    fn a_subject_of_another_workflow_is_nothing() {
        let names = Names::new(b"pay");
        let resume = |subject: &str| {
            let event = names.event(subject.as_bytes(), b"x");
            matches!(event, Some(Event::Resume { id: "a.b", event: b"x" }))
        };
        assert!(resume("_wf.pay.resume.a.b"));
        for other in ["_wf.payments.resume.a.b", "_wf.pa.resume.a.b", "_wf.pay.later.a.b"] {
            assert!(names.event(other.as_bytes(), b"x").is_none(), "{other}");
        }
    }
}
